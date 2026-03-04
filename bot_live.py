"""
Multi-Symbol LIVE Trade Bot: ETH + OP
======================================
6-month OOS validated OFI contrarian strategy with HL maker rebate.
  - ETH: 6/6 months positive, avg net +5.18bps, Sharpe +20.3
  - OP:  6/6 months positive, avg net +6.73bps, Sharpe +21.4

REQUIRES:
  .env file with HL_PRIVATE_KEY=<64-hex-chars>

Usage:
  python bot_live.py
  python bot_live.py --coins ETH OP
  python bot_live.py --testnet              # testnet mode
  python bot_live.py --size ETH=0.01 OP=5   # custom sizes
  python bot_live.py --daily-limit 100       # daily loss limit in bps

Output:
  logs/live_YYYYMMDD_HHMM.log
  logs/live_trades_YYYYMMDD_HHMM.csv
"""

import argparse
import csv
import json
import math
import os
import sys
import time
import threading
import logging
from datetime import datetime, timezone
from pathlib import Path
from dataclasses import dataclass, field
from typing import Optional

import requests
import websocket
from dotenv import load_dotenv
from eth_account import Account
from hyperliquid.exchange import Exchange
from hyperliquid.info import Info
from hyperliquid.utils import constants

sys.path.insert(0, str(Path(__file__).parent))
from ofi_engine import OFIEngine, Signal, BAR_SECONDS

# ── constants ────────────────────────────────────────────────

LOG_DIR = Path(__file__).parent / 'logs'
LOG_DIR.mkdir(exist_ok=True)

HL_WS_URL        = 'wss://api.hyperliquid.xyz/ws'
HL_WS_URL_TEST   = 'wss://api.hyperliquid-testnet.xyz/ws'
FEE_RT_BPS       = -0.6   # HL maker round-trip rebate

MAKER_TIMEOUT_S  = 30     # cancel unfilled maker after 30s
CLOSE_TIMEOUT_S  = 15     # cancel unfilled close after 15s
SLIPPAGE_MARKET  = 0.03   # 3% slippage for market fallback

# minimum order sizes (base asset units)
MIN_SIZE = {
    'ETH':  0.01,
    'OP':   1.0,
    'BTC':  0.001,
    'DOGE': 10.0,
    'XRP':  1.0,
    'AVAX': 0.1,
    'LINK': 0.1,
}

# tick sizes for maker offset
TICK_SIZE = {
    'ETH':  0.01,
    'OP':   0.0001,
    'BTC':  0.1,
    'DOGE': 0.00001,
    'XRP':  0.0001,
    'AVAX': 0.001,
    'LINK': 0.001,
}

# ── logging ──────────────────────────────────────────────────

def setup_logging(tag: str):
    fmt = logging.Formatter('%(asctime)s %(levelname)s %(message)s',
                            datefmt='%Y-%m-%d %H:%M:%S')
    fh = logging.FileHandler(LOG_DIR / f'live_{tag}.log', encoding='utf-8')
    fh.setFormatter(fmt)
    log = logging.getLogger('live')
    log.setLevel(logging.INFO)
    log.addHandler(fh)
    log.addHandler(logging.StreamHandler(sys.stdout))
    return log


# ── Discord notification ─────────────────────────────────────

DISCORD_WEBHOOK_URL: str = ''   # set from .env in main()

def discord_notify(title: str, description: str, color: int):
    """Send an embed to Discord webhook. Failures are logged, never raised."""
    if not DISCORD_WEBHOOK_URL:
        return
    log = logging.getLogger('live')
    payload = {
        'embeds': [{
            'title': title,
            'description': description,
            'color': color,
            'timestamp': datetime.now(tz=timezone.utc).isoformat(),
        }]
    }
    try:
        r = requests.post(DISCORD_WEBHOOK_URL, json=payload, timeout=5)
        if r.status_code not in (200, 204):
            log.warning(f'Discord webhook returned {r.status_code}')
    except Exception as e:
        log.warning(f'Discord webhook failed: {e}')


# ── trade record ─────────────────────────────────────────────

@dataclass
class LiveTrade:
    coin:        str
    signal_ts:   int
    signal_dt:   str
    direction:   int
    entry_px:    float
    exit_px:     float
    ofi:         float
    ofi_pct:     float
    vol_spike:   float
    entry_oid:   int = 0
    exit_oid:    int = 0
    entry_method: str = ''   # 'maker' or 'market'
    exit_method:  str = ''   # 'maker' or 'market'
    gross_bps:   float = 0.0
    fee_bps:     float = 0.0
    net_bps:     float = 0.0
    cum_pnl_bps: float = 0.0

    def compute_pnl(self, cum_before: float, maker_entry: bool, maker_exit: bool):
        self.gross_bps = ((self.exit_px - self.entry_px)
                          / self.entry_px * 1e4 * self.direction)
        # fee depends on whether each leg was maker or taker
        maker_fee = -0.3   # -0.003% per side = receive rebate
        taker_fee =  3.5   # +0.035% per side = pay fee
        entry_fee = maker_fee if maker_entry else taker_fee
        exit_fee  = maker_fee if maker_exit else taker_fee
        self.fee_bps = entry_fee + exit_fee
        self.net_bps = self.gross_bps + self.fee_bps
        self.cum_pnl_bps = cum_before + self.net_bps


@dataclass
class OpenPosition:
    coin:       str
    signal:     Signal
    entry_px:   float
    entry_oid:  int
    entry_maker: bool
    sz:         float


# ── CSV writer ───────────────────────────────────────────────

CSV_FIELDS = [
    'coin', 'signal_ts', 'signal_dt', 'direction', 'entry_px', 'exit_px',
    'ofi', 'ofi_pct', 'vol_spike',
    'entry_method', 'exit_method',
    'gross_bps', 'fee_bps', 'net_bps', 'cum_pnl_bps',
]

class TradeCSV:
    def __init__(self, path: Path):
        self._f = open(path, 'w', newline='', encoding='utf-8')
        self._w = csv.DictWriter(self._f, fieldnames=CSV_FIELDS)
        self._w.writeheader()
        self._f.flush()

    def write(self, t: LiveTrade):
        self._w.writerow({
            'coin':        t.coin,
            'signal_ts':   t.signal_ts,
            'signal_dt':   t.signal_dt,
            'direction':   'LONG' if t.direction > 0 else 'SHORT',
            'entry_px':    f'{t.entry_px:.6f}',
            'exit_px':     f'{t.exit_px:.6f}',
            'ofi':         f'{t.ofi:.4f}',
            'ofi_pct':     f'{t.ofi_pct:.1f}',
            'vol_spike':   f'{t.vol_spike:.2f}',
            'entry_method': t.entry_method,
            'exit_method':  t.exit_method,
            'gross_bps':   f'{t.gross_bps:.2f}',
            'fee_bps':     f'{t.fee_bps:.2f}',
            'net_bps':     f'{t.net_bps:.2f}',
            'cum_pnl_bps': f'{t.cum_pnl_bps:.2f}',
        })
        self._f.flush()

    def close(self):
        self._f.close()


# ── HL order helper ──────────────────────────────────────────

class HLOrderManager:
    """Thin wrapper around Exchange for order lifecycle."""

    def __init__(self, exchange: Exchange, info: Info, log):
        self.exchange = exchange
        self.info = info
        self.log = log
        self.address = exchange.account_address or exchange.wallet.address

    def get_mid(self, coin: str) -> Optional[float]:
        try:
            mids = self.info.all_mids()
            if coin in mids:
                return float(mids[coin])
        except Exception as e:
            self.log.warning(f'get_mid error: {e}')
        return None

    def get_position(self, coin: str) -> float:
        """Return signed position size (+ = long, - = short, 0 = flat)."""
        try:
            state = self.info.user_state(self.address)
            for p in state.get('assetPositions', []):
                if p['position']['coin'] == coin:
                    return float(p['position']['szi'])
        except Exception as e:
            self.log.warning(f'get_position error: {e}')
        return 0.0

    def get_open_orders(self, coin: str) -> list:
        try:
            orders = self.info.open_orders(self.address)
            return [o for o in orders if o['coin'] == coin]
        except Exception as e:
            self.log.warning(f'get_open_orders error: {e}')
            return []

    def cancel_all(self, coin: str):
        """Cancel all open orders for a coin."""
        orders = self.get_open_orders(coin)
        for o in orders:
            try:
                self.exchange.cancel(coin, int(o['oid']))
                self.log.info(f'  Cancelled order {o["oid"]} for {coin}')
            except Exception as e:
                self.log.warning(f'  Cancel failed {o["oid"]}: {e}')

    def place_maker_limit(self, coin: str, is_buy: bool, sz: float,
                          mid_px: float) -> Optional[int]:
        """Place maker limit order: bid-1tick (short) or ask+1tick (long)."""
        tick = TICK_SIZE.get(coin, 0.01)
        if is_buy:
            # buy limit below mid (maker)
            limit_px = mid_px - tick
        else:
            # sell limit above mid (maker)
            limit_px = mid_px + tick

        # round to tick
        limit_px = round(limit_px / tick) * tick

        try:
            resp = self.exchange.order(
                name=coin,
                is_buy=is_buy,
                sz=sz,
                limit_px=limit_px,
                order_type={"limit": {"tif": "Gtc"}},
                reduce_only=False,
            )
            self.log.info(f'  MAKER ORDER {coin} {"BUY" if is_buy else "SELL"} '
                         f'sz={sz} px={limit_px:.6f} resp={_safe_status(resp)}')
            return _extract_oid(resp)
        except Exception as e:
            self.log.error(f'  MAKER ORDER FAILED {coin}: {e}')
            return None

    def place_close_limit(self, coin: str, is_buy: bool, sz: float,
                          mid_px: float) -> Optional[int]:
        """Place close limit at mid (maker attempt)."""
        tick = TICK_SIZE.get(coin, 0.01)
        if is_buy:
            limit_px = mid_px - tick
        else:
            limit_px = mid_px + tick
        limit_px = round(limit_px / tick) * tick

        try:
            resp = self.exchange.order(
                name=coin,
                is_buy=is_buy,
                sz=sz,
                limit_px=limit_px,
                order_type={"limit": {"tif": "Gtc"}},
                reduce_only=True,
            )
            self.log.info(f'  CLOSE LIMIT {coin} {"BUY" if is_buy else "SELL"} '
                         f'sz={sz} px={limit_px:.6f} resp={_safe_status(resp)}')
            return _extract_oid(resp)
        except Exception as e:
            self.log.error(f'  CLOSE LIMIT FAILED {coin}: {e}')
            return None

    def market_close(self, coin: str) -> bool:
        """Market close entire position."""
        try:
            resp = self.exchange.market_close(
                coin=coin,
                slippage=SLIPPAGE_MARKET,
            )
            self.log.info(f'  MARKET CLOSE {coin} resp={_safe_status(resp)}')
            return True
        except Exception as e:
            self.log.error(f'  MARKET CLOSE FAILED {coin}: {e}')
            return False

    def wait_fill_or_cancel(self, coin: str, oid: Optional[int],
                            timeout_s: float) -> bool:
        """Wait for fill; cancel + return False if timeout."""
        if oid is None:
            return False
        t0 = time.time()
        while time.time() - t0 < timeout_s:
            time.sleep(2)
            orders = self.get_open_orders(coin)
            # if our oid is no longer in open orders, it was filled (or cancelled)
            if not any(int(o['oid']) == oid for o in orders):
                # check if we actually have a position
                pos = self.get_position(coin)
                if abs(pos) > 0:
                    return True  # filled
                else:
                    return False  # cancelled externally
        # timeout: cancel
        try:
            self.exchange.cancel(coin, oid)
            self.log.info(f'  Timeout {timeout_s}s - cancelled OID {oid}')
        except Exception:
            pass
        return False


def _extract_oid(resp) -> Optional[int]:
    """Extract first OID from order response."""
    try:
        if isinstance(resp, dict):
            data = resp.get('response', {}).get('data', {})
            statuses = data.get('statuses', [])
            if statuses:
                s = statuses[0]
                if isinstance(s, dict) and 'resting' in s:
                    return int(s['resting']['oid'])
                if isinstance(s, dict) and 'filled' in s:
                    return int(s['filled']['oid'])
    except Exception:
        pass
    return None


def _safe_status(resp) -> str:
    """Extract short status from response for logging."""
    try:
        if isinstance(resp, dict):
            status = resp.get('status', '?')
            data = resp.get('response', {}).get('data', {})
            statuses = data.get('statuses', [])
            if statuses:
                return f'{status}:{statuses[0]}'
            return str(status)
    except Exception:
        pass
    return str(resp)[:200]


# ── multi-symbol live trader ─────────────────────────────────

class MultiLiveTrader:
    def __init__(self, coins: list[str], sizes: dict[str, float],
                 order_mgr: HLOrderManager, log, csv_writer: TradeCSV,
                 daily_limit_bps: float = 50.0):
        self.coins      = coins
        self.sizes      = sizes
        self.order_mgr  = order_mgr
        self.log        = log
        self.csv        = csv_writer
        self.engines    = {coin: OFIEngine(coin) for coin in coins}
        self.positions  : dict[str, Optional[OpenPosition]] = {c: None for c in coins}
        self.trades     : list[LiveTrade] = []
        self.cum_pnl    = 0.0
        self.daily_pnl  = 0.0
        self.daily_limit_bps = daily_limit_bps
        self.halted     = False
        self.per_coin   : dict[str, dict] = {
            c: {'n': 0, 'wins': 0, 'cum': 0.0} for c in coins
        }
        self.n_bars     = 0
        self._lock      = threading.Lock()
        self._last_px   : dict[str, float] = {}

    # -- tick --
    def on_trade(self, coin: str, side: str, px: float, sz: float, ts_ms: int):
        if coin not in self.engines:
            return
        with self._lock:
            self.engines[coin].add_trade(side, px, sz, ts_ms)
            self._last_px[coin] = px

    # -- bar close (timer thread calls this) --
    def on_bar_close(self, bar_ts: int):
        with self._lock:
            self.n_bars += 1

            if self.halted:
                self.log.info(f'HALTED - daily loss limit reached ({self.daily_pnl:+.1f}bps)')
                return

            for coin in self.coins:
                mid_px = self._last_px.get(coin)
                if mid_px is None:
                    continue

                # 1) Close existing position
                if self.positions[coin] is not None:
                    self._close_position_live(coin)

                # 2) Check for new signal
                signal = self.engines[coin].flush_bar()
                if signal is not None and not self.halted:
                    self._open_position_live(coin, signal)

            # Periodic status
            if self.n_bars % 4 == 0:
                self._log_portfolio_status()

    def _open_position_live(self, coin: str, signal: Signal):
        mid = self.order_mgr.get_mid(coin)
        if mid is None:
            self.log.warning(f'  [{coin}] No mid price - skipping signal')
            return

        sz = self.sizes.get(coin, MIN_SIZE.get(coin, 0.01))
        is_buy = signal.direction > 0
        side_str = 'LONG ' if is_buy else 'SHORT'

        self.log.info(
            f'SIGNAL  [{coin:>4}] {side_str}  mid={mid:.6f}  '
            f'ofi={signal.ofi:+.3f}  pct={signal.ofi_pct:.1f}  '
            f'vol_spike={signal.vol_spike:.2f}x  sz={sz}')

        # Place maker limit
        oid = self.order_mgr.place_maker_limit(coin, is_buy, sz, mid)
        filled = self.order_mgr.wait_fill_or_cancel(coin, oid, MAKER_TIMEOUT_S)

        if filled:
            # get actual entry price from position
            entry_px = self._get_entry_px(coin) or mid
            self.positions[coin] = OpenPosition(
                coin=coin, signal=signal, entry_px=entry_px,
                entry_oid=oid or 0, entry_maker=True, sz=sz,
            )
            self.log.info(
                f'OPEN    [{coin:>4}] {side_str}  filled maker  '
                f'px={entry_px:.6f}  sz={sz}')
            discord_notify(
                f'OPEN {coin} {side_str.strip()}',
                f'entry: {entry_px:.6f}  sz: {sz}\n'
                f'OFI pct: {signal.ofi_pct:.1f}  vol: {signal.vol_spike:.2f}x',
                0x3498DB,  # blue
            )
        else:
            self.log.info(f'MISSED  [{coin:>4}] maker not filled in {MAKER_TIMEOUT_S}s - skip')

    def _close_position_live(self, coin: str):
        pos = self.positions[coin]
        if pos is None:
            return

        sig = pos.signal
        is_buy_close = sig.direction < 0  # reverse of entry direction
        side_str = 'LONG ' if sig.direction > 0 else 'SHORT'

        mid = self.order_mgr.get_mid(coin)
        if mid is None:
            self.log.warning(f'  [{coin}] No mid for close - market fallback')
            self.order_mgr.market_close(coin)
            exit_px = pos.entry_px  # fallback
            maker_exit = False
        else:
            # Try maker close first
            oid = self.order_mgr.place_close_limit(coin, is_buy_close, pos.sz, mid)
            filled = self.order_mgr.wait_fill_or_cancel(coin, oid, CLOSE_TIMEOUT_S)

            if filled:
                exit_px = self._get_exit_px(coin) or mid
                maker_exit = True
            else:
                # Fallback to market close
                self.log.info(f'  [{coin}] Close maker unfilled - market fallback')
                self.order_mgr.market_close(coin)
                time.sleep(1)
                exit_px = self.order_mgr.get_mid(coin) or mid
                maker_exit = False

        # Verify flat
        remaining = self.order_mgr.get_position(coin)
        if abs(remaining) > 0:
            self.log.warning(f'  [{coin}] Still has position {remaining} after close! Force closing.')
            self.order_mgr.cancel_all(coin)
            self.order_mgr.market_close(coin)
            time.sleep(1)

        # Record trade
        trade = LiveTrade(
            coin=coin,
            signal_ts=sig.bar_ts, signal_dt=sig.bar_dt,
            direction=sig.direction,
            entry_px=pos.entry_px, exit_px=exit_px,
            ofi=sig.ofi, ofi_pct=sig.ofi_pct, vol_spike=sig.vol_spike,
            entry_oid=pos.entry_oid,
            entry_method='maker' if pos.entry_maker else 'market',
            exit_method='maker' if maker_exit else 'market',
        )
        trade.compute_pnl(self.cum_pnl, pos.entry_maker, maker_exit)
        self.cum_pnl = trade.cum_pnl_bps
        self.daily_pnl += trade.net_bps
        self.trades.append(trade)
        self.csv.write(trade)
        self.positions[coin] = None

        # Per-coin stats
        pc = self.per_coin[coin]
        pc['n'] += 1
        if trade.net_bps > 0:
            pc['wins'] += 1
        pc['cum'] += trade.net_bps

        n = pc['n']
        wr = pc['wins'] / n * 100
        won = trade.net_bps > 0

        self.log.info(
            f'CLOSE   [{coin:>4}] {side_str}  entry={pos.entry_px:.6f}  '
            f'exit={exit_px:.6f}  gross={trade.gross_bps:+.2f}  '
            f'net={trade.net_bps:+.2f}bps  {"WIN" if won else "LOSS"}  '
            f'exit_via={trade.exit_method}  '
            f'coin_cum={pc["cum"]:+.1f}bps({pc["wins"]}/{n}={wr:.0f}%)  '
            f'portfolio={self.cum_pnl:+.1f}bps  daily={self.daily_pnl:+.1f}bps')
        discord_notify(
            f'CLOSE {coin} {"WIN" if won else "LOSS"}',
            f'entry: {pos.entry_px:.6f} -> exit: {exit_px:.6f}\n'
            f'net: {trade.net_bps:+.2f}bps  cum: {self.cum_pnl:+.1f}bps  '
            f'daily: {self.daily_pnl:+.1f}bps',
            0x2ECC71 if won else 0xE74C3C,  # green / red
        )

        # Check daily loss limit
        if self.daily_pnl <= -self.daily_limit_bps:
            self.halted = True
            self.log.warning(
                f'DAILY LIMIT REACHED: {self.daily_pnl:+.1f}bps <= '
                f'-{self.daily_limit_bps}bps. HALTING.')
            discord_notify(
                'HALT - Daily Loss Limit',
                f'daily: {self.daily_pnl:+.1f}bps  limit: -{self.daily_limit_bps}bps\n'
                f'Bot halted. Manual restart required.',
                0xE74C3C,  # red
            )

    def _get_entry_px(self, coin: str) -> Optional[float]:
        """Get actual entry price from position info."""
        try:
            state = self.order_mgr.info.user_state(self.order_mgr.address)
            for p in state.get('assetPositions', []):
                if p['position']['coin'] == coin:
                    return float(p['position']['entryPx'])
        except Exception:
            pass
        return None

    def _get_exit_px(self, coin: str) -> Optional[float]:
        """After closing, get mid as proxy for exit price."""
        return self.order_mgr.get_mid(coin)

    def _log_portfolio_status(self):
        n_total = len(self.trades)
        n_wins = sum(1 for t in self.trades if t.net_bps > 0)
        wr = n_wins / max(n_total, 1) * 100

        parts = []
        for coin in self.coins:
            engine = self.engines[coin]
            pc = self.per_coin[coin]
            warm = 'OK' if engine.is_warm else f'warm({engine.n_history}/50)'
            has_pos = 'POS' if self.positions[coin] is not None else '---'
            parts.append(f'{coin}:{pc["n"]}t/{pc["cum"]:+.0f}bp/{warm}/{has_pos}')

        self.log.info(
            f'STATUS  bars={self.n_bars}  trades={n_total}  '
            f'WR={wr:.0f}%  cum={self.cum_pnl:+.1f}bps  '
            f'daily={self.daily_pnl:+.1f}bps  '
            f'halted={self.halted}  '
            f'| {" | ".join(parts)}')

    def emergency_close_all(self):
        """Close all open positions immediately."""
        for coin in self.coins:
            if self.positions[coin] is not None:
                self.log.warning(f'EMERGENCY CLOSE {coin}')
                self.order_mgr.cancel_all(coin)
                self.order_mgr.market_close(coin)
                self.positions[coin] = None

    def summary(self) -> str:
        lines = ['=== Live Session Summary ===']
        n = len(self.trades)
        if n == 0:
            lines.append('No trades executed.')
            return '\n'.join(lines)

        n_wins = sum(1 for t in self.trades if t.net_bps > 0)
        wr = n_wins / n * 100
        nets = [t.net_bps for t in self.trades]
        mean_net = sum(nets) / n
        n_maker_entry = sum(1 for t in self.trades if t.entry_method == 'maker')
        n_maker_exit = sum(1 for t in self.trades if t.exit_method == 'maker')
        lines.append(f'Total: trades={n}  wins={n_wins}  WR={wr:.1f}%')
        lines.append(f'Portfolio: mean={mean_net:+.2f}bps/trade  cum={self.cum_pnl:+.1f}bps')
        lines.append(f'Maker: entry={n_maker_entry}/{n}  exit={n_maker_exit}/{n}')

        for coin in self.coins:
            pc = self.per_coin[coin]
            cn = pc['n']
            if cn == 0:
                lines.append(f'  {coin}: no trades')
                continue
            cwr = pc['wins'] / cn * 100
            lines.append(f'  {coin}: trades={cn}  WR={cwr:.1f}%  cum={pc["cum"]:+.1f}bps')

        return '\n'.join(lines)


# ── WebSocket (reuse from paper bot) ─────────────────────────

class HLMultiTradesWS:
    def __init__(self, coins: list[str], trader: MultiLiveTrader, ws_url: str):
        self.coins   = coins
        self.trader  = trader
        self.ws_url  = ws_url
        self.ws      = None
        self._running = True
        self._n_recv  = {c: 0 for c in coins}
        self._log = logging.getLogger('live')

    def on_message(self, ws, message):
        try:
            msg = json.loads(message)
            if msg.get('channel') != 'trades':
                return
            data = msg.get('data', [])
            if not isinstance(data, list):
                data = [data]
            for t in data:
                coin = t.get('coin')
                if coin not in self.coins:
                    continue
                px    = float(t['px'])
                sz    = float(t['sz'])
                side  = t['side']
                ts_ms = int(t['time'])
                self._n_recv[coin] = self._n_recv.get(coin, 0) + 1
                self.trader.on_trade(coin, side, px, sz, ts_ms)
        except Exception as e:
            self._log.warning(f'WS parse error: {e}')

    def on_error(self, ws, error):
        self._log.error(f'WS error: {error}')

    def on_close(self, ws, code, msg):
        self._log.warning(f'WS closed: {code} {msg}')
        if self._running:
            time.sleep(5)
            self._log.info('Reconnecting...')
            self.connect()

    def on_open(self, ws):
        for coin in self.coins:
            sub = json.dumps({
                'method': 'subscribe',
                'subscription': {'type': 'trades', 'coin': coin}
            })
            ws.send(sub)
        self._log.info(f'WS connected. Subscribed to {", ".join(self.coins)} trades.')

    def connect(self):
        self.ws = websocket.WebSocketApp(
            self.ws_url,
            on_open=self.on_open, on_message=self.on_message,
            on_error=self.on_error, on_close=self.on_close,
        )
        threading.Thread(target=self.ws.run_forever, daemon=True).start()

    @property
    def recv_summary(self) -> str:
        return ' '.join(f'{c}={self._n_recv.get(c, 0)}' for c in self.coins)

    def stop(self):
        self._running = False
        if self.ws:
            self.ws.close()


# ── bar timer ────────────────────────────────────────────────

def bar_timer_loop(trader: MultiLiveTrader, ws: HLMultiTradesWS):
    log = logging.getLogger('live')
    while True:
        now = time.time()
        next_bar = (now // BAR_SECONDS + 1) * BAR_SECONDS
        wait_s = next_bar - now
        next_dt = datetime.fromtimestamp(
            next_bar, tz=timezone.utc).strftime('%H:%M UTC')
        log.info(f'Next bar in {wait_s:.0f}s ({next_dt})  ws_recv: {ws.recv_summary}')
        time.sleep(wait_s + 1)

        bar_ts = int(next_bar)
        trader.on_bar_close(bar_ts)


# ── seed history ─────────────────────────────────────────────

def seed_from_history(trader: MultiLiveTrader, base_url: str):
    log = logging.getLogger('live')
    try:
        info = Info(base_url, skip_ws=True)
        now_ms = int(time.time() * 1000)
        start_ms = now_ms - 85 * BAR_SECONDS * 1000

        for coin in trader.coins:
            try:
                candles = info.candles_snapshot(coin, '15m', start_ms, now_ms)
                if candles:
                    trader.engines[coin].seed_history(candles[:-1])
                    log.info(f'  {coin}: seeded {len(candles)-1} bars')
                else:
                    log.warning(f'  {coin}: no candles returned')
            except Exception as e:
                log.warning(f'  {coin}: seed failed: {e}')
    except Exception as e:
        log.warning(f'Seed failed globally: {e}. Cold start (50-bar warmup).')


# ── main ─────────────────────────────────────────────────────

def parse_args():
    p = argparse.ArgumentParser(description='Multi-Symbol OFI Live Bot')
    p.add_argument('--coins', nargs='+', default=['ETH', 'OP'],
                   help='Coins to trade (default: ETH OP)')
    p.add_argument('--size', nargs='+', default=[],
                   help='Per-coin sizes: ETH=0.01 OP=5')
    p.add_argument('--daily-limit', type=float, default=50.0,
                   help='Daily loss limit in bps (default: 50)')
    p.add_argument('--testnet', action='store_true',
                   help='Use testnet (not mainnet)')
    p.add_argument('--no-vol-spike', action='store_true',
                   help='Disable vol_spike filter (use OFI_pct80 only)')
    return p.parse_args()


def parse_sizes(size_args: list[str], coins: list[str]) -> dict[str, float]:
    sizes = {}
    for s in size_args:
        if '=' in s:
            coin, val = s.split('=', 1)
            sizes[coin.upper()] = float(val)
    # fill defaults
    for c in coins:
        if c not in sizes:
            sizes[c] = MIN_SIZE.get(c, 0.01)
    return sizes


def main():
    args = parse_args()
    coins = [c.upper() for c in args.coins]

    if args.no_vol_spike:
        import ofi_engine
        ofi_engine.VOL_SPIKE_THRESHOLD = 0.0

    # Load .env
    env_path = Path(__file__).parent / '.env'
    load_dotenv(env_path)
    global DISCORD_WEBHOOK_URL
    DISCORD_WEBHOOK_URL = os.getenv('DISCORD_WEBHOOK_URL', '')

    private_key = os.getenv('HL_PRIVATE_KEY')
    if not private_key:
        print('ERROR: HL_PRIVATE_KEY not found in .env')
        print(f'Create {env_path} with:')
        print('  HL_PRIVATE_KEY=<your-64-hex-char-private-key>')
        sys.exit(1)
    account_address = os.getenv('HL_ACCOUNT_ADDRESS')  # main wallet address

    # Setup
    if args.testnet:
        base_url = constants.TESTNET_API_URL
        ws_url = HL_WS_URL_TEST
    else:
        base_url = constants.MAINNET_API_URL
        ws_url = HL_WS_URL

    tag = datetime.now(tz=timezone.utc).strftime('%Y%m%d_%H%M')
    log = setup_logging(tag)
    csv_path = LOG_DIR / f'live_trades_{tag}.csv'
    csv_w = TradeCSV(csv_path)

    sizes = parse_sizes(args.size, coins)

    # Initialize HL SDK
    wallet = Account.from_key(private_key)
    exchange = Exchange(wallet=wallet, base_url=base_url,
                        account_address=account_address)
    info = Info(base_url, skip_ws=True)
    order_mgr = HLOrderManager(exchange, info, log)

    log.info('=' * 60)
    log.info('Multi-Symbol OFI LIVE Trade Bot')
    log.info(f'Coins: {", ".join(coins)}')
    log.info(f'Sizes: {sizes}')
    log.info(f'Filter: OFI_pct>=80  vol_spike>=1.5')
    log.info(f'Daily loss limit: -{args.daily_limit}bps')
    log.info(f'Maker timeout: {MAKER_TIMEOUT_S}s')
    log.info(f'Network: {"TESTNET" if args.testnet else "MAINNET"}')
    log.info(f'Wallet: {wallet.address}')
    log.info(f'Trades CSV: {csv_path}')
    log.info('WARNING: LIVE TRADING - REAL ORDERS')
    log.info('=' * 60)

    # Verify account state
    try:
        state = info.user_state(wallet.address)
        acct_val = state.get('crossMarginSummary', {}).get('accountValue', '?')
        log.info(f'Account value: ${acct_val}')
        positions = state.get('assetPositions', [])
        if positions:
            for p in positions:
                pc = p['position']
                log.info(f'  Existing position: {pc["coin"]} sz={pc["szi"]}')
    except Exception as e:
        log.error(f'Failed to query account: {e}')
        sys.exit(1)

    trader = MultiLiveTrader(
        coins=coins, sizes=sizes, order_mgr=order_mgr,
        log=log, csv_writer=csv_w, daily_limit_bps=args.daily_limit,
    )
    ws_handler = HLMultiTradesWS(coins, trader, ws_url)

    log.info('Seeding historical bars...')
    seed_from_history(trader, base_url)

    log.info('Connecting trade feed...')
    ws_handler.connect()
    time.sleep(3)

    threading.Thread(
        target=bar_timer_loop, args=(trader, ws_handler), daemon=True
    ).start()

    log.info('Running... Ctrl+C to stop.')
    try:
        while True:
            time.sleep(60)
    except KeyboardInterrupt:
        log.info('Stopped by user.')
        log.info('Emergency closing all positions...')
        trader.emergency_close_all()
        for line in trader.summary().split('\n'):
            log.info(line)
        log.info(f'CSV: {csv_path}')
    finally:
        csv_w.close()
        ws_handler.stop()


if __name__ == '__main__':
    main()

"""
Multi-Symbol Paper Trade Bot: ETH + OP
=======================================
6ヶ月OOS検証で ETH/OP が OFI_pct80_vol15 フィルター全月黒字を確認。
  - ETH: 6/6月, avg net +5.18bps, avg Sharpe +20.3
  - OP:  6/6月, avg net +6.73bps, avg Sharpe +21.4

各銘柄独立のOFIエンジン + 仮想ポジション管理。
Hyperliquid WebSocket で全銘柄のトレードを並列受信。

使い方:
  python bot_paper.py
  python bot_paper.py --coins ETH OP DOGE    # 銘柄変更
  python bot_paper.py --no-vol-spike         # vol_spike無効化

出力:
  logs/multi_paper_YYYYMMDD_HHMM.log
  logs/multi_trades_YYYYMMDD_HHMM.csv
"""

import argparse
import csv
import json
import math
import time
import threading
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path
from dataclasses import dataclass
from typing import Optional

import websocket

sys.path.insert(0, str(Path(__file__).parent))
from ofi_engine import OFIEngine, Signal, BAR_SECONDS

from hyperliquid.utils import constants
from hyperliquid.info import Info

LOG_DIR = Path(__file__).parent / 'logs'
LOG_DIR.mkdir(exist_ok=True)

HL_WS_URL   = 'wss://api.hyperliquid.xyz/ws'
FEE_RT_BPS  = -0.6   # HL maker round-trip rebate


# ── logging ──────────────────────────────────────────────────

def setup_logging(tag: str):
    fmt = logging.Formatter('%(asctime)s %(levelname)s %(message)s',
                            datefmt='%Y-%m-%d %H:%M:%S')
    fh = logging.FileHandler(LOG_DIR / f'multi_paper_{tag}.log', encoding='utf-8')
    fh.setFormatter(fmt)
    log = logging.getLogger('paper')
    log.setLevel(logging.INFO)
    log.addHandler(fh)
    log.addHandler(logging.StreamHandler(sys.stdout))
    return log


# ── trade record ─────────────────────────────────────────────

@dataclass
class PaperTrade:
    coin:        str
    signal_ts:   int
    signal_dt:   str
    direction:   int
    entry_px:    float
    exit_px:     float
    ofi:         float
    ofi_pct:     float
    vol_spike:   float
    gross_bps:   float = 0.0
    fee_bps:     float = FEE_RT_BPS
    net_bps:     float = 0.0
    cum_pnl_bps: float = 0.0

    def compute_pnl(self, cum_before: float):
        self.gross_bps = ((self.exit_px - self.entry_px)
                          / self.entry_px * 1e4 * self.direction)
        self.net_bps   = self.gross_bps + self.fee_bps
        self.cum_pnl_bps = cum_before + self.net_bps


@dataclass
class OpenPosition:
    coin:     str
    signal:   Signal
    entry_px: float


# ── CSV writer ───────────────────────────────────────────────

CSV_FIELDS = [
    'coin', 'signal_ts', 'signal_dt', 'direction', 'entry_px', 'exit_px',
    'ofi', 'ofi_pct', 'vol_spike',
    'gross_bps', 'fee_bps', 'net_bps', 'cum_pnl_bps',
]

class TradeCSV:
    def __init__(self, path: Path):
        self._f = open(path, 'w', newline='', encoding='utf-8')
        self._w = csv.DictWriter(self._f, fieldnames=CSV_FIELDS)
        self._w.writeheader()
        self._f.flush()

    def write(self, t: PaperTrade):
        self._w.writerow({
            'coin':        t.coin,
            'signal_ts':   t.signal_ts,
            'signal_dt':   t.signal_dt,
            'direction':   'LONG' if t.direction > 0 else 'SHORT',
            'entry_px':    f'{t.entry_px:.4f}',
            'exit_px':     f'{t.exit_px:.4f}',
            'ofi':         f'{t.ofi:.4f}',
            'ofi_pct':     f'{t.ofi_pct:.1f}',
            'vol_spike':   f'{t.vol_spike:.2f}',
            'gross_bps':   f'{t.gross_bps:.2f}',
            'fee_bps':     f'{t.fee_bps:.2f}',
            'net_bps':     f'{t.net_bps:.2f}',
            'cum_pnl_bps': f'{t.cum_pnl_bps:.2f}',
        })
        self._f.flush()

    def close(self):
        self._f.close()


# ── multi-symbol paper trader ────────────────────────────────

class MultiPaperTrader:
    def __init__(self, coins: list[str], log, csv_writer: TradeCSV):
        self.coins    = coins
        self.log      = log
        self.csv      = csv_writer
        self.engines  = {coin: OFIEngine(coin) for coin in coins}
        self.positions: dict[str, Optional[OpenPosition]] = {c: None for c in coins}
        self.trades   : list[PaperTrade] = []
        self.cum_pnl  = 0.0    # portfolio cumulative
        self.per_coin : dict[str, dict] = {
            c: {'n': 0, 'wins': 0, 'cum': 0.0} for c in coins
        }
        self.n_bars   = 0
        self._lock    = threading.Lock()
        self._last_px : dict[str, float] = {}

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

            for coin in self.coins:
                close_px = self._last_px.get(coin)
                if close_px is None:
                    continue

                # 1) Close existing position
                if self.positions[coin] is not None:
                    self._close_position(coin, close_px)

                # 2) Check for new signal
                signal = self.engines[coin].flush_bar()
                if signal is not None:
                    self._open_position(coin, signal, close_px)

            # Periodic status
            if self.n_bars % 4 == 0:
                self._log_portfolio_status()

    def _open_position(self, coin: str, signal: Signal, price: float):
        self.positions[coin] = OpenPosition(coin=coin, signal=signal, entry_px=price)
        side = 'LONG ' if signal.direction > 0 else 'SHORT'
        self.log.info(
            f'OPEN    [{coin:>4}] {side}  px={price:.4f}  '
            f'ofi={signal.ofi:+.3f}  pct={signal.ofi_pct:.1f}  '
            f'vol_spike={signal.vol_spike:.2f}x')

    def _close_position(self, coin: str, exit_px: float):
        pos = self.positions[coin]
        sig = pos.signal
        trade = PaperTrade(
            coin=coin,
            signal_ts=sig.bar_ts, signal_dt=sig.bar_dt,
            direction=sig.direction,
            entry_px=pos.entry_px, exit_px=exit_px,
            ofi=sig.ofi, ofi_pct=sig.ofi_pct, vol_spike=sig.vol_spike,
        )
        trade.compute_pnl(self.cum_pnl)
        self.cum_pnl = trade.cum_pnl_bps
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
        side = 'LONG ' if sig.direction > 0 else 'SHORT'
        self.log.info(
            f'CLOSE   [{coin:>4}] {side}  entry={pos.entry_px:.4f}  exit={exit_px:.4f}'
            f'  gross={trade.gross_bps:+.2f}  net={trade.net_bps:+.2f}bps'
            f'  {"WIN" if won else "LOSS"}'
            f'  coin_cum={pc["cum"]:+.1f}bps({pc["wins"]}/{n}={wr:.0f}%)'
            f'  portfolio={self.cum_pnl:+.1f}bps')

    def _log_portfolio_status(self):
        n_total = len(self.trades)
        n_wins = sum(1 for t in self.trades if t.net_bps > 0)
        wr = n_wins / max(n_total, 1) * 100

        parts = []
        for coin in self.coins:
            engine = self.engines[coin]
            pc = self.per_coin[coin]
            warm = 'OK' if engine.is_warm else f'warm({engine.n_history}/50)'
            parts.append(f'{coin}:{pc["n"]}t/{pc["cum"]:+.0f}bp/{warm}')

        self.log.info(
            f'STATUS  bars={self.n_bars}  total_trades={n_total}  '
            f'WR={wr:.0f}%  cum={self.cum_pnl:+.1f}bps  '
            f'| {" | ".join(parts)}')

    def summary(self) -> str:
        lines = ['=== Session Summary ===']
        n = len(self.trades)
        if n == 0:
            lines.append('No trades executed.')
            return '\n'.join(lines)

        n_wins = sum(1 for t in self.trades if t.net_bps > 0)
        wr = n_wins / n * 100
        nets = [t.net_bps for t in self.trades]
        mean_net = sum(nets) / n
        lines.append(f'Total: trades={n}  wins={n_wins}  WR={wr:.1f}%')
        lines.append(f'Portfolio: mean={mean_net:+.2f}bps/trade  cum={self.cum_pnl:+.1f}bps')

        for coin in self.coins:
            pc = self.per_coin[coin]
            cn = pc['n']
            if cn == 0:
                lines.append(f'  {coin}: no trades')
                continue
            cwr = pc['wins'] / cn * 100
            lines.append(f'  {coin}: trades={cn}  WR={cwr:.1f}%  cum={pc["cum"]:+.1f}bps')

        return '\n'.join(lines)


# ── WebSocket (multi-coin) ───────────────────────────────────

class HLMultiTradesWS:
    def __init__(self, coins: list[str], trader: MultiPaperTrader):
        self.coins   = coins
        self.trader  = trader
        self.ws      = None
        self._running = True
        self._n_recv  = {c: 0 for c in coins}
        self._log = logging.getLogger('paper')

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
            HL_WS_URL,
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

def bar_timer_loop(trader: MultiPaperTrader, ws: HLMultiTradesWS):
    log = logging.getLogger('paper')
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

def seed_from_history(trader: MultiPaperTrader):
    log = logging.getLogger('paper')
    try:
        info = Info(constants.MAINNET_API_URL, skip_ws=True)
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
    p = argparse.ArgumentParser(description='Multi-Symbol OFI Paper Bot')
    p.add_argument('--coins', nargs='+', default=['ETH', 'OP'],
                   help='Coins to trade (default: ETH OP)')
    p.add_argument('--no-vol-spike', action='store_true',
                   help='Disable vol_spike filter (use OFI_pct80 only)')
    return p.parse_args()


def main():
    args = parse_args()
    coins = [c.upper() for c in args.coins]

    if args.no_vol_spike:
        import ofi_engine
        ofi_engine.VOL_SPIKE_THRESHOLD = 0.0

    tag = datetime.now(tz=timezone.utc).strftime('%Y%m%d_%H%M')
    log = setup_logging(tag)
    csv_path = LOG_DIR / f'multi_trades_{tag}.csv'
    csv_w = TradeCSV(csv_path)

    log.info('=' * 60)
    log.info('Multi-Symbol OFI Paper Trade Bot')
    log.info(f'Coins: {", ".join(coins)}')
    log.info(f'Filter: OFI_pct>=80  vol_spike>=1.5')
    log.info(f'Fee: {FEE_RT_BPS}bps RT (HL maker rebate)')
    log.info(f'Trades CSV: {csv_path}')
    log.info('NOTE: PAPER TRADE - no real orders')
    log.info('=' * 60)

    trader = MultiPaperTrader(coins, log, csv_w)
    ws_handler = HLMultiTradesWS(coins, trader)

    log.info('Seeding historical bars...')
    seed_from_history(trader)

    log.info('Connecting WebSocket...')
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
        for line in trader.summary().split('\n'):
            log.info(line)
        log.info(f'CSV: {csv_path}')
    finally:
        csv_w.close()
        ws_handler.stop()


if __name__ == '__main__':
    main()

"""
OFI Engine: リアルタイム 15min OFI + vol_spike 計算
====================================================
6ヶ月OOS検証確認済みパラメータ:
  - OFI rolling percentile rank: 50-bar window
  - vol_spike: volume / 20-bar rolling average
  - シグナル閾値: ofi_pct >= 80 AND vol_spike >= 1.5

Hyperliquid trades の side 変換:
  side='B' (bid = taker buy)  -> buy_vol
  side='A' (ask = taker sell) -> sell_vol

(Phase 4 ofi_engine.py と同一ロジック)
"""

from __future__ import annotations
import numpy as np
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional


OFI_PCT_THRESHOLD   = 80.0
VOL_SPIKE_THRESHOLD = 1.5
OFI_PCT_WINDOW      = 50
VOL_SPIKE_WINDOW    = 20
BAR_SECONDS         = 900    # 15 minutes


@dataclass
class BarAcc:
    bar_open_ts: int
    buy_vol:  float = 0.0
    sell_vol: float = 0.0
    n_trades: int   = 0
    high: float = 0.0
    low:  float = float('inf')
    open_px: Optional[float] = None
    close_px: Optional[float] = None

    @property
    def total_vol(self) -> float:
        return self.buy_vol + self.sell_vol

    @property
    def ofi(self) -> Optional[float]:
        t = self.total_vol
        if t < 1e-8 or self.n_trades < 3:
            return None
        return (self.buy_vol - self.sell_vol) / t

    def add_trade(self, side: str, px: float, sz: float):
        if self.open_px is None:
            self.open_px = px
        self.close_px = px
        self.high = max(self.high, px)
        self.low  = min(self.low, px)
        if side == 'B':
            self.buy_vol += sz
        else:
            self.sell_vol += sz
        self.n_trades += 1


@dataclass
class ClosedBar:
    ts:       int
    ofi:      float
    volume:   float
    n_trades: int
    open_px:  float
    close_px: float
    high:     float
    low:      float


@dataclass
class Signal:
    bar_ts:    int
    direction: int        # +1=Long, -1=Short
    ofi:       float
    ofi_pct:   float
    vol_spike: float
    entry_hint: float
    bar_dt:    str = field(init=False)

    def __post_init__(self):
        self.bar_dt = datetime.fromtimestamp(
            self.bar_ts, tz=timezone.utc).strftime('%Y-%m-%d %H:%M UTC')

    def __str__(self) -> str:
        side = 'LONG ' if self.direction > 0 else 'SHORT'
        return (f'[SIGNAL] {self.bar_dt}  {side}  '
                f'OFI={self.ofi:+.3f}  pct={self.ofi_pct:.1f}  '
                f'vol_spike={self.vol_spike:.2f}x  '
                f'entry~{self.entry_hint:.1f}')


class OFIEngine:
    def __init__(self, coin: str = 'ETH'):
        self.coin = coin
        self._ofi_hist   = deque(maxlen=OFI_PCT_WINDOW + 5)
        self._vol_hist   = deque(maxlen=VOL_SPIKE_WINDOW + 5)
        self._bar_hist   = []
        self._current    : Optional[BarAcc] = None
        self._last_bar_ts: Optional[int]    = None
        self._auto_closed_signal: Optional[Signal] = None

    def seed_history(self, candles: list[dict]):
        for c in sorted(candles, key=lambda x: x['t']):
            v = float(c['v'])
            self._ofi_hist.append(0.0)
            self._vol_hist.append(v)

    def add_trade(self, side: str, px: float, sz: float, trade_ts_ms: int):
        bar_ts = self._bar_ts(trade_ts_ms)
        if self._current is None:
            self._current = BarAcc(bar_open_ts=bar_ts)
        elif bar_ts != self._current.bar_open_ts:
            self._close_current_bar()
            self._current = BarAcc(bar_open_ts=bar_ts)
        self._current.add_trade(side, px, sz)

    def flush_bar(self, force_ts_ms: Optional[int] = None) -> Optional[Signal]:
        if self._current is not None and self._current.n_trades >= 3:
            self._auto_closed_signal = None
            return self._close_current_bar()
        if self._auto_closed_signal is not None:
            sig = self._auto_closed_signal
            self._auto_closed_signal = None
            return sig
        return None

    def _close_current_bar(self) -> Optional[Signal]:
        acc = self._current
        if acc is None or acc.n_trades < 3:
            if acc is not None:
                self._current = None
            return None
        ofi = acc.ofi
        if ofi is None:
            self._current = None
            return None
        vol = acc.total_vol
        self._ofi_hist.append(ofi)
        self._vol_hist.append(vol)
        bar = ClosedBar(
            ts=acc.bar_open_ts, ofi=ofi, volume=vol,
            n_trades=acc.n_trades,
            open_px=acc.open_px or 0.0,
            close_px=acc.close_px or 0.0,
            high=acc.high, low=acc.low,
        )
        self._bar_hist.append(bar)
        self._last_bar_ts = acc.bar_open_ts
        self._current = None
        signal = self._evaluate_signal(bar)
        self._auto_closed_signal = signal
        return signal

    def _evaluate_signal(self, bar: ClosedBar) -> Optional[Signal]:
        if len(self._ofi_hist) < OFI_PCT_WINDOW + 1:
            return None
        if len(self._vol_hist) < VOL_SPIKE_WINDOW + 1:
            return None
        ofi_arr = np.array(list(self._ofi_hist))
        current_ofi = ofi_arr[-1]
        window = ofi_arr[-(OFI_PCT_WINDOW + 1):-1]
        ofi_pct = float(np.sum(window < current_ofi) / OFI_PCT_WINDOW * 100)
        vol_arr  = np.array(list(self._vol_hist))
        cur_vol  = vol_arr[-1]
        vol_mean = float(np.mean(vol_arr[-(VOL_SPIKE_WINDOW + 1):-1]))
        vol_spike = cur_vol / max(vol_mean, 1e-8)
        if ofi_pct < OFI_PCT_THRESHOLD or vol_spike < VOL_SPIKE_THRESHOLD:
            return None
        direction = -1 if current_ofi > 0 else +1
        return Signal(
            bar_ts=bar.ts, direction=direction, ofi=current_ofi,
            ofi_pct=ofi_pct, vol_spike=vol_spike, entry_hint=bar.close_px,
        )

    @staticmethod
    def _bar_ts(ts_ms: int) -> int:
        ts_s = ts_ms // 1000
        return ts_s - (ts_s % BAR_SECONDS)

    @property
    def n_history(self) -> int:
        return len(self._ofi_hist)

    @property
    def is_warm(self) -> bool:
        return (len(self._ofi_hist) >= OFI_PCT_WINDOW + 1 and
                len(self._vol_hist) >= VOL_SPIKE_WINDOW + 1)

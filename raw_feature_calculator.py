import math
from collections import deque

class RawFeatureCalculator:
    """Computes Raw Features from a rolling window of 1m bars.
    Maintains per-symbol history (deque of recent bars)."""

    def __init__(self, max_history: int = 60):
        self._history: dict[str, deque] = {}  # symbol -> deque of Bar1m
        self._max = max_history

    def add_bar(self, bar) -> dict | None:
        """Add completed bar, compute features if enough history.
        Returns feature dict or None if insufficient data."""
        sym = bar.symbol
        if sym not in self._history:
            self._history[sym] = deque(maxlen=self._max)
        self._history[sym].append(bar)
        return self._compute(sym)

    def _compute(self, sym: str) -> dict | None:
        h = list(self._history[sym])
        n = len(h)
        if n < 2:
            return None

        closes = [b.close_price for b in h]
        highs = [b.high_price for b in h]
        lows = [b.low_price for b in h]
        volumes = [b.volume for b in h]

        # TR (current bar)
        c_prev = closes[-2]
        c_last = closes[-1]
        h_last = highs[-1]
        l_last = lows[-1]
        tr = max(h_last - l_last, abs(h_last - c_prev), abs(l_last - c_prev))

        # TR series for ATR
        trs = []
        for i in range(1, n):
            trs.append(max(
                highs[i] - lows[i],
                abs(highs[i] - closes[i-1]),
                abs(lows[i] - closes[i-1])
            ))

        # ATR10 = SMA(TR, 10)
        atr10 = sum(trs[-10:]) / min(len(trs), 10) if len(trs) >= 10 else None

        # ATR30 = SMA(TR, 30)
        atr30 = sum(trs[-30:]) / min(len(trs), 30) if len(trs) >= 30 else None

        # MA_ATR15 = SMA of rolling ATR10 over last 15 bars
        # Compute ATR10 at each position
        ma_atr15 = None
        if len(trs) >= 24:  # need at least 10+15-1=24 TR values
            atr10_series = []
            for i in range(9, len(trs)):
                atr10_series.append(sum(trs[i-9:i+1]) / 10)
            if len(atr10_series) >= 15:
                ma_atr15 = sum(atr10_series[-15:]) / 15

        # VOL10, VOL60
        vol10 = sum(volumes[-10:]) / min(n, 10) if n >= 10 else None
        vol60 = sum(volumes[-60:]) / min(n, 60) if n >= 60 else None

        # SLOPE_C_10 (linear regression slope, price units per bar)
        slope_c_10 = None
        if n >= 10:
            window = closes[-10:]
            N = 10
            sum_i = sum(range(N))
            sum_i2 = sum(i*i for i in range(N))
            sum_ic = sum(i * window[i] for i in range(N))
            sum_c = sum(window)
            denom = N * sum_i2 - sum_i * sum_i
            if denom != 0:
                slope_c_10 = (N * sum_ic - sum_i * sum_c) / denom

        # HV10 (sample stdev of log returns * sqrt(10))
        hv10 = None
        if n >= 11:
            log_returns = [math.log(closes[i] / closes[i-1])
                          for i in range(n-10, n)
                          if closes[i-1] > 0 and closes[i] > 0]
            if len(log_returns) == 10:
                mean_r = sum(log_returns) / 10
                var = sum((r - mean_r)**2 for r in log_returns) / 9  # sample var (N-1)
                hv10 = math.sqrt(var) * math.sqrt(10)

        # MA_HV15 = SMA of rolling HV10 over last 15 bars
        ma_hv15 = None
        if n >= 25:  # need 11+15-1=25 closes for 15 HV10 values
            hv10_series = []
            for end in range(10, n):
                rets = [math.log(closes[end-10+i+1] / closes[end-10+i])
                        for i in range(10)
                        if closes[end-10+i] > 0 and closes[end-10+i+1] > 0]
                if len(rets) == 10:
                    m = sum(rets) / 10
                    v = sum((r - m)**2 for r in rets) / 9
                    hv10_series.append(math.sqrt(v) * math.sqrt(10))
            if len(hv10_series) >= 15:
                ma_hv15 = sum(hv10_series[-15:]) / 15

        return {
            'symbol': sym,
            'bucket': h[-1].bucket,
            'close_price': c_last,
            'tr': tr,
            'atr10': atr10,
            'atr30': atr30,
            'ma_atr15': ma_atr15,
            'vol10': int(vol10) if vol10 else None,
            'vol60': int(vol60) if vol60 else None,
            'slope_c_10': slope_c_10,
            'hv10': hv10,
            'ma_hv15': ma_hv15,
        }

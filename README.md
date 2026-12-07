# tvdatafeed (v2.1.0)

Vendored and hardened copy of `rongardF/tvdatafeed` (`v2.1.0`, commit `e6f6aaa7de439ac6e454d9b26d2760ded8dc4923`).

## Improvements over original v2.1.0
- Fixed TradingView `critical_error: invalid_parameters` on `quote_add_symbols` (removed deprecated `force_permission` flag that caused intermittent `Connection to remote host was lost` drops).
- Properly closes WebSockets in `finally` blocks, generates fresh session IDs per call, handles TradingView heartbeat frames, breaks early on `symbol_error`/`critical_error`, and retries transient WebSocket errors.
- Fixed `403 Forbidden` on `search_symbol` by sending the required `Origin` header and URL-encoded query parameters with HTTP timeouts.
- Fixed Python 3.12+ regex `SyntaxWarning`s in `tvDatafeed/main.py`.
- Fixed lock-release/deadlock bugs and case-insensitive symbol validation in `TvDatafeedLive`.

## Installation

### From GitHub
```bash
pip install --upgrade --no-cache-dir git+https://github.com/neonlightzz/tv-datafeed.git
```

### From local directory
```bash
pip install .
```

### Build a wheel locally
```bash
pip wheel --no-deps . -w dist
pip install dist/tvdatafeed-2.1.0-py3-none-any.whl
```

## Quick Usage

```python
from tvDatafeed import TvDatafeed, Interval

tv = TvDatafeed()
df = tv.get_hist(symbol="BTCUSDT", exchange="BINANCE", interval=Interval.in_1_hour, n_bars=100)
print(df.head())
```

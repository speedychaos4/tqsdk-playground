# TQSdk Data Tools

Advanced data downloading and real-time monitoring tools for [TQSdk](https://github.com/shinnytech/tqsdk-python).

## Features

### Data Downloader
- **Batch Download**: Download historical data for options and their underlyings in one go
- **Incremental Updates**: Download only new/missing data to stay up-to-date
- **Smart Storage**: Efficient parquet-based storage with automatic deduplication
- **Scheduling**: Automated downloads on schedule (daily or interval-based)
- **Progress Tracking**: Real-time progress callbacks and statistics
- **Multiple Frequencies**: Support for minute, hourly, and daily bars
- **Options Support**: Automatic discovery of all options for underlying symbols

### Live Connector
- **Real-time Streaming**: Subscribe to quotes, klines (bars), and ticks
- **Callback System**: Flexible callback-based architecture for custom handling
- **Multiple Symbols**: Monitor multiple symbols simultaneously
- **Auto Reconnection**: Automatic reconnection on connection loss
- **Thread-Safe**: Safe for multi-threaded applications
- **Background Mode**: Run in background thread or blocking mode

## Installation

### Prerequisites

```bash
# Install TQSdk
pip install tqsdk

# Install additional dependencies
pip install pandas pyarrow
```

### Setup

1. Clone or copy the `tqsdk_data_tools` folder to your project
2. The package is ready to use!

## Quick Start

### Data Downloader

```python
from datetime import date, timedelta
from tqsdk import TqAuth
from tqsdk_data_tools import OptionsDataDownloader, DownloadConfig

# Configure authentication
auth = TqAuth("your_username", "your_password")

# Configure download
config = DownloadConfig(
    data_dir="./tqsdk_data",
    underlying_symbols=["SHFE.cu2009", "CFFEX.IO2009"],
    option_classes=["CALL", "PUT"],
    frequencies=[60, 300, 3600, 86400],  # 1min, 5min, 1hour, daily
    start_date=date.today() - timedelta(days=90),
    end_date=date.today(),
    download_underlying=True,
    download_options=True
)

# Create downloader and run
downloader = OptionsDataDownloader(config, auth)
stats = downloader.download_batch()

print(f"Downloaded {stats['downloaded']} files")
```

### Live Connector

```python
from tqsdk import TqAuth
from tqsdk_data_tools import LiveDataConnector, ConnectorConfig
from tqsdk_data_tools.live_connector import PrintCallback

# Configure
auth = TqAuth("your_username", "your_password")
config = ConnectorConfig(auto_reconnect=True, update_interval=0.5)

# Create connector
connector = LiveDataConnector(config, auth)

# Subscribe to data
callback = PrintCallback()
connector.subscribe_quote("SHFE.cu2009", callback)
connector.subscribe_kline("SHFE.cu2009", 60, callback)  # 1-minute bars

# Start monitoring
connector.start(blocking=True)  # or blocking=False for background
```

## Documentation

### Data Downloader API

#### DownloadConfig

Configuration for data downloading.

```python
@dataclass
class DownloadConfig:
    data_dir: str = "./tqsdk_data"              # Storage directory
    underlying_symbols: List[str] = []           # Underlying symbols
    option_classes: List[str] = ["CALL", "PUT"] # Option types
    frequencies: List[int] = [60, 3600, 86400]  # Bar frequencies (seconds)
    start_date: date = None                      # Start date
    end_date: date = None                        # End date (None = today)
    download_underlying: bool = True             # Download underlyings
    download_options: bool = True                # Download options
    download_ticks: bool = False                 # Download tick data
    adj_type: Optional[str] = None              # Adjustment type (for stocks)
    max_concurrent: int = 5                      # Max concurrent downloads
    progress_callback: Optional[callable] = None # Progress callback
```

#### OptionsDataDownloader

Main downloader class.

**Methods:**

- `download_batch(incremental=False)`: Download data in batch mode
- `download_incremental(lookback_days=7)`: Download only new data
- `load_data(symbol, frequency, start_date=None, end_date=None)`: Load downloaded data
- `get_storage_summary()`: Get storage statistics

**Example:**

```python
downloader = OptionsDataDownloader(config, auth)

# Batch download
stats = downloader.download_batch()

# Incremental update
stats = downloader.download_incremental(lookback_days=7)

# Load data
data = downloader.load_data("SHFE.cu2009", 86400)  # Daily bars
print(data.tail())
```

#### DownloadScheduler

Scheduler for automated downloads.

**Methods:**

- `schedule_daily(run_time, on_success=None, on_error=None)`: Schedule daily at specific time
- `schedule_interval(hours, on_success=None, on_error=None)`: Schedule at intervals
- `start(blocking=False)`: Start scheduler
- `stop(timeout=None)`: Stop scheduler
- `run_once()`: Manual trigger

**Example:**

```python
from datetime import time
from tqsdk_data_tools.data_downloader import DownloadScheduler

scheduler = DownloadScheduler(downloader)

# Schedule daily at 6 PM
scheduler.schedule_daily(
    run_time=time(18, 0, 0),
    on_success=lambda stats: print(f"Downloaded {stats['downloaded']} files"),
    on_error=lambda err: print(f"Error: {err}")
)

scheduler.start(blocking=True)
```

### Live Connector API

#### ConnectorConfig

Configuration for live connector.

```python
@dataclass
class ConnectorConfig:
    auto_reconnect: bool = True              # Auto reconnection
    reconnect_interval: int = 5              # Reconnect interval (seconds)
    max_reconnect_attempts: Optional[int] = None  # Max attempts (None = infinite)
    update_interval: float = 0.1             # Min update interval (seconds)
    enable_logging: bool = True              # Enable logging
    log_level: str = "INFO"                  # Log level
    thread_safe: bool = True                 # Thread safety
    buffer_size: int = 1000                  # Buffer size
```

#### LiveDataConnector

Main connector class.

**Methods:**

- `subscribe_quote(symbol, callback)`: Subscribe to real-time quotes
- `subscribe_kline(symbol, duration_seconds, callback, data_length=200)`: Subscribe to klines
- `subscribe_tick(symbol, callback, data_length=200)`: Subscribe to ticks
- `start(blocking=False)`: Start connector
- `stop(timeout=5.0)`: Stop connector
- `is_running()`: Check if running
- `is_connected()`: Check if connected

**Example:**

```python
connector = LiveDataConnector(config, auth)

# Subscribe
connector.subscribe_quote("SHFE.cu2009", my_callback)
connector.subscribe_kline("SHFE.cu2009", 60, my_callback)  # 1-min bars
connector.subscribe_kline("SHFE.cu2009", 300, my_callback) # 5-min bars

# Start
connector.start(blocking=False)  # Background mode

# Later...
connector.stop()
```

#### Callbacks

Base callback classes for handling data updates.

**QuoteCallback:**

```python
class MyQuoteCallback(QuoteCallback):
    def on_quote(self, symbol, quote, **kwargs):
        print(f"{symbol}: {quote.last_price}")
```

**KlineCallback:**

```python
class MyKlineCallback(KlineCallback):
    def on_kline(self, symbol, klines, **kwargs):
        latest = klines.iloc[-1]
        print(f"{symbol}: Close={latest.close}")
```

**MultiCallback:**

```python
class MyCallback(MultiCallback):
    def on_quote_update(self, symbol, quote, **kwargs):
        # Handle quotes
        pass

    def on_kline_update(self, symbol, klines, **kwargs):
        # Handle klines
        pass

    def on_tick_update(self, symbol, ticks, **kwargs):
        # Handle ticks
        pass
```

**PrintCallback:**

Built-in callback for debugging.

```python
callback = PrintCallback(verbose=False)
connector.subscribe_quote("SHFE.cu2009", callback)
```

**LambdaCallback:**

Quick callback using lambda functions.

```python
from tqsdk_data_tools.live_connector import LambdaCallback

callback = LambdaCallback(
    on_data_fn=lambda symbol, data, **kw: print(f"{symbol} updated"),
    on_error_fn=lambda symbol, err: print(f"Error: {err}"),
    on_connect_fn=lambda: print("Connected"),
    on_disconnect_fn=lambda: print("Disconnected")
)

connector.subscribe_quote("SHFE.cu2009", callback)
```

## Examples

See the `examples/` directory for complete examples:

1. **download_options_data.py**: Batch download options and underlying data
2. **incremental_update.py**: Incremental updates with scheduling
3. **realtime_monitor.py**: Real-time monitoring with custom callbacks
4. **combined_workflow.py**: Combined historical + real-time analysis

### Running Examples

```bash
cd tqsdk_data_tools/examples

# Download historical data
python download_options_data.py

# Setup scheduled updates
python incremental_update.py

# Monitor real-time data
python realtime_monitor.py

# Combined workflow
python combined_workflow.py
```

## Advanced Usage

### Custom Storage Location

```python
config = DownloadConfig(
    data_dir="/custom/path/to/data",
    # ... other config
)
```

### Progress Tracking

```python
def progress_callback(progress, symbol, stats):
    print(f"Progress: {progress:.1f}% | Current: {symbol}")
    print(f"Downloaded: {stats['downloaded']}, Failed: {stats['failed']}")

config = DownloadConfig(
    # ... other config
    progress_callback=progress_callback
)
```

### Multiple Underlyings

```python
config = DownloadConfig(
    underlying_symbols=[
        "SHFE.cu2009",   # Copper
        "SHFE.au2012",   # Gold
        "CFFEX.IO2009",  # China 50 ETF
        "CFFEX.IF2009",  # CSI 300 Index
    ],
    # ... other config
)
```

### Custom Frequencies

```python
config = DownloadConfig(
    frequencies=[
        60,      # 1 minute
        300,     # 5 minutes
        900,     # 15 minutes
        1800,    # 30 minutes
        3600,    # 1 hour
        86400,   # 1 day
    ],
    # ... other config
)
```

### Background Monitoring

```python
# Start connector in background
connector.start(blocking=False)

# Do other work
import time
while True:
    time.sleep(1)

    # Access current data anytime
    quote = connector.get_quote("SHFE.cu2009")
    if quote:
        print(quote.last_price)

    # Stop when done
    if some_condition:
        break

connector.stop()
```

### Error Handling

```python
class MyCallback(QuoteCallback):
    def on_quote(self, symbol, quote, **kwargs):
        try:
            # Your logic
            pass
        except Exception as e:
            print(f"Error processing {symbol}: {e}")

    def on_error(self, symbol, error):
        print(f"Data error for {symbol}: {error}")

    def on_disconnect(self):
        print("Connection lost! Reconnecting...")
```

## Data Storage Format

Downloaded data is stored in an efficient parquet format:

```
tqsdk_data/
├── bars/
│   ├── SHFE_cu2009/
│   │   ├── SHFE_cu2009_1min_2024-01-01_2024-03-31.parquet
│   │   ├── SHFE_cu2009_1hour_2024-01-01_2024-03-31.parquet
│   │   └── SHFE_cu2009_1day_2024-01-01_2024-03-31.parquet
│   └── SHFE_cu2009C48000/
│       └── ...
├── ticks/
│   └── ...
└── metadata/
    └── download_tracker.json
```

### Loading Data

```python
import pandas as pd

# Via downloader
data = downloader.load_data("SHFE.cu2009", 86400)

# Or directly
data = pd.read_parquet("tqsdk_data/bars/SHFE_cu2009/SHFE_cu2009_1day_2024-01-01_2024-03-31.parquet")
```

## Performance Tips

1. **Batch Downloads**: Download all symbols at once for better efficiency
2. **Incremental Updates**: Use incremental mode to avoid re-downloading existing data
3. **Parquet Format**: Data is stored in compressed parquet format for fast loading
4. **Concurrent Downloads**: Adjust `max_concurrent` for your network
5. **Update Interval**: Adjust `update_interval` in ConnectorConfig for your needs
6. **Background Mode**: Use `blocking=False` for non-blocking operation

## Troubleshooting

### Authentication Errors

```python
# Make sure you have a valid TQSdk account
auth = TqAuth("your_email@example.com", "your_password")

# Or use your phone number
auth = TqAuth("your_phone_number", "your_password")
```

### Connection Issues

```python
# Enable auto-reconnection
config = ConnectorConfig(
    auto_reconnect=True,
    reconnect_interval=5,
    max_reconnect_attempts=10
)
```

### Data Not Updating

```python
# Check if connector is running
if connector.is_running():
    print("Running")
else:
    print("Not running - call connector.start()")

# Check connection status
if connector.is_connected():
    print("Connected")
else:
    print("Not connected - check authentication")
```

### Missing Data

```python
# Use incremental download to fill gaps
stats = downloader.download_incremental(lookback_days=30)

# Check what's been downloaded
summary = downloader.get_storage_summary()
print(summary)
```

## License

This project follows the same license as TQSdk.

## Contributing

Contributions are welcome! Please feel free to submit issues and pull requests.

## Support

For TQSdk-related questions, see:
- TQSdk Documentation: https://doc.shinnytech.com/tqsdk/latest/
- TQSdk GitHub: https://github.com/shinnytech/tqsdk-python

For questions about these tools, please open an issue on GitHub.

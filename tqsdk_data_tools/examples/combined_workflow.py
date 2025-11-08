"""
Example: Combined workflow - Download historical data and monitor live

This example demonstrates a complete workflow:
1. Download historical options data
2. Load and analyze the data
3. Start real-time monitoring of selected options
4. Combine historical and real-time analysis
"""
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
import signal
import pandas as pd

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from tqsdk import TqAuth, TqApi
from tqsdk_data_tools import (
    OptionsDataDownloader, DownloadConfig,
    LiveDataConnector, ConnectorConfig
)
from tqsdk_data_tools.live_connector import MultiCallback


class OptionsAnalyzer(MultiCallback):
    """Analyzer that combines historical and real-time data"""

    def __init__(self, downloader: OptionsDataDownloader):
        self.downloader = downloader
        self.historical_cache = {}
        self.alerts = []

    def load_historical(self, symbol: str, frequency: int, days: int = 30):
        """Load historical data for a symbol"""
        end_date = date.today()
        start_date = end_date - timedelta(days=days)

        data = self.downloader.load_data(symbol, frequency, start_date, end_date)
        if data is not None:
            self.historical_cache[f"{symbol}_{frequency}"] = data
            return data
        return None

    def get_historical_stats(self, symbol: str, frequency: int):
        """Get historical statistics"""
        key = f"{symbol}_{frequency}"
        if key not in self.historical_cache:
            self.load_historical(symbol, frequency)

        if key in self.historical_cache:
            data = self.historical_cache[key]
            return {
                'mean': data['close'].mean(),
                'std': data['close'].std(),
                'min': data['close'].min(),
                'max': data['close'].max(),
                'volume_avg': data['volume'].mean()
            }
        return None

    def on_quote_update(self, symbol, quote, **kwargs):
        """Handle real-time quote update"""
        # Compare with historical data
        stats = self.get_historical_stats(symbol, 86400)  # Daily stats

        if stats:
            current_price = quote.last_price

            # Check if price is outside 2 standard deviations
            if current_price > stats['mean'] + 2 * stats['std']:
                alert = f"[HIGH ALERT] {symbol}: Price {current_price:.2f} is above 2σ (mean={stats['mean']:.2f})"
                print(alert)
                self.alerts.append({'time': datetime.now(), 'message': alert})

            elif current_price < stats['mean'] - 2 * stats['std']:
                alert = f"[LOW ALERT] {symbol}: Price {current_price:.2f} is below 2σ (mean={stats['mean']:.2f})"
                print(alert)
                self.alerts.append({'time': datetime.now(), 'message': alert})

    def on_kline_update(self, symbol, klines, **kwargs):
        """Handle real-time kline update"""
        if len(klines) < 2:
            return

        latest = klines.iloc[-1]
        stats = self.get_historical_stats(symbol, kwargs.get('duration_seconds', 60))

        if stats:
            # Check for unusual volume
            if latest.volume > stats['volume_avg'] * 3:
                alert = f"[VOLUME] {symbol}: Volume {latest.volume:,} is 3x average ({stats['volume_avg']:,.0f})"
                print(alert)
                self.alerts.append({'time': datetime.now(), 'message': alert})


# Global connector
connector = None


def signal_handler(sig, frame):
    """Handle Ctrl+C"""
    global connector
    print("\n\nShutting down...")
    if connector:
        connector.stop()
    sys.exit(0)


def main():
    global connector

    print("=" * 80)
    print("Combined Historical + Real-time Analysis Workflow")
    print("=" * 80)

    # Configuration
    username = "your_username"  # Replace with your credentials
    password = "your_password"

    auth = TqAuth(username, password)

    # Step 1: Download historical data (if not already done)
    print("\n[Step 1] Downloading historical data...")
    print("-" * 80)

    download_config = DownloadConfig(
        data_dir="./tqsdk_data",
        underlying_symbols=["SHFE.cu2009"],
        option_classes=["CALL", "PUT"],
        frequencies=[60, 300, 3600, 86400],  # 1min, 5min, 1hour, daily
        start_date=date.today() - timedelta(days=90),
        end_date=date.today(),
        download_underlying=True,
        download_options=True,
        download_ticks=False
    )

    downloader = OptionsDataDownloader(download_config, auth)

    # Do incremental download (only missing data)
    download_stats = downloader.download_incremental(lookback_days=7)

    print(f"\nDownload complete: {download_stats['downloaded']} files, "
          f"{download_stats['skipped']} skipped")

    # Step 2: Get option symbols to monitor
    print("\n[Step 2] Querying options to monitor...")
    print("-" * 80)

    api = TqApi(auth=auth)

    # Query ATM options for the underlying
    underlying = "SHFE.cu2009"
    underlying_quote = api.get_quote(underlying)

    # Get ATM call and put options
    atm_calls = api.query_atm_options(
        underlying_symbol=underlying,
        underlying_price=underlying_quote.last_price,
        price_level=[0, 1, -1],  # ATM, OTM, ITM
        option_class="CALL"
    )

    atm_puts = api.query_atm_options(
        underlying_symbol=underlying,
        underlying_price=underlying_quote.last_price,
        price_level=[0, 1, -1],
        option_class="PUT"
    )

    api.close()

    # Combine options to monitor
    options_to_monitor = []
    if atm_calls:
        options_to_monitor.extend([opt for opt in atm_calls if opt])
    if atm_puts:
        options_to_monitor.extend([opt for opt in atm_puts if opt])

    print(f"Found {len(options_to_monitor)} options to monitor:")
    for opt in options_to_monitor:
        print(f"  - {opt}")

    # Step 3: Load and analyze historical data
    print("\n[Step 3] Analyzing historical data...")
    print("-" * 80)

    # Analyze underlying
    underlying_daily = downloader.load_data(underlying, 86400)
    if underlying_daily is not None:
        print(f"\n{underlying} historical statistics (daily):")
        print(f"  Period: {underlying_daily['datetime'].min()} to {underlying_daily['datetime'].max()}")
        print(f"  Mean close: {underlying_daily['close'].mean():.2f}")
        print(f"  Std dev: {underlying_daily['close'].std():.2f}")
        print(f"  Min: {underlying_daily['close'].min():.2f}")
        print(f"  Max: {underlying_daily['close'].max():.2f}")

    # Step 4: Start real-time monitoring with historical context
    print("\n[Step 4] Starting real-time monitoring...")
    print("-" * 80)

    connector_config = ConnectorConfig(
        auto_reconnect=True,
        update_interval=0.5,
        log_level="INFO"
    )

    connector = LiveDataConnector(connector_config, auth)
    analyzer = OptionsAnalyzer(downloader)

    # Subscribe to underlying
    connector.subscribe_quote(underlying, analyzer)
    connector.subscribe_kline(underlying, 60, analyzer)
    connector.subscribe_kline(underlying, 300, analyzer)

    # Subscribe to options
    for option_symbol in options_to_monitor:
        connector.subscribe_quote(option_symbol, analyzer)
        connector.subscribe_kline(option_symbol, 60, analyzer)

    print(f"\nSubscribed to {1 + len(options_to_monitor)} symbols")
    print("Monitoring with historical context... Press Ctrl+C to stop.\n")

    # Register signal handler
    signal.signal(signal.SIGINT, signal_handler)

    # Start monitoring
    connector.start(blocking=True)


def analysis_example():
    """Separate analysis example using downloaded data"""
    username = "your_username"
    password = "your_password"

    auth = TqAuth(username, password)

    # Load downloader to access data
    config = DownloadConfig(
        data_dir="./tqsdk_data",
        underlying_symbols=["SHFE.cu2009"],
        start_date=date.today() - timedelta(days=90),
        end_date=date.today()
    )

    downloader = OptionsDataDownloader(config, auth)

    # Load data
    symbol = "SHFE.cu2009"
    daily_data = downloader.load_data(symbol, 86400)
    hourly_data = downloader.load_data(symbol, 3600)

    if daily_data is not None:
        print(f"Loaded {len(daily_data)} daily bars")

        # Calculate some statistics
        daily_data['returns'] = daily_data['close'].pct_change()
        daily_data['sma_20'] = daily_data['close'].rolling(window=20).mean()
        daily_data['sma_50'] = daily_data['close'].rolling(window=50).mean()

        print("\nRecent data with indicators:")
        print(daily_data[['datetime', 'close', 'returns', 'sma_20', 'sma_50']].tail(10))

        # Volatility
        volatility = daily_data['returns'].std() * (252 ** 0.5)  # Annualized
        print(f"\nAnnualized volatility: {volatility:.2%}")


if __name__ == "__main__":
    # Run combined workflow
    main()

    # Or run separate analysis
    # analysis_example()

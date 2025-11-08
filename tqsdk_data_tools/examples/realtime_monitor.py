"""
Example: Real-time data monitoring with live connector

This example demonstrates how to:
1. Subscribe to real-time quotes, klines, and ticks
2. Use callbacks to handle data updates
3. Monitor multiple symbols simultaneously
4. Handle connection events
"""
import sys
from datetime import datetime
from pathlib import Path
import signal
import time

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from tqsdk import TqAuth
from tqsdk_data_tools import LiveDataConnector, ConnectorConfig
from tqsdk_data_tools.live_connector import (
    QuoteCallback, KlineCallback, MultiCallback, PrintCallback
)


# Global connector reference for signal handler
connector = None


class MyQuoteMonitor(QuoteCallback):
    """Custom quote monitor with price change detection"""

    def __init__(self):
        self.last_prices = {}

    def on_quote(self, symbol, quote, **kwargs):
        """Handle quote update"""
        current_price = quote.last_price

        # Check for price change
        if symbol in self.last_prices:
            last_price = self.last_prices[symbol]
            change = current_price - last_price
            change_pct = (change / last_price) * 100 if last_price > 0 else 0

            if abs(change_pct) > 0.1:  # More than 0.1% change
                print(f"[ALERT] {symbol}: {last_price:.2f} -> {current_price:.2f} "
                      f"({change_pct:+.2f}%)")

        self.last_prices[symbol] = current_price

    def on_connect(self):
        print(f"[{datetime.now()}] Connected to market data feed")

    def on_disconnect(self):
        print(f"[{datetime.now()}] Disconnected from market data feed")

    def on_error(self, symbol, error):
        print(f"[ERROR] {symbol}: {error}")


class My1MinBarMonitor(KlineCallback):
    """Monitor 1-minute bars and detect volume spikes"""

    def on_kline(self, symbol, klines, **kwargs):
        """Handle kline update"""
        if len(klines) < 2:
            return

        latest = klines.iloc[-1]
        previous = klines.iloc[-2]

        # Detect volume spike (2x previous bar)
        if latest.volume > previous.volume * 2:
            print(f"[VOLUME SPIKE] {symbol}: {latest.volume:,} "
                  f"(prev: {previous.volume:,}) at {latest.datetime}")

    def on_connect(self):
        print(f"[{datetime.now()}] Kline monitor connected")


class MyOptionsMonitor(MultiCallback):
    """Monitor options with Greeks calculations (placeholder)"""

    def on_quote_update(self, symbol, quote, **kwargs):
        """Monitor option quote"""
        if hasattr(quote, 'option_class'):  # This is an option
            print(f"[OPTION] {symbol} ({quote.option_class}): "
                  f"Last={quote.last_price:.4f} "
                  f"Bid={quote.bid_price1:.4f} Ask={quote.ask_price1:.4f} "
                  f"Volume={quote.volume}")

    def on_kline_update(self, symbol, klines, **kwargs):
        """Monitor option kline"""
        if len(klines) > 0:
            latest = klines.iloc[-1]
            print(f"[OPTION BAR] {symbol}: O={latest.open:.4f} "
                  f"H={latest.high:.4f} L={latest.low:.4f} C={latest.close:.4f}")


def signal_handler(sig, frame):
    """Handle Ctrl+C gracefully"""
    global connector
    print("\n\nShutting down connector...")
    if connector:
        connector.stop()
    sys.exit(0)


def example_simple_monitoring():
    """Simple example with print callback"""
    global connector

    print("=" * 80)
    print("Simple Real-time Monitoring Example")
    print("=" * 80)

    # Configuration
    username = "your_username"  # Replace with your TQSdk username
    password = "your_password"  # Replace with your TQSdk password

    auth = TqAuth(username, password)
    config = ConnectorConfig(
        auto_reconnect=True,
        update_interval=0.5,  # Update every 500ms
        log_level="INFO"
    )

    # Create connector
    connector = LiveDataConnector(config, auth)

    # Subscribe to quotes with simple print callback
    symbols = ["SHFE.cu2009", "SHFE.au2012", "CFFEX.IF2009"]
    callback = PrintCallback(verbose=False)

    for symbol in symbols:
        connector.subscribe_quote(symbol, callback)
        connector.subscribe_kline(symbol, 60, callback)  # 1-minute bars

    print(f"Subscribed to {len(symbols)} symbols")
    print("Monitoring... Press Ctrl+C to stop.\n")

    # Register signal handler
    signal.signal(signal.SIGINT, signal_handler)

    # Start monitoring (blocking)
    connector.start(blocking=True)


def example_advanced_monitoring():
    """Advanced example with custom callbacks"""
    global connector

    print("=" * 80)
    print("Advanced Real-time Monitoring Example")
    print("=" * 80)

    # Configuration
    username = "your_username"
    password = "your_password"

    auth = TqAuth(username, password)
    config = ConnectorConfig(
        auto_reconnect=True,
        update_interval=0.1,  # Update every 100ms for faster response
        log_level="INFO"
    )

    # Create connector
    connector = LiveDataConnector(config, auth)

    # Setup different monitors
    quote_monitor = MyQuoteMonitor()
    bar_monitor = My1MinBarMonitor()
    options_monitor = MyOptionsMonitor()

    # Subscribe underlying futures
    underlying_symbols = ["SHFE.cu2009", "SHFE.au2012"]
    for symbol in underlying_symbols:
        connector.subscribe_quote(symbol, quote_monitor)
        connector.subscribe_kline(symbol, 60, bar_monitor)  # 1-min bars
        connector.subscribe_kline(symbol, 300, bar_monitor)  # 5-min bars

    print(f"Subscribed to {len(underlying_symbols)} underlying symbols")

    # Subscribe to options (example - you'd get actual option symbols from query_options)
    option_symbols = [
        "SHFE.cu2009C48000",  # Example call option
        "SHFE.cu2009P46000",  # Example put option
    ]

    for symbol in option_symbols:
        connector.subscribe_quote(symbol, options_monitor)
        connector.subscribe_kline(symbol, 60, options_monitor)

    print(f"Subscribed to {len(option_symbols)} option symbols")
    print("\nActive subscriptions:")
    for sub in connector.get_subscriptions():
        print(f"  - {sub}")

    print("\nMonitoring... Press Ctrl+C to stop.\n")

    # Register signal handler
    signal.signal(signal.SIGINT, signal_handler)

    # Start monitoring (blocking)
    connector.start(blocking=True)


def example_background_monitoring():
    """Example running connector in background"""
    username = "your_username"
    password = "your_password"

    auth = TqAuth(username, password)
    config = ConnectorConfig(
        auto_reconnect=True,
        update_interval=0.5,
        log_level="INFO"
    )

    # Create connector
    connector = LiveDataConnector(config, auth)

    # Subscribe
    callback = PrintCallback(verbose=False)
    connector.subscribe_quote("SHFE.cu2009", callback)
    connector.subscribe_kline("SHFE.cu2009", 60, callback)

    # Start in background (non-blocking)
    connector.start(blocking=False)

    print("Connector running in background...")
    print("Doing other work...")

    # Simulate other work
    try:
        for i in range(60):
            time.sleep(1)

            # Access current data anytime
            if i % 10 == 0:
                quote = connector.get_quote("SHFE.cu2009")
                if quote:
                    print(f"\n[Main Thread] Current price: {quote.last_price}\n")

    except KeyboardInterrupt:
        print("\nStopping...")

    # Stop connector
    connector.stop()
    print("Connector stopped")


def example_lambda_callback():
    """Example using simple lambda callbacks"""
    username = "your_username"
    password = "your_password"

    auth = TqAuth(username, password)
    config = ConnectorConfig(update_interval=0.5)

    connector = LiveDataConnector(config, auth)

    # Use lambda callback for quick prototyping
    from tqsdk_data_tools.live_connector.callbacks import LambdaCallback

    callback = LambdaCallback(
        on_data_fn=lambda symbol, data, **kw: print(f"{symbol}: {data.last_price if hasattr(data, 'last_price') else 'updated'}"),
        on_connect_fn=lambda: print("Connected!"),
        on_disconnect_fn=lambda: print("Disconnected!"),
        on_error_fn=lambda symbol, err: print(f"Error on {symbol}: {err}")
    )

    connector.subscribe_quote("SHFE.cu2009", callback)

    signal.signal(signal.SIGINT, lambda s, f: connector.stop() or sys.exit(0))

    connector.start(blocking=True)


if __name__ == "__main__":
    # Choose which example to run:

    # 1. Simple monitoring with print callback
    example_simple_monitoring()

    # 2. Advanced monitoring with custom callbacks
    # example_advanced_monitoring()

    # 3. Background monitoring (non-blocking)
    # example_background_monitoring()

    # 4. Lambda callback for quick prototyping
    # example_lambda_callback()

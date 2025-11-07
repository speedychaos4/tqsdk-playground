"""
Callback interfaces for handling real-time data updates
"""
from abc import ABC, abstractmethod
from typing import Any, Dict
import pandas as pd


class DataCallback(ABC):
    """Base class for data callbacks"""

    @abstractmethod
    def on_data(self, symbol: str, data: Any, **kwargs):
        """Called when new data is received

        Args:
            symbol: Symbol that was updated
            data: Data object (Quote, DataFrame, etc.)
            **kwargs: Additional metadata
        """
        pass

    def on_error(self, symbol: str, error: Exception):
        """Called when an error occurs

        Args:
            symbol: Symbol that caused the error
            error: Exception that occurred
        """
        pass

    def on_connect(self):
        """Called when connection is established"""
        pass

    def on_disconnect(self):
        """Called when connection is lost"""
        pass


class QuoteCallback(DataCallback):
    """Callback for real-time quote updates

    Override on_quote() to handle quote updates
    """

    def on_data(self, symbol: str, data: Any, **kwargs):
        """Internal routing to on_quote"""
        self.on_quote(symbol, data, **kwargs)

    @abstractmethod
    def on_quote(self, symbol: str, quote: Any, **kwargs):
        """Called when quote is updated

        Args:
            symbol: Symbol that was updated
            quote: Quote object from TQSdk
            **kwargs: Additional metadata (e.g., 'changed_fields')
        """
        pass


class KlineCallback(DataCallback):
    """Callback for real-time kline (bar) updates

    Override on_kline() to handle kline updates
    """

    def on_data(self, symbol: str, data: Any, **kwargs):
        """Internal routing to on_kline"""
        self.on_kline(symbol, data, **kwargs)

    @abstractmethod
    def on_kline(self, symbol: str, klines: pd.DataFrame, **kwargs):
        """Called when kline data is updated

        Args:
            symbol: Symbol that was updated
            klines: DataFrame with kline data
            **kwargs: Additional metadata (e.g., 'duration_seconds')
        """
        pass


class TickCallback(DataCallback):
    """Callback for real-time tick updates

    Override on_tick() to handle tick updates
    """

    def on_data(self, symbol: str, data: Any, **kwargs):
        """Internal routing to on_tick"""
        self.on_tick(symbol, data, **kwargs)

    @abstractmethod
    def on_tick(self, symbol: str, ticks: pd.DataFrame, **kwargs):
        """Called when tick data is updated

        Args:
            symbol: Symbol that was updated
            ticks: DataFrame with tick data
            **kwargs: Additional metadata
        """
        pass


class MultiCallback(DataCallback):
    """Convenience callback that can handle multiple data types

    Override the specific methods you need:
    - on_quote_update() for quotes
    - on_kline_update() for klines
    - on_tick_update() for ticks
    """

    def on_data(self, symbol: str, data: Any, **kwargs):
        """Route to appropriate handler based on data type"""
        data_type = kwargs.get('data_type')

        if data_type == 'quote':
            self.on_quote_update(symbol, data, **kwargs)
        elif data_type == 'kline':
            self.on_kline_update(symbol, data, **kwargs)
        elif data_type == 'tick':
            self.on_tick_update(symbol, data, **kwargs)

    def on_quote_update(self, symbol: str, quote: Any, **kwargs):
        """Override to handle quote updates"""
        pass

    def on_kline_update(self, symbol: str, klines: pd.DataFrame, **kwargs):
        """Override to handle kline updates"""
        pass

    def on_tick_update(self, symbol: str, ticks: pd.DataFrame, **kwargs):
        """Override to handle tick updates"""
        pass


class LambdaCallback(DataCallback):
    """Simple callback using lambda functions

    Example:
        callback = LambdaCallback(
            on_data_fn=lambda symbol, data: print(f"{symbol}: {data}"),
            on_error_fn=lambda symbol, error: print(f"Error: {error}")
        )
    """

    def __init__(self, on_data_fn=None, on_error_fn=None,
                 on_connect_fn=None, on_disconnect_fn=None):
        """Initialize with function handlers

        Args:
            on_data_fn: Function to handle data updates
            on_error_fn: Function to handle errors
            on_connect_fn: Function to handle connection
            on_disconnect_fn: Function to handle disconnection
        """
        self._on_data_fn = on_data_fn
        self._on_error_fn = on_error_fn
        self._on_connect_fn = on_connect_fn
        self._on_disconnect_fn = on_disconnect_fn

    def on_data(self, symbol: str, data: Any, **kwargs):
        if self._on_data_fn:
            self._on_data_fn(symbol, data, **kwargs)

    def on_error(self, symbol: str, error: Exception):
        if self._on_error_fn:
            self._on_error_fn(symbol, error)

    def on_connect(self):
        if self._on_connect_fn:
            self._on_connect_fn()

    def on_disconnect(self):
        if self._on_disconnect_fn:
            self._on_disconnect_fn()


class PrintCallback(MultiCallback):
    """Debug callback that prints all updates

    Useful for testing and debugging
    """

    def __init__(self, verbose: bool = False):
        """Initialize print callback

        Args:
            verbose: If True, print full data. If False, print summary only.
        """
        self.verbose = verbose

    def on_quote_update(self, symbol: str, quote: Any, **kwargs):
        if self.verbose:
            print(f"[QUOTE] {symbol}: {quote}")
        else:
            print(f"[QUOTE] {symbol}: last={getattr(quote, 'last_price', 'N/A')} "
                  f"bid={getattr(quote, 'bid_price1', 'N/A')} "
                  f"ask={getattr(quote, 'ask_price1', 'N/A')}")

    def on_kline_update(self, symbol: str, klines: pd.DataFrame, **kwargs):
        duration = kwargs.get('duration_seconds', 'N/A')
        if self.verbose:
            print(f"[KLINE] {symbol} ({duration}s): {len(klines)} bars")
            print(klines.tail())
        else:
            last_bar = klines.iloc[-1] if len(klines) > 0 else None
            if last_bar is not None:
                print(f"[KLINE] {symbol} ({duration}s): "
                      f"O={last_bar.open} H={last_bar.high} "
                      f"L={last_bar.low} C={last_bar.close}")

    def on_tick_update(self, symbol: str, ticks: pd.DataFrame, **kwargs):
        if self.verbose:
            print(f"[TICK] {symbol}: {len(ticks)} ticks")
            print(ticks.tail())
        else:
            last_tick = ticks.iloc[-1] if len(ticks) > 0 else None
            if last_tick is not None:
                print(f"[TICK] {symbol}: last={last_tick.last_price}")

    def on_error(self, symbol: str, error: Exception):
        print(f"[ERROR] {symbol}: {error}")

    def on_connect(self):
        print("[STATUS] Connected")

    def on_disconnect(self):
        print("[STATUS] Disconnected")

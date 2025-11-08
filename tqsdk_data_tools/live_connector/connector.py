"""
Main live data connector for real-time monitoring
"""
import asyncio
import logging
import threading
import time
from typing import Dict, List, Optional, Any
from collections import defaultdict

from tqsdk import TqApi, TqAuth

from .config import ConnectorConfig, SubscriptionConfig, DataType
from .callbacks import DataCallback


logger = logging.getLogger(__name__)


class LiveDataConnector:
    """Real-time data connector for monitoring purposes

    Features:
    - Subscribe to quotes, klines, and ticks
    - Callback-based data handling
    - Automatic reconnection
    - Thread-safe operations
    - Multiple callbacks per subscription
    - Background thread or blocking mode

    Example:
        connector = LiveDataConnector(config, auth)
        connector.subscribe_quote("SHFE.cu2009", my_callback)
        connector.start()  # Runs in background
        # ... do other work ...
        connector.stop()
    """

    def __init__(self, config: ConnectorConfig, auth: TqAuth):
        """Initialize connector

        Args:
            config: Connector configuration
            auth: TQSdk authentication
        """
        self.config = config
        self.auth = auth

        # API instance
        self._api: Optional[TqApi] = None
        self._api_lock = threading.RLock() if config.thread_safe else None

        # Subscription management
        self._subscriptions: Dict[str, SubscriptionConfig] = {}
        self._callbacks: Dict[str, List[DataCallback]] = defaultdict(list)
        self._data_objects: Dict[str, Any] = {}  # Stores quote/kline/tick objects

        # State management
        self._running = False
        self._connected = False
        self._thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()

        # Reconnection tracking
        self._reconnect_attempts = 0
        self._last_reconnect = 0

        # Setup logging
        if config.enable_logging:
            logging.basicConfig(
                level=getattr(logging, config.log_level),
                format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            )

    def _get_api(self) -> TqApi:
        """Get or create API instance (thread-safe)"""
        if self._api_lock:
            with self._api_lock:
                if self._api is None:
                    self._api = TqApi(auth=self.auth)
                    logger.info("TqApi instance created")
                return self._api
        else:
            if self._api is None:
                self._api = TqApi(auth=self.auth)
                logger.info("TqApi instance created")
            return self._api

    def subscribe_quote(self, symbol: str, callback: DataCallback):
        """Subscribe to real-time quote updates

        Args:
            symbol: Symbol to subscribe (e.g., "SHFE.cu2009")
            callback: Callback to handle updates
        """
        sub_config = SubscriptionConfig(symbol=symbol, data_type=DataType.QUOTE)
        self._add_subscription(sub_config, callback)
        logger.info(f"Subscribed to quote: {symbol}")

    def subscribe_kline(self, symbol: str, duration_seconds: int,
                       callback: DataCallback, data_length: int = 200):
        """Subscribe to real-time kline (bar) updates

        Args:
            symbol: Symbol to subscribe
            duration_seconds: Bar duration (e.g., 60 for 1-minute bars)
            callback: Callback to handle updates
            data_length: Number of historical bars to maintain
        """
        sub_config = SubscriptionConfig(
            symbol=symbol,
            data_type=DataType.KLINE,
            duration_seconds=duration_seconds,
            data_length=data_length
        )
        self._add_subscription(sub_config, callback)
        logger.info(f"Subscribed to kline: {symbol} ({duration_seconds}s)")

    def subscribe_tick(self, symbol: str, callback: DataCallback,
                      data_length: int = 200):
        """Subscribe to real-time tick updates

        Args:
            symbol: Symbol to subscribe
            callback: Callback to handle updates
            data_length: Number of historical ticks to maintain
        """
        sub_config = SubscriptionConfig(
            symbol=symbol,
            data_type=DataType.TICK,
            data_length=data_length
        )
        self._add_subscription(sub_config, callback)
        logger.info(f"Subscribed to tick: {symbol}")

    def subscribe_multiple(self, subscriptions: List[SubscriptionConfig],
                          callback: DataCallback):
        """Subscribe to multiple data feeds with single callback

        Args:
            subscriptions: List of subscription configurations
            callback: Callback to handle all updates
        """
        for sub_config in subscriptions:
            self._add_subscription(sub_config, callback)

    def _add_subscription(self, sub_config: SubscriptionConfig,
                         callback: DataCallback):
        """Add a subscription (internal)

        Args:
            sub_config: Subscription configuration
            callback: Callback for this subscription
        """
        key = sub_config.get_key()

        if self._api_lock:
            with self._api_lock:
                self._subscriptions[key] = sub_config
                self._callbacks[key].append(callback)
        else:
            self._subscriptions[key] = sub_config
            self._callbacks[key].append(callback)

        # If already running, activate subscription immediately
        if self._running:
            self._activate_subscription(sub_config)

    def _activate_subscription(self, sub_config: SubscriptionConfig):
        """Activate a subscription by getting data objects from API

        Args:
            sub_config: Subscription to activate
        """
        api = self._get_api()
        key = sub_config.get_key()

        try:
            if sub_config.data_type == DataType.QUOTE:
                quote = api.get_quote(sub_config.symbol)
                self._data_objects[key] = quote

            elif sub_config.data_type == DataType.KLINE:
                klines = api.get_kline_serial(
                    symbol=sub_config.symbol,
                    duration_seconds=sub_config.duration_seconds,
                    data_length=sub_config.data_length
                )
                self._data_objects[key] = klines

            elif sub_config.data_type == DataType.TICK:
                ticks = api.get_tick_serial(
                    symbol=sub_config.symbol,
                    data_length=sub_config.data_length
                )
                self._data_objects[key] = ticks

            logger.debug(f"Activated subscription: {key}")

        except Exception as e:
            logger.error(f"Failed to activate subscription {key}: {e}")
            self._notify_error(key, e)

    def _activate_all_subscriptions(self):
        """Activate all subscriptions"""
        for sub_config in self._subscriptions.values():
            self._activate_subscription(sub_config)

    def _check_updates(self):
        """Check for data updates and dispatch callbacks"""
        api = self._get_api()

        for key, sub_config in self._subscriptions.items():
            if key not in self._data_objects:
                continue

            try:
                data_obj = self._data_objects[key]

                # Check if data has changed
                if api.is_changing(data_obj):
                    self._dispatch_callbacks(key, sub_config, data_obj)

            except Exception as e:
                logger.error(f"Error checking updates for {key}: {e}")
                self._notify_error(key, e)

    def _dispatch_callbacks(self, key: str, sub_config: SubscriptionConfig,
                          data_obj: Any):
        """Dispatch callbacks for updated data

        Args:
            key: Subscription key
            sub_config: Subscription configuration
            data_obj: Data object (quote, klines, ticks)
        """
        callbacks = self._callbacks.get(key, [])

        for callback in callbacks:
            try:
                kwargs = {
                    'data_type': sub_config.data_type.value
                }

                if sub_config.data_type == DataType.KLINE:
                    kwargs['duration_seconds'] = sub_config.duration_seconds

                callback.on_data(sub_config.symbol, data_obj, **kwargs)

            except Exception as e:
                logger.error(f"Callback error for {key}: {e}", exc_info=True)
                try:
                    callback.on_error(sub_config.symbol, e)
                except:
                    pass

    def _notify_error(self, key: str, error: Exception):
        """Notify callbacks of an error

        Args:
            key: Subscription key
            error: Exception that occurred
        """
        sub_config = self._subscriptions.get(key)
        if not sub_config:
            return

        callbacks = self._callbacks.get(key, [])
        for callback in callbacks:
            try:
                callback.on_error(sub_config.symbol, error)
            except:
                pass

    def _notify_connect(self):
        """Notify all callbacks of connection"""
        for callbacks in self._callbacks.values():
            for callback in callbacks:
                try:
                    callback.on_connect()
                except:
                    pass

    def _notify_disconnect(self):
        """Notify all callbacks of disconnection"""
        for callbacks in self._callbacks.values():
            for callback in callbacks:
                try:
                    callback.on_disconnect()
                except:
                    pass

    def _run_loop(self):
        """Main event loop"""
        logger.info("Connector event loop started")

        try:
            # Create API and activate subscriptions
            api = self._get_api()
            self._activate_all_subscriptions()
            self._connected = True
            self._notify_connect()

            # Main update loop
            last_update = 0
            while not self._stop_event.is_set():
                # Rate limiting
                now = time.time()
                elapsed = now - last_update
                if elapsed < self.config.update_interval:
                    time.sleep(self.config.update_interval - elapsed)
                    continue

                # Wait for updates from API
                try:
                    if api.wait_update(deadline=now + 1.0):
                        self._check_updates()
                        last_update = time.time()
                except Exception as e:
                    logger.error(f"Error in wait_update: {e}", exc_info=True)

                    # Handle disconnection
                    if not self._stop_event.is_set():
                        self._handle_disconnect()

        except Exception as e:
            logger.error(f"Fatal error in event loop: {e}", exc_info=True)
            self._handle_disconnect()

        finally:
            self._cleanup()
            logger.info("Connector event loop stopped")

    def _handle_disconnect(self):
        """Handle disconnection and attempt reconnect"""
        if not self._connected:
            return

        self._connected = False
        self._notify_disconnect()
        logger.warning("Connection lost")

        # Attempt reconnection if enabled
        if self.config.auto_reconnect and not self._stop_event.is_set():
            self._attempt_reconnect()

    def _attempt_reconnect(self):
        """Attempt to reconnect"""
        max_attempts = self.config.max_reconnect_attempts
        interval = self.config.reconnect_interval

        while not self._stop_event.is_set():
            self._reconnect_attempts += 1

            if max_attempts and self._reconnect_attempts > max_attempts:
                logger.error(f"Max reconnection attempts ({max_attempts}) reached")
                self._stop_event.set()
                break

            logger.info(f"Reconnection attempt {self._reconnect_attempts}...")

            try:
                # Close old API
                if self._api:
                    try:
                        self._api.close()
                    except:
                        pass
                    self._api = None

                # Wait before reconnecting
                time.sleep(interval)

                # Create new API
                self._get_api()
                self._activate_all_subscriptions()

                self._connected = True
                self._reconnect_attempts = 0
                self._notify_connect()
                logger.info("Reconnection successful")
                break

            except Exception as e:
                logger.error(f"Reconnection failed: {e}")

    def _cleanup(self):
        """Cleanup resources"""
        if self._api:
            try:
                self._api.close()
            except Exception as e:
                logger.error(f"Error closing API: {e}")
            self._api = None

    def start(self, blocking: bool = False):
        """Start the connector

        Args:
            blocking: If True, run in current thread (blocks). If False, run in background.
        """
        if self._running:
            logger.warning("Connector already running")
            return

        if not self._subscriptions:
            raise ValueError("No subscriptions configured. Call subscribe_*() first.")

        self._running = True
        self._stop_event.clear()

        if blocking:
            self._run_loop()
        else:
            self._thread = threading.Thread(target=self._run_loop, daemon=True)
            self._thread.start()
            logger.info("Connector started in background thread")

    def stop(self, timeout: Optional[float] = 5.0):
        """Stop the connector

        Args:
            timeout: Maximum time to wait for thread to stop (seconds)
        """
        if not self._running:
            logger.warning("Connector not running")
            return

        logger.info("Stopping connector...")
        self._stop_event.set()
        self._running = False

        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=timeout)

        self._cleanup()
        logger.info("Connector stopped")

    def is_running(self) -> bool:
        """Check if connector is running

        Returns:
            True if running
        """
        return self._running

    def is_connected(self) -> bool:
        """Check if connected to data feed

        Returns:
            True if connected
        """
        return self._connected

    def get_subscriptions(self) -> List[str]:
        """Get list of active subscriptions

        Returns:
            List of subscription keys
        """
        return list(self._subscriptions.keys())

    def get_quote(self, symbol: str) -> Optional[Any]:
        """Get current quote object for a symbol

        Args:
            symbol: Symbol code

        Returns:
            Quote object, or None if not subscribed
        """
        key = f"{symbol}_quote"
        return self._data_objects.get(key)

    def get_kline(self, symbol: str, duration_seconds: int) -> Optional[Any]:
        """Get current kline DataFrame for a symbol

        Args:
            symbol: Symbol code
            duration_seconds: Bar duration

        Returns:
            Kline DataFrame, or None if not subscribed
        """
        key = f"{symbol}_kline_{duration_seconds}"
        return self._data_objects.get(key)

    def get_tick(self, symbol: str) -> Optional[Any]:
        """Get current tick DataFrame for a symbol

        Args:
            symbol: Symbol code

        Returns:
            Tick DataFrame, or None if not subscribed
        """
        key = f"{symbol}_tick"
        return self._data_objects.get(key)

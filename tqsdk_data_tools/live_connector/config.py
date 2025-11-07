"""
Configuration for live data connector
"""
from dataclasses import dataclass, field
from typing import List, Optional, Dict, Any
from enum import Enum


class DataType(Enum):
    """Types of data to subscribe"""
    QUOTE = "quote"
    KLINE = "kline"
    TICK = "tick"


@dataclass
class SubscriptionConfig:
    """Configuration for a single data subscription

    Attributes:
        symbol: Symbol to subscribe (e.g., "SHFE.cu2009")
        data_type: Type of data (QUOTE, KLINE, or TICK)
        duration_seconds: For KLINE, the bar duration (e.g., 60 for 1-minute)
        data_length: For KLINE/TICK, number of historical bars/ticks to maintain
    """
    symbol: str
    data_type: DataType = DataType.QUOTE
    duration_seconds: Optional[int] = None  # For KLINE
    data_length: int = 200  # For KLINE and TICK

    def __post_init__(self):
        """Validate configuration"""
        if self.data_type == DataType.KLINE and self.duration_seconds is None:
            raise ValueError("duration_seconds is required for KLINE subscriptions")

        if isinstance(self.data_type, str):
            self.data_type = DataType(self.data_type.lower())

    def get_key(self) -> str:
        """Get unique key for this subscription"""
        if self.data_type == DataType.KLINE:
            return f"{self.symbol}_{self.data_type.value}_{self.duration_seconds}"
        return f"{self.symbol}_{self.data_type.value}"


@dataclass
class ConnectorConfig:
    """Configuration for live data connector

    Attributes:
        auto_reconnect: Enable automatic reconnection on disconnect
        reconnect_interval: Seconds between reconnection attempts
        max_reconnect_attempts: Maximum reconnection attempts (None = infinite)
        update_interval: Minimum seconds between update checks (for rate limiting)
        enable_logging: Enable detailed logging
        log_level: Logging level (DEBUG, INFO, WARNING, ERROR)
        thread_safe: Enable thread-safe operations
        buffer_size: Size of data buffer for callbacks
    """
    auto_reconnect: bool = True
    reconnect_interval: int = 5
    max_reconnect_attempts: Optional[int] = None
    update_interval: float = 0.1  # 100ms minimum between updates
    enable_logging: bool = True
    log_level: str = "INFO"
    thread_safe: bool = True
    buffer_size: int = 1000

    def __post_init__(self):
        """Validate configuration"""
        if self.update_interval < 0:
            raise ValueError("update_interval must be non-negative")
        if self.buffer_size < 1:
            raise ValueError("buffer_size must be at least 1")

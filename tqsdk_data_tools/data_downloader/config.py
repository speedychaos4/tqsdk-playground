"""
Configuration for data downloader
"""
from dataclasses import dataclass, field
from datetime import datetime, date
from typing import List, Optional, Union
from pathlib import Path


@dataclass
class DownloadConfig:
    """Configuration for data downloading

    Attributes:
        data_dir: Root directory for storing downloaded data
        underlying_symbols: List of underlying symbols to download (e.g., ["SHFE.cu2009", "CFFEX.IO2009"])
        option_classes: Options classes to download ("CALL", "PUT", or both)
        frequencies: Bar frequencies in seconds (60=1min, 300=5min, 3600=1hour, 86400=daily)
        start_date: Start date for historical data download
        end_date: End date for historical data download (None = today)
        download_underlying: Whether to download underlying symbol data
        download_options: Whether to download options data
        download_ticks: Whether to download tick data (in addition to bars)
        adj_type: Adjustment type for stocks (None, "F"=forward, "B"=backward)
        max_concurrent: Maximum concurrent downloads
        progress_callback: Optional callback function for progress updates
    """
    data_dir: Union[str, Path] = "./tqsdk_data"
    underlying_symbols: List[str] = field(default_factory=list)
    option_classes: List[str] = field(default_factory=lambda: ["CALL", "PUT"])
    frequencies: List[int] = field(default_factory=lambda: [60, 300, 3600, 86400])  # 1min, 5min, 1hour, daily
    start_date: Union[date, datetime] = None
    end_date: Optional[Union[date, datetime]] = None
    download_underlying: bool = True
    download_options: bool = True
    download_ticks: bool = False
    adj_type: Optional[str] = None
    max_concurrent: int = 5
    progress_callback: Optional[callable] = None

    def __post_init__(self):
        """Validate and normalize configuration"""
        self.data_dir = Path(self.data_dir)

        if not self.underlying_symbols:
            raise ValueError("underlying_symbols cannot be empty")

        if self.start_date is None:
            # Default to 1 year ago
            from datetime import timedelta
            self.start_date = date.today() - timedelta(days=365)

        if self.end_date is None:
            self.end_date = date.today()

        # Convert to date objects if datetime provided
        if isinstance(self.start_date, datetime):
            self.start_date = self.start_date.date()
        if isinstance(self.end_date, datetime):
            self.end_date = self.end_date.date()

        # Validate option_classes
        valid_classes = ["CALL", "PUT"]
        for opt_class in self.option_classes:
            if opt_class not in valid_classes:
                raise ValueError(f"Invalid option_class: {opt_class}. Must be one of {valid_classes}")

    def get_frequency_name(self, freq_seconds: int) -> str:
        """Convert frequency seconds to readable name"""
        freq_map = {
            60: "1min",
            300: "5min",
            900: "15min",
            1800: "30min",
            3600: "1hour",
            86400: "1day",
        }
        return freq_map.get(freq_seconds, f"{freq_seconds}s")

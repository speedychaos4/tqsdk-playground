"""
TQSdk Data Tools - Advanced data downloading and real-time monitoring tools for TQSdk

This package provides:
- DataDownloader: Batch and incremental downloading of options and underlying data
- LiveConnector: Real-time data feed connector for monitoring purposes
"""

__version__ = "1.0.0"

from .data_downloader import OptionsDataDownloader, DownloadConfig
from .live_connector import LiveDataConnector, ConnectorConfig

__all__ = [
    "OptionsDataDownloader",
    "DownloadConfig",
    "LiveDataConnector",
    "ConnectorConfig",
]

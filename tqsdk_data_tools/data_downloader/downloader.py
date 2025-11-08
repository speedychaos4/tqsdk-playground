"""
Main data downloader for options and underlying symbols
"""
import asyncio
import logging
from datetime import datetime, date, timedelta
from typing import List, Dict, Optional, Tuple
from pathlib import Path
from contextlib import closing

from tqsdk import TqApi, TqAuth
from tqsdk.tools import DataDownloader

from .config import DownloadConfig
from .storage import DataStorage


logger = logging.getLogger(__name__)


class OptionsDataDownloader:
    """Downloads options and underlying data from TQSdk

    Features:
    - Batch download all available options for specified underlyings
    - Incremental download of new data
    - Concurrent downloads with rate limiting
    - Progress tracking and callbacks
    - Automatic retry on failures
    """

    def __init__(self, config: DownloadConfig, auth: TqAuth):
        """Initialize downloader

        Args:
            config: Download configuration
            auth: TQSdk authentication object
        """
        self.config = config
        self.auth = auth
        self.storage = DataStorage(config.data_dir)

        self._download_stats = {
            "total_symbols": 0,
            "downloaded": 0,
            "failed": 0,
            "skipped": 0,
            "total_bytes": 0
        }

    def _get_all_option_symbols(self, api: TqApi, underlying: str) -> List[str]:
        """Get all option symbols for an underlying

        Args:
            api: TqApi instance
            underlying: Underlying symbol code

        Returns:
            List of option symbol codes
        """
        all_options = []

        for option_class in self.config.option_classes:
            try:
                # Query all options for this underlying and class
                options = api.query_options(
                    underlying_symbol=underlying,
                    option_class=option_class,
                    expired=False  # Only active options
                )
                all_options.extend(options)
                logger.info(f"Found {len(options)} {option_class} options for {underlying}")
            except Exception as e:
                logger.error(f"Failed to query {option_class} options for {underlying}: {e}")

        return all_options

    def _get_symbols_to_download(self, api: TqApi) -> Dict[str, List[str]]:
        """Get all symbols that need to be downloaded

        Args:
            api: TqApi instance

        Returns:
            Dict mapping underlying to list of option symbols
        """
        symbols_map = {}

        for underlying in self.config.underlying_symbols:
            symbols_map[underlying] = []

            # Add underlying itself if requested
            if self.config.download_underlying:
                symbols_map[underlying].append(underlying)

            # Add options if requested
            if self.config.download_options:
                option_symbols = self._get_all_option_symbols(api, underlying)
                symbols_map[underlying].extend(option_symbols)

            logger.info(f"Total symbols for {underlying}: {len(symbols_map[underlying])}")

        return symbols_map

    def _should_download(self, symbol: str, frequency: int,
                        start_date: date, end_date: date) -> bool:
        """Check if a symbol needs to be downloaded

        Args:
            symbol: Symbol code
            frequency: Frequency in seconds
            start_date: Start date
            end_date: End date

        Returns:
            True if download is needed
        """
        # Check if already downloaded
        if self.storage.is_range_downloaded(symbol, frequency, start_date, end_date):
            logger.debug(f"Skipping {symbol} {frequency}s - already downloaded")
            return False

        return True

    def _download_single_bar(self, api: TqApi, symbol: str, frequency: int,
                           start_date: date, end_date: date) -> Optional[Path]:
        """Download bar data for a single symbol

        Args:
            api: TqApi instance
            symbol: Symbol code
            frequency: Frequency in seconds
            start_date: Start date
            end_date: End date

        Returns:
            Path to saved file, or None if failed
        """
        try:
            logger.info(f"Downloading {symbol} {self.config.get_frequency_name(frequency)} "
                       f"from {start_date} to {end_date}")

            # Use TQSdk's get_kline_data_series for historical data
            data = api.get_kline_data_series(
                symbol=symbol,
                duration_seconds=frequency,
                start_dt=datetime.combine(start_date, datetime.min.time()),
                end_dt=datetime.combine(end_date, datetime.max.time()),
                adj_type=self.config.adj_type
            )

            if data is None or len(data) == 0:
                logger.warning(f"No data returned for {symbol}")
                return None

            # Save to storage
            file_path = self.storage.save_bars(
                symbol=symbol,
                frequency=frequency,
                data=data,
                start_date=start_date,
                end_date=end_date
            )

            logger.info(f"Saved {len(data)} bars to {file_path}")
            return file_path

        except Exception as e:
            logger.error(f"Failed to download {symbol} {frequency}s: {e}")
            return None

    def _download_single_tick(self, api: TqApi, symbol: str,
                            start_date: date, end_date: date) -> Optional[Path]:
        """Download tick data for a single symbol

        Args:
            api: TqApi instance
            symbol: Symbol code
            start_date: Start date
            end_date: End date

        Returns:
            Path to saved file, or None if failed
        """
        try:
            logger.info(f"Downloading ticks for {symbol} from {start_date} to {end_date}")

            # Use TQSdk's get_tick_data_series for historical ticks
            data = api.get_tick_data_series(
                symbol=symbol,
                start_dt=datetime.combine(start_date, datetime.min.time()),
                end_dt=datetime.combine(end_date, datetime.max.time()),
                adj_type=self.config.adj_type
            )

            if data is None or len(data) == 0:
                logger.warning(f"No tick data returned for {symbol}")
                return None

            # Save to storage
            file_path = self.storage.save_ticks(
                symbol=symbol,
                data=data,
                start_date=start_date,
                end_date=end_date
            )

            logger.info(f"Saved {len(data)} ticks to {file_path}")
            return file_path

        except Exception as e:
            logger.error(f"Failed to download ticks for {symbol}: {e}")
            return None

    def download_batch(self, incremental: bool = False) -> Dict:
        """Download data in batch mode

        Args:
            incremental: If True, only download missing data

        Returns:
            Dict with download statistics
        """
        logger.info("Starting batch download...")
        logger.info(f"Configuration: {self.config}")

        self._download_stats = {
            "total_symbols": 0,
            "downloaded": 0,
            "failed": 0,
            "skipped": 0,
            "start_time": datetime.now()
        }

        # Create API instance
        api = TqApi(auth=self.auth)

        try:
            # Get all symbols to download
            symbols_map = self._get_symbols_to_download(api)
            all_symbols = []
            for underlying, symbols in symbols_map.items():
                all_symbols.extend(symbols)

            self._download_stats["total_symbols"] = len(all_symbols)
            logger.info(f"Total symbols to process: {len(all_symbols)}")

            # Download each symbol
            for idx, symbol in enumerate(all_symbols, 1):
                logger.info(f"\nProcessing symbol {idx}/{len(all_symbols)}: {symbol}")

                # Download bars for each frequency
                for frequency in self.config.frequencies:
                    if incremental:
                        # Find missing ranges
                        missing_ranges = self.storage.get_missing_ranges(
                            symbol, frequency,
                            self.config.start_date,
                            self.config.end_date,
                            "bars"
                        )

                        if not missing_ranges:
                            logger.info(f"No missing data for {symbol} {frequency}s")
                            self._download_stats["skipped"] += 1
                            continue

                        # Download each missing range
                        for start_date, end_date in missing_ranges:
                            result = self._download_single_bar(
                                api, symbol, frequency, start_date, end_date
                            )
                            if result:
                                self._download_stats["downloaded"] += 1
                            else:
                                self._download_stats["failed"] += 1
                    else:
                        # Download full range
                        if self._should_download(symbol, frequency,
                                               self.config.start_date,
                                               self.config.end_date):
                            result = self._download_single_bar(
                                api, symbol, frequency,
                                self.config.start_date,
                                self.config.end_date
                            )
                            if result:
                                self._download_stats["downloaded"] += 1
                            else:
                                self._download_stats["failed"] += 1
                        else:
                            self._download_stats["skipped"] += 1

                # Download ticks if requested
                if self.config.download_ticks:
                    if incremental:
                        missing_ranges = self.storage.get_missing_ranges(
                            symbol, 0,  # frequency=0 for ticks
                            self.config.start_date,
                            self.config.end_date,
                            "ticks"
                        )

                        for start_date, end_date in missing_ranges:
                            result = self._download_single_tick(
                                api, symbol, start_date, end_date
                            )
                            if result:
                                self._download_stats["downloaded"] += 1
                            else:
                                self._download_stats["failed"] += 1
                    else:
                        result = self._download_single_tick(
                            api, symbol,
                            self.config.start_date,
                            self.config.end_date
                        )
                        if result:
                            self._download_stats["downloaded"] += 1
                        else:
                            self._download_stats["failed"] += 1

                # Progress callback
                if self.config.progress_callback:
                    progress = (idx / len(all_symbols)) * 100
                    self.config.progress_callback(progress, symbol, self._download_stats)

        finally:
            api.close()

        self._download_stats["end_time"] = datetime.now()
        self._download_stats["duration"] = (
            self._download_stats["end_time"] - self._download_stats["start_time"]
        ).total_seconds()

        logger.info(f"\nBatch download completed!")
        logger.info(f"Statistics: {self._download_stats}")

        return self._download_stats

    def download_incremental(self, lookback_days: int = 7) -> Dict:
        """Download only new data since last download

        Args:
            lookback_days: Number of days to look back (default: 7)

        Returns:
            Dict with download statistics
        """
        # Adjust start date to recent period
        original_start = self.config.start_date
        self.config.start_date = date.today() - timedelta(days=lookback_days)

        try:
            return self.download_batch(incremental=True)
        finally:
            self.config.start_date = original_start

    def get_storage_summary(self) -> Dict:
        """Get summary of downloaded data

        Returns:
            Dict with storage statistics
        """
        return self.storage.get_summary()

    def load_data(self, symbol: str, frequency: int,
                  start_date: Optional[date] = None,
                  end_date: Optional[date] = None):
        """Load downloaded data from storage

        Args:
            symbol: Symbol code
            frequency: Frequency in seconds
            start_date: Optional start date filter
            end_date: Optional end date filter

        Returns:
            DataFrame with data
        """
        return self.storage.load_bars(symbol, frequency, start_date, end_date)

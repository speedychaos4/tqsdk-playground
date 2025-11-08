"""
Data storage management for downloaded data
"""
import json
import pickle
from pathlib import Path
from datetime import datetime, date
from typing import Dict, List, Optional, Union
import pandas as pd


class DataStorage:
    """Manages storage and retrieval of downloaded market data"""

    def __init__(self, base_dir: Union[str, Path]):
        """Initialize data storage

        Args:
            base_dir: Base directory for storing data
        """
        self.base_dir = Path(base_dir)
        self.base_dir.mkdir(parents=True, exist_ok=True)

        # Create subdirectories
        self.bars_dir = self.base_dir / "bars"
        self.ticks_dir = self.base_dir / "ticks"
        self.metadata_dir = self.base_dir / "metadata"

        for dir_path in [self.bars_dir, self.ticks_dir, self.metadata_dir]:
            dir_path.mkdir(parents=True, exist_ok=True)

        # Load or initialize download tracker
        self.tracker_file = self.metadata_dir / "download_tracker.json"
        self.tracker = self._load_tracker()

    def _load_tracker(self) -> Dict:
        """Load download tracker from disk"""
        if self.tracker_file.exists():
            with open(self.tracker_file, 'r') as f:
                return json.load(f)
        return {}

    def _save_tracker(self):
        """Save download tracker to disk"""
        with open(self.tracker_file, 'w') as f:
            json.dump(self.tracker, f, indent=2, default=str)

    def get_symbol_dir(self, symbol: str, data_type: str = "bars") -> Path:
        """Get directory for a specific symbol

        Args:
            symbol: Symbol code (e.g., "SHFE.cu2009")
            data_type: Type of data ("bars" or "ticks")

        Returns:
            Path to symbol directory
        """
        base = self.bars_dir if data_type == "bars" else self.ticks_dir
        symbol_dir = base / symbol.replace(".", "_")
        symbol_dir.mkdir(parents=True, exist_ok=True)
        return symbol_dir

    def get_data_file_path(self, symbol: str, frequency: Union[int, str],
                          start_date: date, end_date: date,
                          data_type: str = "bars") -> Path:
        """Generate file path for data

        Args:
            symbol: Symbol code
            frequency: Frequency (seconds for bars, "tick" for ticks)
            start_date: Start date
            end_date: End date
            data_type: Type of data

        Returns:
            Path to data file
        """
        symbol_dir = self.get_symbol_dir(symbol, data_type)

        if data_type == "bars":
            freq_name = self._get_freq_name(frequency)
            filename = f"{symbol.replace('.', '_')}_{freq_name}_{start_date}_{end_date}.parquet"
        else:
            filename = f"{symbol.replace('.', '_')}_tick_{start_date}_{end_date}.parquet"

        return symbol_dir / filename

    def _get_freq_name(self, freq_seconds: int) -> str:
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

    def save_bars(self, symbol: str, frequency: int, data: pd.DataFrame,
                  start_date: date, end_date: date) -> Path:
        """Save bar data to disk

        Args:
            symbol: Symbol code
            frequency: Frequency in seconds
            data: DataFrame containing bar data
            start_date: Start date of data
            end_date: End date of data

        Returns:
            Path to saved file
        """
        if data is None or len(data) == 0:
            return None

        file_path = self.get_data_file_path(symbol, frequency, start_date, end_date, "bars")

        # Save as parquet for efficient storage
        data.to_parquet(file_path, compression='snappy', index=False)

        # Update tracker
        tracker_key = f"{symbol}_{frequency}_bars"
        if tracker_key not in self.tracker:
            self.tracker[tracker_key] = []

        self.tracker[tracker_key].append({
            "start_date": str(start_date),
            "end_date": str(end_date),
            "file_path": str(file_path),
            "downloaded_at": datetime.now().isoformat(),
            "rows": len(data)
        })
        self._save_tracker()

        return file_path

    def save_ticks(self, symbol: str, data: pd.DataFrame,
                   start_date: date, end_date: date) -> Path:
        """Save tick data to disk

        Args:
            symbol: Symbol code
            data: DataFrame containing tick data
            start_date: Start date of data
            end_date: End date of data

        Returns:
            Path to saved file
        """
        if data is None or len(data) == 0:
            return None

        file_path = self.get_data_file_path(symbol, "tick", start_date, end_date, "ticks")

        # Save as parquet for efficient storage
        data.to_parquet(file_path, compression='snappy', index=False)

        # Update tracker
        tracker_key = f"{symbol}_ticks"
        if tracker_key not in self.tracker:
            self.tracker[tracker_key] = []

        self.tracker[tracker_key].append({
            "start_date": str(start_date),
            "end_date": str(end_date),
            "file_path": str(file_path),
            "downloaded_at": datetime.now().isoformat(),
            "rows": len(data)
        })
        self._save_tracker()

        return file_path

    def load_bars(self, symbol: str, frequency: int,
                  start_date: Optional[date] = None,
                  end_date: Optional[date] = None) -> Optional[pd.DataFrame]:
        """Load bar data from disk

        Args:
            symbol: Symbol code
            frequency: Frequency in seconds
            start_date: Optional start date filter
            end_date: Optional end date filter

        Returns:
            DataFrame with bar data, or None if not found
        """
        tracker_key = f"{symbol}_{frequency}_bars"
        if tracker_key not in self.tracker:
            return None

        # Find matching files
        matching_files = []
        for record in self.tracker[tracker_key]:
            file_start = datetime.fromisoformat(record["start_date"]).date()
            file_end = datetime.fromisoformat(record["end_date"]).date()

            # Check if file overlaps with requested range
            if start_date and file_end < start_date:
                continue
            if end_date and file_start > end_date:
                continue

            file_path = Path(record["file_path"])
            if file_path.exists():
                matching_files.append(file_path)

        if not matching_files:
            return None

        # Load and concatenate all matching files
        dfs = []
        for file_path in matching_files:
            df = pd.read_parquet(file_path)
            dfs.append(df)

        result = pd.concat(dfs, ignore_index=True)

        # Filter by date if specified
        if 'datetime' in result.columns:
            result['datetime'] = pd.to_datetime(result['datetime'])
            if start_date:
                result = result[result['datetime'].dt.date >= start_date]
            if end_date:
                result = result[result['datetime'].dt.date <= end_date]

        return result.sort_values('datetime').reset_index(drop=True)

    def get_downloaded_ranges(self, symbol: str, frequency: int,
                             data_type: str = "bars") -> List[Dict]:
        """Get list of downloaded date ranges for a symbol

        Args:
            symbol: Symbol code
            frequency: Frequency in seconds (or "tick" for ticks)
            data_type: Type of data

        Returns:
            List of dicts with start_date and end_date
        """
        if data_type == "bars":
            tracker_key = f"{symbol}_{frequency}_bars"
        else:
            tracker_key = f"{symbol}_ticks"

        if tracker_key not in self.tracker:
            return []

        ranges = []
        for record in self.tracker[tracker_key]:
            ranges.append({
                "start_date": datetime.fromisoformat(record["start_date"]).date(),
                "end_date": datetime.fromisoformat(record["end_date"]).date(),
                "rows": record.get("rows", 0)
            })

        return ranges

    def is_range_downloaded(self, symbol: str, frequency: int,
                          start_date: date, end_date: date,
                          data_type: str = "bars") -> bool:
        """Check if a date range has been downloaded

        Args:
            symbol: Symbol code
            frequency: Frequency in seconds
            start_date: Start date to check
            end_date: End date to check
            data_type: Type of data

        Returns:
            True if range is fully downloaded
        """
        downloaded_ranges = self.get_downloaded_ranges(symbol, frequency, data_type)

        for range_info in downloaded_ranges:
            if (range_info["start_date"] <= start_date and
                range_info["end_date"] >= end_date):
                return True

        return False

    def get_missing_ranges(self, symbol: str, frequency: int,
                          start_date: date, end_date: date,
                          data_type: str = "bars") -> List[tuple]:
        """Get missing date ranges that need to be downloaded

        Args:
            symbol: Symbol code
            frequency: Frequency in seconds
            start_date: Desired start date
            end_date: Desired end date
            data_type: Type of data

        Returns:
            List of (start_date, end_date) tuples for missing ranges
        """
        downloaded_ranges = self.get_downloaded_ranges(symbol, frequency, data_type)

        if not downloaded_ranges:
            return [(start_date, end_date)]

        # Sort ranges by start date
        downloaded_ranges.sort(key=lambda x: x["start_date"])

        missing = []
        current_date = start_date

        for range_info in downloaded_ranges:
            range_start = range_info["start_date"]
            range_end = range_info["end_date"]

            # If there's a gap before this range
            if current_date < range_start:
                missing.append((current_date, min(range_start, end_date)))

            # Move current date to end of this range
            if range_end >= current_date:
                current_date = range_end

            if current_date >= end_date:
                break

        # Check if there's a gap at the end
        if current_date < end_date:
            missing.append((current_date, end_date))

        return missing

    def get_summary(self) -> Dict:
        """Get summary of downloaded data

        Returns:
            Dictionary with download statistics
        """
        summary = {
            "total_symbols": 0,
            "total_files": 0,
            "total_rows": 0,
            "symbols": {}
        }

        unique_symbols = set()
        for key in self.tracker.keys():
            symbol = key.rsplit('_', 2)[0] if '_bars' in key or '_ticks' in key else key.rsplit('_', 1)[0]
            unique_symbols.add(symbol)

            summary["total_files"] += len(self.tracker[key])
            for record in self.tracker[key]:
                summary["total_rows"] += record.get("rows", 0)

                if symbol not in summary["symbols"]:
                    summary["symbols"][symbol] = {"bars": 0, "ticks": 0, "rows": 0}

                if "_bars" in key:
                    summary["symbols"][symbol]["bars"] += 1
                else:
                    summary["symbols"][symbol]["ticks"] += 1
                summary["symbols"][symbol]["rows"] += record.get("rows", 0)

        summary["total_symbols"] = len(unique_symbols)

        return summary

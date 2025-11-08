"""
Example: Download options and underlying data in batch mode

This example demonstrates how to:
1. Configure the data downloader
2. Download historical data for options and their underlyings
3. Track download progress
4. View storage summary
"""
import sys
from datetime import date, timedelta
from pathlib import Path

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from tqsdk import TqAuth
from tqsdk_data_tools import OptionsDataDownloader, DownloadConfig


def progress_callback(progress, symbol, stats):
    """Callback function for download progress"""
    print(f"\rProgress: {progress:.1f}% | Current: {symbol} | "
          f"Downloaded: {stats['downloaded']} | Failed: {stats['failed']} | "
          f"Skipped: {stats['skipped']}", end='', flush=True)


def main():
    # Configuration
    username = "your_username"  # Replace with your TQSdk username
    password = "your_password"  # Replace with your TQSdk password

    # Create authentication
    auth = TqAuth(username, password)

    # Configure download
    config = DownloadConfig(
        data_dir="./tqsdk_data",  # Where to save data
        underlying_symbols=[
            "SHFE.cu2009",    # Copper futures
            "CFFEX.IO2009",   # China 50 ETF options
        ],
        option_classes=["CALL", "PUT"],  # Download both calls and puts
        frequencies=[
            60,      # 1-minute bars
            300,     # 5-minute bars
            3600,    # 1-hour bars
            86400,   # Daily bars
        ],
        start_date=date.today() - timedelta(days=90),  # Last 90 days
        end_date=date.today(),
        download_underlying=True,   # Download underlying symbols too
        download_options=True,      # Download options
        download_ticks=False,       # Skip tick data (large files)
        progress_callback=progress_callback
    )

    # Create downloader
    downloader = OptionsDataDownloader(config, auth)

    print("=" * 80)
    print("TQSdk Options Data Downloader")
    print("=" * 80)
    print(f"Data directory: {config.data_dir}")
    print(f"Underlying symbols: {config.underlying_symbols}")
    print(f"Date range: {config.start_date} to {config.end_date}")
    print(f"Frequencies: {[config.get_frequency_name(f) for f in config.frequencies]}")
    print("=" * 80)
    print("\nStarting batch download...\n")

    # Perform batch download
    stats = downloader.download_batch(incremental=False)

    print("\n\n" + "=" * 80)
    print("Download Complete!")
    print("=" * 80)
    print(f"Total symbols processed: {stats['total_symbols']}")
    print(f"Successfully downloaded: {stats['downloaded']}")
    print(f"Failed: {stats['failed']}")
    print(f"Skipped (already exists): {stats['skipped']}")
    print(f"Duration: {stats['duration']:.2f} seconds")

    # Get storage summary
    print("\n" + "=" * 80)
    print("Storage Summary")
    print("=" * 80)
    summary = downloader.get_storage_summary()
    print(f"Total symbols: {summary['total_symbols']}")
    print(f"Total files: {summary['total_files']}")
    print(f"Total rows: {summary['total_rows']:,}")

    print("\nSymbol breakdown:")
    for symbol, info in sorted(summary['symbols'].items()):
        print(f"  {symbol}: {info['bars']} bar files, "
              f"{info['ticks']} tick files, {info['rows']:,} rows")

    # Example: Load and display some data
    print("\n" + "=" * 80)
    print("Example: Loading downloaded data")
    print("=" * 80)

    for symbol in config.underlying_symbols[:1]:  # Just first symbol
        for freq in config.frequencies[:1]:  # Just first frequency
            data = downloader.load_data(symbol, freq)
            if data is not None and len(data) > 0:
                print(f"\n{symbol} - {config.get_frequency_name(freq)} bars:")
                print(data.tail())
                break


if __name__ == "__main__":
    main()

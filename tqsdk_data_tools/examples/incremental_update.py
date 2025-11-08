"""
Example: Incremental data update with scheduling

This example demonstrates how to:
1. Perform incremental updates (only download new data)
2. Schedule automatic updates at regular intervals
3. Handle download callbacks
"""
import sys
from datetime import date, datetime, time as dt_time, timedelta
from pathlib import Path
import signal

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from tqsdk import TqAuth
from tqsdk_data_tools import OptionsDataDownloader, DownloadConfig
from tqsdk_data_tools.data_downloader import DownloadScheduler


# Global scheduler reference for signal handler
scheduler = None


def on_download_success(stats):
    """Callback when download succeeds"""
    print("\n" + "=" * 80)
    print(f"[{datetime.now()}] Download completed successfully!")
    print("=" * 80)
    print(f"Downloaded: {stats['downloaded']}")
    print(f"Failed: {stats['failed']}")
    print(f"Skipped: {stats['skipped']}")
    print(f"Duration: {stats['duration']:.2f} seconds")
    print("=" * 80 + "\n")


def on_download_error(error):
    """Callback when download fails"""
    print("\n" + "=" * 80)
    print(f"[{datetime.now()}] Download failed!")
    print("=" * 80)
    print(f"Error: {error}")
    print("=" * 80 + "\n")


def signal_handler(sig, frame):
    """Handle Ctrl+C gracefully"""
    global scheduler
    print("\n\nShutting down scheduler...")
    if scheduler:
        scheduler.stop()
    sys.exit(0)


def main():
    global scheduler

    # Configuration
    username = "your_username"  # Replace with your TQSdk username
    password = "your_password"  # Replace with your TQSdk password

    # Create authentication
    auth = TqAuth(username, password)

    # Configure download - focus on recent data
    config = DownloadConfig(
        data_dir="./tqsdk_data",
        underlying_symbols=[
            "SHFE.cu2009",
            "CFFEX.IO2009",
        ],
        option_classes=["CALL", "PUT"],
        frequencies=[60, 300, 3600, 86400],  # Multiple frequencies
        start_date=date.today() - timedelta(days=7),  # Last 7 days
        end_date=date.today(),
        download_underlying=True,
        download_options=True,
        download_ticks=False
    )

    # Create downloader
    downloader = OptionsDataDownloader(config, auth)

    print("=" * 80)
    print("TQSdk Incremental Data Updater")
    print("=" * 80)
    print(f"Data directory: {config.data_dir}")
    print(f"Underlying symbols: {config.underlying_symbols}")
    print("=" * 80)

    # Option 1: Manual incremental update
    print("\n[Option 1] Running manual incremental update...")
    print("This will download only missing data from the last 7 days.\n")

    stats = downloader.download_incremental(lookback_days=7)

    print("\nIncremental update complete!")
    print(f"Downloaded: {stats['downloaded']}")
    print(f"Failed: {stats['failed']}")
    print(f"Skipped: {stats['skipped']}")

    # Option 2: Scheduled automatic updates
    print("\n" + "=" * 80)
    print("[Option 2] Setting up scheduled updates")
    print("=" * 80)

    scheduler = DownloadScheduler(downloader)

    # Schedule options:

    # A. Daily at specific time (e.g., 6 PM every day)
    # scheduler.schedule_daily(
    #     run_time=dt_time(18, 0, 0),
    #     on_success=on_download_success,
    #     on_error=on_download_error
    # )

    # B. Every N hours
    scheduler.schedule_interval(
        hours=4,  # Every 4 hours
        on_success=on_download_success,
        on_error=on_download_error
    )

    print(f"Scheduled: Update every 4 hours")
    print(f"Next run: {scheduler.get_next_run_time()}")
    print("\nScheduler running... Press Ctrl+C to stop.")

    # Register signal handler for graceful shutdown
    signal.signal(signal.SIGINT, signal_handler)

    # Start scheduler (blocking mode)
    scheduler.start(blocking=True)


def manual_trigger_example():
    """Example of manually triggering updates"""
    username = "your_username"
    password = "your_password"

    auth = TqAuth(username, password)

    config = DownloadConfig(
        data_dir="./tqsdk_data",
        underlying_symbols=["SHFE.cu2009"],
        frequencies=[60, 3600],
        start_date=date.today() - timedelta(days=7),
        end_date=date.today(),
    )

    downloader = OptionsDataDownloader(config, auth)
    scheduler = DownloadScheduler(downloader)

    # Schedule but don't start yet
    scheduler.schedule_interval(hours=6)

    # Manual trigger anytime
    print("Manually triggering download...")
    scheduler.run_once()

    # Later, start automatic scheduling
    print("Starting automatic scheduler...")
    scheduler.start(blocking=False)  # Non-blocking

    # Do other work...
    import time
    time.sleep(60)

    scheduler.stop()


if __name__ == "__main__":
    main()
    # Or run: manual_trigger_example()

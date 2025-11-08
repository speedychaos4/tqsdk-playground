"""
Scheduler for automated data downloads
"""
import logging
import time
from datetime import datetime, time as dt_time, timedelta
from typing import Optional, Callable
import threading

from .downloader import OptionsDataDownloader


logger = logging.getLogger(__name__)


class DownloadScheduler:
    """Scheduler for automated data downloads

    Supports:
    - Daily scheduled downloads at specific time
    - Interval-based downloads (every N hours)
    - Manual trigger
    - Background thread execution
    """

    def __init__(self, downloader: OptionsDataDownloader):
        """Initialize scheduler

        Args:
            downloader: OptionsDataDownloader instance
        """
        self.downloader = downloader
        self._thread = None
        self._stop_event = threading.Event()
        self._running = False

        # Schedule configuration
        self.schedule_time: Optional[dt_time] = None  # Daily run time
        self.interval_hours: Optional[int] = None     # Interval in hours
        self.on_success: Optional[Callable] = None    # Callback on success
        self.on_error: Optional[Callable] = None      # Callback on error

    def schedule_daily(self, run_time: dt_time,
                      on_success: Optional[Callable] = None,
                      on_error: Optional[Callable] = None):
        """Schedule daily download at specific time

        Args:
            run_time: Time to run download (datetime.time object)
            on_success: Optional callback on success, receives stats dict
            on_error: Optional callback on error, receives exception
        """
        self.schedule_time = run_time
        self.interval_hours = None
        self.on_success = on_success
        self.on_error = on_error
        logger.info(f"Scheduled daily download at {run_time}")

    def schedule_interval(self, hours: int,
                         on_success: Optional[Callable] = None,
                         on_error: Optional[Callable] = None):
        """Schedule download at regular intervals

        Args:
            hours: Interval in hours
            on_success: Optional callback on success, receives stats dict
            on_error: Optional callback on error, receives exception
        """
        self.interval_hours = hours
        self.schedule_time = None
        self.on_success = on_success
        self.on_error = on_error
        logger.info(f"Scheduled download every {hours} hours")

    def _calculate_next_run(self) -> datetime:
        """Calculate next scheduled run time

        Returns:
            datetime of next run
        """
        now = datetime.now()

        if self.schedule_time:
            # Daily schedule
            next_run = datetime.combine(now.date(), self.schedule_time)
            if next_run <= now:
                # If time has passed today, schedule for tomorrow
                next_run += timedelta(days=1)
            return next_run

        elif self.interval_hours:
            # Interval schedule
            return now + timedelta(hours=self.interval_hours)

        else:
            # No schedule set, run immediately
            return now

    def _run_download(self):
        """Execute download and handle callbacks"""
        try:
            logger.info("Starting scheduled download...")
            stats = self.downloader.download_incremental()

            logger.info(f"Download completed: {stats}")

            if self.on_success:
                self.on_success(stats)

        except Exception as e:
            logger.error(f"Download failed: {e}", exc_info=True)

            if self.on_error:
                self.on_error(e)

    def _run_loop(self):
        """Main scheduler loop"""
        logger.info("Scheduler started")

        while not self._stop_event.is_set():
            next_run = self._calculate_next_run()
            now = datetime.now()

            if next_run <= now:
                # Time to run
                self._run_download()

                # Calculate next run time
                next_run = self._calculate_next_run()

            # Sleep until next run or check interval
            wait_seconds = (next_run - datetime.now()).total_seconds()
            wait_seconds = max(1, min(wait_seconds, 60))  # Check at least every minute

            logger.debug(f"Next run at {next_run}, sleeping {wait_seconds}s")
            self._stop_event.wait(timeout=wait_seconds)

        logger.info("Scheduler stopped")

    def start(self, blocking: bool = False):
        """Start the scheduler

        Args:
            blocking: If True, run in current thread (blocks). If False, run in background thread.
        """
        if self._running:
            logger.warning("Scheduler already running")
            return

        if not self.schedule_time and not self.interval_hours:
            raise ValueError("No schedule configured. Call schedule_daily() or schedule_interval() first.")

        self._running = True
        self._stop_event.clear()

        if blocking:
            self._run_loop()
        else:
            self._thread = threading.Thread(target=self._run_loop, daemon=True)
            self._thread.start()
            logger.info("Scheduler started in background thread")

    def stop(self, timeout: Optional[float] = None):
        """Stop the scheduler

        Args:
            timeout: Maximum time to wait for thread to stop (seconds)
        """
        if not self._running:
            logger.warning("Scheduler not running")
            return

        logger.info("Stopping scheduler...")
        self._stop_event.set()
        self._running = False

        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=timeout)

        logger.info("Scheduler stopped")

    def run_once(self):
        """Run download once immediately (manual trigger)"""
        logger.info("Manual download triggered")
        self._run_download()

    def is_running(self) -> bool:
        """Check if scheduler is running

        Returns:
            True if scheduler is running
        """
        return self._running

    def get_next_run_time(self) -> Optional[datetime]:
        """Get next scheduled run time

        Returns:
            datetime of next run, or None if not scheduled
        """
        if not self._running:
            return None

        return self._calculate_next_run()

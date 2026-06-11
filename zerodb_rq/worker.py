"""
ZeroDB-backed worker that polls queues and executes jobs.

Compatible with Python RQ's ``Worker`` pattern:

    from zerodb_rq import Queue, Worker

    q = Queue()
    w = Worker([q])
    w.work()
"""

import logging
import signal
import time

from zerodb_rq.queue import Job

logger = logging.getLogger("zerodb_rq.worker")


class Worker:
    """Polls ZeroDB queues and executes jobs.

    Usage::

        from zerodb_rq import Queue, Worker

        q = Queue()
        w = Worker([q])
        w.work()

    :param list queues: list of Queue instances to poll
    :param int poll_interval: seconds between polls (default: 1)
    """

    def __init__(self, queues, poll_interval=1):
        if not queues:
            raise ValueError("Worker requires at least one queue")
        self.queues = queues if isinstance(queues, list) else [queues]
        self.poll_interval = poll_interval
        self._running = False
        self._jobs_completed = 0
        self._jobs_failed = 0

    def work(self, burst=False, max_jobs=None):
        """Start processing jobs.

        :param bool burst: if True, stop when all queues are empty
        :param int max_jobs: stop after processing this many jobs (None = unlimited)
        """
        self._running = True
        self._install_signal_handlers()

        logger.info(
            "Worker started, listening on %d queue(s): %s",
            len(self.queues),
            ", ".join(q.name for q in self.queues),
        )

        processed = 0
        while self._running:
            job = self._dequeue()

            if job is None:
                if burst:
                    logger.info("Burst mode: all queues empty, stopping")
                    break
                time.sleep(self.poll_interval)
                continue

            self._execute_job(job)
            processed += 1

            if max_jobs is not None and processed >= max_jobs:
                logger.info("Reached max_jobs=%d, stopping", max_jobs)
                break

        self._running = False
        logger.info(
            "Worker stopped. Completed: %d, Failed: %d",
            self._jobs_completed,
            self._jobs_failed,
        )
        return processed

    def stop(self):
        """Signal the worker to stop after the current job."""
        self._running = False

    @property
    def is_running(self):
        return self._running

    @property
    def total_completed(self):
        return self._jobs_completed

    @property
    def total_failed(self):
        return self._jobs_failed

    def _dequeue(self):
        """Try to dequeue a job from any queue (round-robin)."""
        for queue in self.queues:
            job = queue.dequeue()
            if job is not None:
                return job
        return None

    def _execute_job(self, job):
        """Execute a single job and store the result."""
        logger.info("Executing job %s: %s", job.id, job.func_name)
        queue = self._find_queue(job.queue_name)

        try:
            job.perform()
            self._jobs_completed += 1
            logger.info("Job %s completed successfully", job.id)
        except Exception:
            self._jobs_failed += 1
            logger.exception("Job %s failed", job.id)

        # Update status in ZeroDB
        if queue:
            queue._update_job_status(job.id, job.status)
            queue.store_result(job)

    def _find_queue(self, queue_name):
        """Find the queue instance by name."""
        for q in self.queues:
            if q.name == queue_name:
                return q
        return self.queues[0] if self.queues else None

    def _install_signal_handlers(self):
        """Handle SIGTERM/SIGINT gracefully."""
        def _handle_signal(signum, frame):
            logger.info("Received signal %d, shutting down gracefully...", signum)
            self._running = False

        try:
            signal.signal(signal.SIGTERM, _handle_signal)
            signal.signal(signal.SIGINT, _handle_signal)
        except (OSError, ValueError):
            pass  # Not in main thread, skip signal handling

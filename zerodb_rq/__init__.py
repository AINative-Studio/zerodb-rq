"""
zerodb-rq -- Python RQ-compatible task queue backed by ZeroDB.

No Redis required. Auto-provisions on first use.

    from zerodb_rq import Queue, Worker

    q = Queue()  # auto-provisions ZeroDB
    q.enqueue(my_func, arg1, arg2)

    # In worker process
    w = Worker([q])
    w.work()
"""

from zerodb_rq.queue import Queue  # noqa: F401
from zerodb_rq.worker import Worker  # noqa: F401

__version__ = "0.1.1"
__all__ = ["Queue", "Worker"]

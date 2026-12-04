"""
ZeroDB-backed job queue with Python RQ-compatible API.

Jobs are submitted as events to a ZeroDB event stream. Each job stores
the function reference, args, kwargs, and status. Results are written
back to a ZeroDB table.
"""

import base64
import importlib
import pickle
import time
import uuid

import requests

from zerodb_rq.provision import resolve_credentials

JOBS_TABLE = "rq_jobs"
RESULTS_TABLE = "rq_results"


class Job:
    """Represents a queued job."""

    __slots__ = (
        "id", "func_name", "func_ref", "args", "kwargs",
        "status", "result", "error", "enqueued_at", "started_at",
        "ended_at", "queue_name", "timeout",
    )

    STATUS_QUEUED = "queued"
    STATUS_STARTED = "started"
    STATUS_FINISHED = "finished"
    STATUS_FAILED = "failed"

    def __init__(self, func=None, args=None, kwargs=None, job_id=None,
                 queue_name="default", timeout=None):
        self.id = job_id or str(uuid.uuid4())
        self.args = args or ()
        self.kwargs = kwargs or {}
        self.status = self.STATUS_QUEUED
        self.result = None
        self.error = None
        self.enqueued_at = time.time()
        self.started_at = None
        self.ended_at = None
        self.queue_name = queue_name
        self.timeout = timeout

        if func is not None:
            if callable(func):
                self.func_name = f"{func.__module__}.{func.__qualname__}"
                self.func_ref = func
            else:
                self.func_name = func
                self.func_ref = None
        else:
            self.func_name = None
            self.func_ref = None

    def perform(self):
        """Execute the job function and store the result."""
        func = self._resolve_func()
        self.started_at = time.time()
        self.status = self.STATUS_STARTED
        try:
            self.result = func(*self.args, **self.kwargs)
            self.status = self.STATUS_FINISHED
        except Exception as exc:
            self.error = str(exc)
            self.status = self.STATUS_FAILED
            raise
        finally:
            self.ended_at = time.time()
        return self.result

    def _resolve_func(self):
        """Resolve the function from its dotted path."""
        if self.func_ref is not None:
            return self.func_ref
        if not self.func_name:
            raise ValueError("No function specified for job")
        module_path, _, func_name = self.func_name.rpartition(".")
        module = importlib.import_module(module_path)
        return getattr(module, func_name)

    def to_dict(self):
        """Serialize job to a dict for ZeroDB storage."""
        return {
            "job_id": self.id,
            "func_name": self.func_name,
            "args_b64": base64.b64encode(
                pickle.dumps(self.args, pickle.HIGHEST_PROTOCOL)
            ).decode("ascii"),
            "kwargs_b64": base64.b64encode(
                pickle.dumps(self.kwargs, pickle.HIGHEST_PROTOCOL)
            ).decode("ascii"),
            "status": self.status,
            "queue_name": self.queue_name,
            "enqueued_at": self.enqueued_at,
            "started_at": self.started_at,
            "ended_at": self.ended_at,
            "timeout": self.timeout,
        }

    @classmethod
    def from_dict(cls, data):
        """Deserialize job from a ZeroDB row."""
        job = cls.__new__(cls)
        job.id = data["job_id"]
        job.func_name = data.get("func_name")
        job.func_ref = None
        job.args = pickle.loads(base64.b64decode(data.get("args_b64", ""))) if data.get("args_b64") else ()
        job.kwargs = pickle.loads(base64.b64decode(data.get("kwargs_b64", ""))) if data.get("kwargs_b64") else {}
        job.status = data.get("status", cls.STATUS_QUEUED)
        job.result = None
        job.error = data.get("error")
        job.enqueued_at = data.get("enqueued_at")
        job.started_at = data.get("started_at")
        job.ended_at = data.get("ended_at")
        job.queue_name = data.get("queue_name", "default")
        job.timeout = data.get("timeout")
        return job


class Queue:
    """ZeroDB-backed job queue.

    Compatible with Python RQ's ``Queue`` API.

    Usage::

        from zerodb_rq import Queue

        q = Queue()  # auto-provisions ZeroDB
        job = q.enqueue(my_func, arg1, arg2)
        print(job.id)

    :param str name: queue name (default: "default")
    :param str api_key: ZeroDB API key (optional, auto-resolved)
    :param str project_id: ZeroDB project ID (optional, auto-resolved)
    """

    def __init__(self, name="default", api_key=None, project_id=None):
        self.name = name
        self._api_key, self._project_id, self._base_url = resolve_credentials(
            api_key, project_id
        )
        self._table_created = False
        self._ensure_tables()

    def enqueue(self, func, *args, **kwargs):
        """Add a job to the queue.

        :param func: callable or dotted import path string
        :param args: positional arguments for the function
        :param kwargs: keyword arguments for the function
        :returns: the enqueued Job
        """
        job_id = kwargs.pop("job_id", None)
        timeout = kwargs.pop("job_timeout", None)
        job = Job(
            func=func,
            args=args,
            kwargs=kwargs,
            job_id=job_id,
            queue_name=self.name,
            timeout=timeout,
        )
        self._insert_job(job)
        return job

    def enqueue_call(self, func, args=None, kwargs=None, job_id=None, timeout=None):
        """Add a job using explicit args/kwargs."""
        job = Job(
            func=func,
            args=args or (),
            kwargs=kwargs or {},
            job_id=job_id,
            queue_name=self.name,
            timeout=timeout,
        )
        self._insert_job(job)
        return job

    def count(self):
        """Return the number of queued jobs."""
        rows = self._query_jobs(
            filters={"queue_name": self.name, "status": Job.STATUS_QUEUED}
        )
        return len(rows)

    @property
    def is_empty(self):
        """Whether the queue has no pending jobs."""
        return self.count() == 0

    def empty(self):
        """Remove all queued jobs from this queue."""
        rows = self._query_jobs(
            filters={"queue_name": self.name, "status": Job.STATUS_QUEUED}
        )
        for row in rows:
            self._delete_job(row["job_id"])
        return len(rows)

    def fetch_job(self, job_id):
        """Fetch a specific job by ID."""
        row = self._get_job(job_id)
        if row is None:
            return None
        return Job.from_dict(row)

    def get_jobs(self):
        """Return all queued jobs for this queue."""
        rows = self._query_jobs(
            filters={"queue_name": self.name, "status": Job.STATUS_QUEUED}
        )
        return [Job.from_dict(r) for r in rows]

    def dequeue(self):
        """Pop the next queued job (oldest first). Returns None if empty."""
        rows = self._query_jobs(
            filters={"queue_name": self.name, "status": Job.STATUS_QUEUED},
            order_by="enqueued_at",
            limit=1,
        )
        if not rows:
            return None
        job = Job.from_dict(rows[0])
        # Mark as started
        self._update_job_status(job.id, Job.STATUS_STARTED)
        job.status = Job.STATUS_STARTED
        return job

    # ------------------------------------------------------------------
    # Result storage
    # ------------------------------------------------------------------

    def store_result(self, job):
        """Store a completed job's result."""
        result_b64 = None
        if job.result is not None:
            result_b64 = base64.b64encode(
                pickle.dumps(job.result, pickle.HIGHEST_PROTOCOL)
            ).decode("ascii")
        requests.post(
            self._url(RESULTS_TABLE, "/rows"),
            json={
                "row_data": {
                    "job_id": job.id,
                    "status": job.status,
                    "result_b64": result_b64,
                    "error": job.error,
                    "ended_at": job.ended_at,
                }
            },
            headers=self._headers(),
            timeout=15,
        )

    def fetch_result(self, job_id):
        """Fetch a job result. Returns the deserialized result or None."""
        resp = requests.post(
            self._url(RESULTS_TABLE, "/query"),
            json={"filter": {"job_id": {"$eq": job_id}}, "limit": 1},
            headers=self._headers(),
            timeout=15,
        )
        if resp.status_code != 200:
            return None
        data = resp.json()
        rows = data.get("data") or data.get("rows") or []
        if not rows:
            return None
        row = rows[0].get("row_data", rows[0])
        if row.get("result_b64"):
            return pickle.loads(base64.b64decode(row["result_b64"]))
        return None

    # ------------------------------------------------------------------
    # ZeroDB HTTP helpers
    # ------------------------------------------------------------------

    def _headers(self):
        return {
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
            "X-Project-ID": self._project_id,
        }

    # core#11353: the real API is project-scoped
    # (/api/v1/projects/{project_id}/database/tables/{table_name}/...) --
    # the flat /api/v1/public/tables/{project_id}/{table}{path} shape used
    # before this fix does not exist and 404s against the live API.
    def _url(self, table, path):
        return (
            f"{self._base_url}/api/v1/projects/{self._project_id}"
            f"/database/tables/{table}{path}"
        )

    @staticmethod
    def _to_mongo_filter(filters):
        """Translate a plain field->value equality dict into the
        MongoDB-style `filter` the real query/update/delete routes expect.
        This store only ever emits equality filters."""
        if not filters:
            return {}
        return {field: {"$eq": value} for field, value in filters.items()}

    def _ensure_tables(self):
        if self._table_created:
            return
        for table in (JOBS_TABLE, RESULTS_TABLE):
            try:
                requests.post(
                    f"{self._base_url}/api/v1/projects/{self._project_id}/database/tables",
                    json={"name": table},
                    headers=self._headers(),
                    timeout=15,
                )
            except Exception:
                pass
        self._table_created = True

    def _insert_job(self, job):
        requests.post(
            self._url(JOBS_TABLE, "/rows"),
            json={"row_data": job.to_dict()},
            headers=self._headers(),
            timeout=15,
        ).raise_for_status()

    def _get_job(self, job_id):
        resp = requests.post(
            self._url(JOBS_TABLE, "/query"),
            json={"filter": {"job_id": {"$eq": job_id}}, "limit": 1},
            headers=self._headers(),
            timeout=15,
        )
        if resp.status_code != 200:
            return None
        data = resp.json()
        rows = data.get("data") or data.get("rows") or []
        if not rows:
            return None
        return rows[0].get("row_data", rows[0])

    def _query_jobs(self, filters=None, order_by=None, limit=None):
        body = {}
        if filters:
            body["filter"] = self._to_mongo_filter(filters)
        if order_by:
            body["sort"] = {order_by: 1}
        if limit:
            body["limit"] = limit
        resp = requests.post(
            self._url(JOBS_TABLE, "/query"),
            json=body,
            headers=self._headers(),
            timeout=15,
        )
        if resp.status_code != 200:
            return []
        data = resp.json()
        rows = data.get("data") or data.get("rows") or []
        return [r.get("row_data", r) for r in rows]

    def _delete_job(self, job_id):
        requests.request(
            "DELETE",
            self._url(JOBS_TABLE, "/rows/bulk"),
            json={"filter": {"job_id": {"$eq": job_id}}},
            headers=self._headers(),
            timeout=15,
        )

    def _update_job_status(self, job_id, status):
        requests.put(
            self._url(JOBS_TABLE, "/rows/bulk"),
            json={
                "filter": {"job_id": {"$eq": job_id}},
                "update": {"$set": {"status": status}},
            },
            headers=self._headers(),
            timeout=15,
        )

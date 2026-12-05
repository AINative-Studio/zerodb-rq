"""Tests for zerodb-rq Queue and Worker."""

import base64
import pickle
from unittest.mock import MagicMock, patch

import pytest

from zerodb_rq.queue import Job, Queue
from zerodb_rq.worker import Worker


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _add(a, b):
    return a + b


def _failing():
    raise ValueError("boom")


def _mock_response(rows=None, status_code=200):
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = {"rows": rows or []}
    resp.raise_for_status = MagicMock()
    return resp


def _make_queue(name="test"):
    """Create a Queue with credentials pre-set, skipping auto-provision."""
    with patch("zerodb_rq.queue.resolve_credentials",
               return_value=("k", "p", "https://api.ainative.studio")), \
         patch("zerodb_rq.queue.requests"):
        q = Queue(name=name)
    return q


# ---------------------------------------------------------------------------
# Job tests
# ---------------------------------------------------------------------------

class TestJob:

    def test_create_from_callable(self):
        job = Job(func=_add, args=(1, 2))
        assert job.func_name.endswith("_add")
        assert job.args == (1, 2)
        assert job.status == Job.STATUS_QUEUED

    def test_create_from_string(self):
        job = Job(func="tests.test_queue._add", args=(3, 4))
        assert job.func_name == "tests.test_queue._add"

    def test_perform_success(self):
        job = Job(func=_add, args=(10, 20))
        result = job.perform()
        assert result == 30
        assert job.status == Job.STATUS_FINISHED
        assert job.result == 30
        assert job.started_at is not None
        assert job.ended_at is not None

    def test_perform_failure(self):
        job = Job(func=_failing)
        with pytest.raises(ValueError, match="boom"):
            job.perform()
        assert job.status == Job.STATUS_FAILED
        assert job.error == "boom"

    def test_roundtrip_serialization(self):
        job = Job(func=_add, args=(5, 6), kwargs={"extra": True})
        data = job.to_dict()
        restored = Job.from_dict(data)
        assert restored.id == job.id
        assert restored.func_name == job.func_name
        assert restored.args == (5, 6)
        assert restored.kwargs == {"extra": True}
        assert restored.status == Job.STATUS_QUEUED

    def test_custom_job_id(self):
        job = Job(func=_add, args=(), job_id="my-custom-id")
        assert job.id == "my-custom-id"


# ---------------------------------------------------------------------------
# Queue tests
# ---------------------------------------------------------------------------

class TestQueue:

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_enqueue_creates_job(self, mock_resolve, mock_requests):
        mock_requests.post.return_value = _mock_response()

        q = Queue(name="test")
        job = q.enqueue(_add, 1, 2)
        assert job.func_name.endswith("_add")
        assert job.args == (1, 2)
        assert job.status == Job.STATUS_QUEUED

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_enqueue_call(self, mock_resolve, mock_requests):
        mock_requests.post.return_value = _mock_response()

        q = Queue(name="test")
        job = q.enqueue_call(_add, args=(3, 4), kwargs={})
        assert job.args == (3, 4)

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_count_and_is_empty(self, mock_resolve, mock_requests):
        mock_requests.post.return_value = _mock_response([])

        q = Queue(name="test")
        assert q.count() == 0
        assert q.is_empty is True

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_dequeue_returns_none_when_empty(self, mock_resolve, mock_requests):
        mock_requests.post.return_value = _mock_response([])

        q = Queue(name="test")
        assert q.dequeue() is None

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_fetch_job(self, mock_resolve, mock_requests):
        job = Job(func=_add, args=(1, 2), job_id="fetch-me")
        row = job.to_dict()

        mock_requests.post.return_value = _mock_response([row])

        q = Queue(name="test")
        fetched = q.fetch_job("fetch-me")
        assert fetched is not None
        assert fetched.id == "fetch-me"

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_fetch_job_missing(self, mock_resolve, mock_requests):
        mock_requests.post.return_value = _mock_response([])

        q = Queue(name="test")
        assert q.fetch_job("nope") is None

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_empty_clears_queue(self, mock_resolve, mock_requests):
        job_row = Job(func=_add, args=(1,), job_id="j1").to_dict()
        mock_requests.post.return_value = _mock_response([job_row])

        q = Queue(name="test")
        count = q.empty()
        assert count == 1
        mock_requests.request.assert_called()


# ---------------------------------------------------------------------------
# Project-scoped URL tests (Refs #11353)
# ---------------------------------------------------------------------------

class TestProjectScopedUrls:
    """The real tables API is project-scoped -- the flat
    /api/v1/public/tables/{project_id}/... route does not exist (404s)."""

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_ensure_tables_uses_project_scoped_url(self, mock_resolve, mock_requests):
        mock_requests.post.return_value = _mock_response()
        Queue(name="test")

        urls = [c.args[0] for c in mock_requests.post.call_args_list]
        assert "https://api.ainative.studio/api/v1/projects/p/database/tables" in urls
        assert all("/api/v1/public/" not in u for u in urls)

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_enqueue_uses_project_scoped_url(self, mock_resolve, mock_requests):
        mock_requests.post.return_value = _mock_response()
        q = Queue(name="test")
        q.enqueue(_add, 1, 2)

        urls = [c.args[0] for c in mock_requests.post.call_args_list]
        assert (
            "https://api.ainative.studio/api/v1/projects/p/database/"
            "tables/rq_jobs/rows" in urls
        )
        assert all("/api/v1/public/" not in u for u in urls)

        insert_call = next(
            c for c in mock_requests.post.call_args_list
            if c.args[0].endswith("/rows")
        )
        # Refs #11353: the real row schema nests fields under `row_data`.
        assert "row_data" in insert_call.kwargs["json"]
        assert insert_call.kwargs["json"]["row_data"]["func_name"].endswith("_add")

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_fetch_job_unwraps_real_row_data_shape(self, mock_resolve, mock_requests):
        """Refs #11353: the real API nests fields under `row_data`."""
        job = Job(func=_add, args=(1, 2), job_id="nested-fetch")
        mock_requests.post.return_value = _mock_response(
            [{"row_id": "r1", "row_data": job.to_dict()}]
        )

        q = Queue(name="test")
        fetched = q.fetch_job("nested-fetch")
        assert fetched is not None
        assert fetched.id == "nested-fetch"

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_fetch_job_uses_mongo_style_query(self, mock_resolve, mock_requests):
        mock_requests.post.return_value = _mock_response([])
        q = Queue(name="test")
        q.fetch_job("job-x")

        query_calls = [
            c for c in mock_requests.post.call_args_list
            if c.args[0].endswith("/query")
        ]
        assert query_calls
        body = query_calls[-1].kwargs["json"]
        assert body["filter"] == {"job_id": {"$eq": "job-x"}}

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_delete_job_uses_rows_bulk_url(self, mock_resolve, mock_requests):
        mock_requests.post.return_value = _mock_response()
        q = Queue(name="test")
        q._delete_job("job-del")

        args, kwargs = mock_requests.request.call_args
        assert args[0] == "DELETE"
        assert args[1] == (
            "https://api.ainative.studio/api/v1/projects/p/database/"
            "tables/rq_jobs/rows/bulk"
        )
        assert kwargs["json"]["filter"] == {"job_id": {"$eq": "job-del"}}

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_update_job_status_uses_set_operator(self, mock_resolve, mock_requests):
        mock_requests.post.return_value = _mock_response()
        q = Queue(name="test")
        q._update_job_status("job-upd", Job.STATUS_FINISHED)

        url, kwargs = mock_requests.put.call_args[0][0], mock_requests.put.call_args[1]
        assert url == (
            "https://api.ainative.studio/api/v1/projects/p/database/"
            "tables/rq_jobs/rows/bulk"
        )
        assert kwargs["json"]["filter"] == {"job_id": {"$eq": "job-upd"}}
        assert kwargs["json"]["update"] == {"$set": {"status": Job.STATUS_FINISHED}}


# ---------------------------------------------------------------------------
# Worker tests
# ---------------------------------------------------------------------------

class TestWorker:

    def test_worker_requires_queues(self):
        with pytest.raises(ValueError, match="at least one queue"):
            Worker([])

    def test_burst_mode_empty(self):
        q = _make_queue()
        with patch("zerodb_rq.queue.requests") as mock_requests:
            mock_requests.post.return_value = _mock_response([])
            w = Worker([q])
            processed = w.work(burst=True)
            assert processed == 0
            assert w.total_completed == 0

    def test_max_jobs(self):
        job = Job(func=_add, args=(1, 2), job_id="j1", queue_name="test")
        row = job.to_dict()

        q = _make_queue()
        call_count = [0]

        def side_effect(*args, **kwargs):
            call_count[0] += 1
            resp = _mock_response()
            # Return a job on the first dequeue query, empty after
            if call_count[0] <= 3:
                resp.json.return_value = {"rows": [row]}
            else:
                resp.json.return_value = {"rows": []}
            return resp

        with patch("zerodb_rq.queue.requests") as mock_requests:
            mock_requests.post.side_effect = side_effect
            mock_requests.put.return_value = _mock_response()

            w = Worker([q])
            processed = w.work(max_jobs=1)
            assert processed == 1

    def test_stop_sets_flag(self):
        q = _make_queue()
        w = Worker([q])
        w._running = True
        w.stop()
        assert w.is_running is False

    def test_properties(self):
        q = _make_queue()
        w = Worker([q])
        assert w.total_completed == 0
        assert w.total_failed == 0
        assert w.is_running is False

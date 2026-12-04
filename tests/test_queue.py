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


def _mock_response_data(rows=None, status_code=200):
    """Like _mock_response but under the real API's `data` key."""
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = {"data": rows or []}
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

class TestUrlScoping:
    """core#11353: the real API is project-scoped
    (/api/v1/projects/{project_id}/database/tables/{table}/...). The flat
    /api/v1/public/tables/{project_id}/{table}/... shape used before this
    fix does not exist and 404s against the live API."""

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_url_helper_is_project_scoped(self, mock_resolve, mock_requests):
        q = Queue(name="test")
        url = q._url("rq_jobs", "/rows")
        assert url == (
            "https://api.ainative.studio/api/v1/projects/p"
            "/database/tables/rq_jobs/rows"
        )
        assert "/api/v1/public/tables" not in url

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_ensure_tables_uses_project_scoped_url(self, mock_resolve, mock_requests):
        Queue(name="test")
        called_urls = [c.args[0] for c in mock_requests.post.call_args_list]
        assert "https://api.ainative.studio/api/v1/projects/p/database/tables" in called_urls
        assert not any("/api/v1/public/tables" in u for u in called_urls)

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_insert_job_sends_row_data_wrapped_body(self, mock_resolve, mock_requests):
        mock_requests.post.return_value = _mock_response()
        q = Queue(name="test")
        job = q.enqueue(_add, 1, 2)

        last_call = mock_requests.post.call_args
        assert last_call.args[0] == (
            "https://api.ainative.studio/api/v1/projects/p"
            "/database/tables/rq_jobs/rows"
        )
        body = last_call.kwargs["json"]
        assert "row_data" in body
        assert body["row_data"]["job_id"] == job.id

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_query_sends_mongo_style_filter(self, mock_resolve, mock_requests):
        mock_requests.post.return_value = _mock_response([])
        q = Queue(name="test")
        q.count()

        last_call = mock_requests.post.call_args
        assert last_call.args[0] == (
            "https://api.ainative.studio/api/v1/projects/p"
            "/database/tables/rq_jobs/query"
        )
        assert last_call.kwargs["json"]["filter"] == {
            "queue_name": {"$eq": "test"},
            "status": {"$eq": Job.STATUS_QUEUED},
        }

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_delete_job_uses_bulk_route(self, mock_resolve, mock_requests):
        q = Queue(name="test")
        q._delete_job("del-1")

        call_args = mock_requests.request.call_args
        assert call_args.args[0] == "DELETE"
        assert call_args.args[1] == (
            "https://api.ainative.studio/api/v1/projects/p"
            "/database/tables/rq_jobs/rows/bulk"
        )
        assert call_args.kwargs["json"]["filter"] == {"job_id": {"$eq": "del-1"}}

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_update_job_status_uses_bulk_route_with_set_operator(self, mock_resolve, mock_requests):
        q = Queue(name="test")
        q._update_job_status("upd-1", Job.STATUS_STARTED)

        call_args = mock_requests.put.call_args
        assert call_args.args[0] == (
            "https://api.ainative.studio/api/v1/projects/p"
            "/database/tables/rq_jobs/rows/bulk"
        )
        body = call_args.kwargs["json"]
        assert body["filter"] == {"job_id": {"$eq": "upd-1"}}
        assert body["update"] == {"$set": {"status": Job.STATUS_STARTED}}

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_store_result_sends_row_data_wrapped_body(self, mock_resolve, mock_requests):
        q = Queue(name="test")
        job = Job(func=_add, args=(1, 2), job_id="res-1")
        job.result = 3
        job.status = Job.STATUS_FINISHED
        q.store_result(job)

        last_call = mock_requests.post.call_args
        assert last_call.args[0] == (
            "https://api.ainative.studio/api/v1/projects/p"
            "/database/tables/rq_results/rows"
        )
        assert last_call.kwargs["json"]["row_data"]["job_id"] == "res-1"

    @patch("zerodb_rq.queue.requests")
    @patch("zerodb_rq.queue.resolve_credentials",
           return_value=("k", "p", "https://api.ainative.studio"))
    def test_fetch_result_unwraps_row_data(self, mock_resolve, mock_requests):
        result_b64 = base64.b64encode(pickle.dumps(99)).decode("ascii")
        mock_requests.post.return_value = _mock_response_data(
            [{"row_data": {"job_id": "res-2", "result_b64": result_b64}}]
        )
        q = Queue(name="test")
        assert q.fetch_result("res-2") == 99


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

"""Real-socket tests for the HTTP page probe's whole-probe deadline."""

from __future__ import annotations

import socket
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field

import httpx
import pytest

from graphyard import services
from graphyard.models import MetricCollectionSpec, MetricCollectionSpecType, StatusLevel
from graphyard.services import run_metric_collection_specs_once
from graphyard.spec_config import validate_spec_config

DRIP_INTERVAL_SECONDS = 0.05
# The server gives up dripping after this long, so a regression fails
# ``DrippingServer.gave_up`` instead of hanging the test run.
DRIP_GIVE_UP_SECONDS = 8.0


@dataclass
class DrippingServer:
    url: str
    gave_up: threading.Event = field(default_factory=threading.Event)


@contextmanager
def _dripping_server(*, prefix: bytes, drip: bytes) -> Iterator[DrippingServer]:
    """Serve one connection: send ``prefix``, then ``drip`` one byte at a time."""
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(4)
    listener.settimeout(DRIP_GIVE_UP_SECONDS)
    port = listener.getsockname()[1]
    stop = threading.Event()
    state = DrippingServer(f"http://127.0.0.1:{port}/slow")

    def _serve() -> None:
        try:
            conn, _ = listener.accept()
        except OSError:
            return
        with conn:
            conn.settimeout(DRIP_GIVE_UP_SECONDS)
            try:
                conn.recv(65536)
                conn.sendall(prefix)
                give_up_at = time.monotonic() + DRIP_GIVE_UP_SECONDS
                index = 0
                while not stop.is_set() and time.monotonic() < give_up_at:
                    conn.sendall(drip[index % len(drip) : index % len(drip) + 1])
                    index += 1
                    stop.wait(DRIP_INTERVAL_SECONDS)
                if not stop.is_set():
                    state.gave_up.set()
            except OSError:
                return

    server = threading.Thread(target=_serve, daemon=True)
    server.start()
    try:
        yield state
    finally:
        stop.set()
        listener.close()
        server.join(timeout=DRIP_GIVE_UP_SECONDS + 1)


@contextmanager
def _fast_server(body: bytes) -> Iterator[str]:
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(4)
    listener.settimeout(5)
    port = listener.getsockname()[1]

    def _serve() -> None:
        try:
            conn, _ = listener.accept()
        except OSError:
            return
        with conn:
            conn.settimeout(5)
            conn.recv(65536)
            conn.sendall(
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: text/html\r\n"
                b"Content-Length: " + str(len(body)).encode() + b"\r\n"
                b"Connection: close\r\n\r\n" + body
            )

    server = threading.Thread(target=_serve, daemon=True)
    server.start()
    try:
        yield f"http://127.0.0.1:{port}/"
    finally:
        listener.close()
        server.join(timeout=6)


def _create_spec(url: str, **config: object) -> MetricCollectionSpec:
    return MetricCollectionSpec.objects.create(
        name="dripping probe",
        spec_type=MetricCollectionSpecType.HTTP_PAGE_PROBE,
        interval_seconds=300,
        config={"url": url, "subject_id": "dripping_site", **config},
    )


def _capture_points(monkeypatch: pytest.MonkeyPatch) -> list[object]:
    captured: list[object] = []

    def _capture(points: list[object]) -> int:
        captured.extend(points)
        return len(points)

    monkeypatch.setattr("graphyard.services.influx.write_points", _capture)
    return captured


def _metric_values(points: list[object]) -> dict[str, float]:
    return {point.metric: point.value for point in points}  # type: ignore[attr-defined]


class _WorkerWaits:
    """Every timeout the caller gave ``join`` on a page probe worker.

    The sum bounds how long the caller waits. A stopwatch around the call would
    also measure how busy the machine is.

    With ``blocked``, the deadline passes as soon as a worker reports there that
    it is stuck. The probe then needs a long deadline, which the worker's own
    clock check cannot reach first.
    """

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        blocked: threading.Semaphore | None = None,
    ) -> None:
        self.timeouts: list[float | None] = []
        original = threading.Thread.join
        joined: set[threading.Thread] = set()

        def join(thread: threading.Thread, timeout: float | None = None) -> None:
            if thread.name == "graphyard-page-probe":
                self.timeouts.append(timeout)
                if blocked is not None and thread not in joined:
                    joined.add(thread)
                    assert blocked.acquire(timeout=30), "the worker never got stuck"
                    timeout = 0
            original(thread, timeout)

        monkeypatch.setattr(threading.Thread, "join", join)

    def assert_bounded_by(self, deadline: float) -> None:
        # The worker checks the deadline too. When it notices first, the caller
        # has nothing to cancel and skips the close wait.
        assert self.timeouts[0] == deadline
        assert self.timeouts[1:] in ([], [services._PAGE_PROBE_CLOSE_JOIN_SECONDS])


def _assert_deadline_failure(spec: MetricCollectionSpec, points: list[object]) -> None:
    assert _metric_values(points) == {
        "service.http_page_status_code": 0.0,
        "service.http_page_success": 0.0,
    }
    spec.refresh_from_db()
    assert spec.last_status == StatusLevel.WARNING
    assert "_PageProbeDeadlineExceeded" in spec.last_error


# The request timeout of the explicit deadline tests is far above the deadline,
# so a drip delayed by a busy machine cannot end the probe as a read timeout.
def test_page_probe_deadline_bounds_dripping_headers(db, monkeypatch):
    points = _capture_points(monkeypatch)
    waits = _WorkerWaits(monkeypatch)
    with _dripping_server(
        prefix=b"HTTP/1.1 200 OK\r\n", drip=b"X-Drip: aaaaaaaaaaaaaaaaaaaaaaaaaa\r\n"
    ) as server:
        spec = _create_spec(
            server.url, request_timeout_seconds=30, total_timeout_seconds=0.4
        )
        started = time.monotonic()
        result = run_metric_collection_specs_once()
        elapsed = time.monotonic() - started
        assert not server.gave_up.is_set()

    assert elapsed >= 0.35
    assert result.warning == 1
    assert result.failed == 0
    assert result.ingested == 2
    waits.assert_bounded_by(0.4)
    _assert_deadline_failure(spec, points)


def test_page_probe_deadline_bounds_dripping_body(db, monkeypatch):
    points = _capture_points(monkeypatch)
    waits = _WorkerWaits(monkeypatch)
    with _dripping_server(
        prefix=(
            b"HTTP/1.1 200 OK\r\n"
            b"Content-Type: text/html\r\n"
            b"Content-Length: 1000000\r\n\r\n"
        ),
        drip=b"<p>slow</p>",
    ) as server:
        spec = _create_spec(
            server.url, request_timeout_seconds=30, total_timeout_seconds=0.4
        )
        result = run_metric_collection_specs_once()
        assert not server.gave_up.is_set()

    assert result.warning == 1
    waits.assert_bounded_by(0.4)
    _assert_deadline_failure(spec, points)


def test_page_probe_default_deadline_is_three_request_timeouts(db, monkeypatch):
    points = _capture_points(monkeypatch)
    waits = _WorkerWaits(monkeypatch)
    with _dripping_server(
        prefix=b"HTTP/1.1 200 OK\r\n", drip=b"X-Drip: aaaaaaaaaaaaaaaaaaaaaaaaaa\r\n"
    ) as server:
        spec = _create_spec(server.url, request_timeout_seconds=0.5)
        started = time.monotonic()
        run_metric_collection_specs_once()
        elapsed = time.monotonic() - started
        assert not server.gave_up.is_set()

    assert elapsed >= 1.4
    waits.assert_bounded_by(1.5)
    _assert_deadline_failure(spec, points)


def test_page_probe_fast_page_is_unchanged(db, monkeypatch):
    points = _capture_points(monkeypatch)
    with _fast_server(b"<html>ok</html>") as url:
        spec = _create_spec(url, request_timeout_seconds=2, total_timeout_seconds=5)
        result = run_metric_collection_specs_once()

    assert result.warning == 0
    assert result.failed == 0
    values = _metric_values(points)
    assert values["service.http_page_status_code"] == 200.0
    assert values["service.http_page_success"] == 1.0
    assert values["service.http_page_redirect_count"] == 0.0
    assert 0 <= values["service.http_page_total_seconds"] < 5
    spec.refresh_from_db()
    assert spec.last_status == StatusLevel.OK
    assert spec.last_error == ""


@pytest.mark.parametrize("value", [0, -1, "0", "abc", None, True, float("inf")])
def test_total_timeout_seconds_must_be_positive(value):
    errors = validate_spec_config(
        MetricCollectionSpecType.HTTP_PAGE_PROBE,
        {"url": "https://example.com", "total_timeout_seconds": value},
    )
    assert errors == [
        f"config.total_timeout_seconds must be a number greater than 0, got {value!r}"
    ]


def test_total_timeout_seconds_accepts_numbers_and_numeric_strings():
    for value in (1, 2.5, "30"):
        assert (
            validate_spec_config(
                MetricCollectionSpecType.HTTP_PAGE_PROBE,
                {"url": "https://example.com", "total_timeout_seconds": value},
            )
            == []
        )


@pytest.fixture
def page_probe_workers(
    monkeypatch: pytest.MonkeyPatch,
) -> Callable[[], list[threading.Thread]]:
    """The live page probe workers this test started, with a cap of its own.

    A worker of an earlier test may still be alive: on macOS, closing a socket
    right after shutting it down sometimes does not wake a blocked read, which
    then lasts until its timeout. Linux always wakes it.
    """
    monkeypatch.setattr(services, "_abandoned_page_probe_workers", set())
    earlier = set(threading.enumerate())
    return lambda: [
        t
        for t in threading.enumerate()
        if t.name == "graphyard-page-probe" and t not in earlier
    ]


def test_page_probe_cancels_connection_that_completes_after_deadline(
    db, monkeypatch, page_probe_workers
):
    """A worker stuck in DNS past the deadline must not go on to use the server."""
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(4)
    listener.settimeout(6)
    port = listener.getsockname()[1]
    received: list[bytes] = []

    def _serve() -> None:
        try:
            conn, _ = listener.accept()
        except OSError:
            return
        with conn:
            conn.settimeout(3)
            try:
                received.append(conn.recv(65536))
                conn.sendall(b"HTTP/1.1 200 OK\r\n")
                for _ in range(15):
                    conn.sendall(b"X")
                    time.sleep(DRIP_INTERVAL_SECONDS)
            except OSError:
                return

    server = threading.Thread(target=_serve, daemon=True)
    server.start()

    real_getaddrinfo = socket.getaddrinfo
    in_lookup, lookup_may_finish = threading.Semaphore(0), threading.Event()

    def _slow_getaddrinfo(*args, **kwargs):
        in_lookup.release()
        lookup_may_finish.wait(30)
        return real_getaddrinfo(*args, **kwargs)

    monkeypatch.setattr(socket, "getaddrinfo", _slow_getaddrinfo)
    monkeypatch.setattr(services, "_PAGE_PROBE_CLOSE_JOIN_SECONDS", 0.05)
    points = _capture_points(monkeypatch)
    waits = _WorkerWaits(monkeypatch, blocked=in_lookup)
    spec = _create_spec(
        f"http://127.0.0.1:{port}/",
        request_timeout_seconds=30,
        total_timeout_seconds=60,
    )
    try:
        run_metric_collection_specs_once()
        waits.assert_bounded_by(60)
        _assert_deadline_failure(spec, points)

        # The DNS lookup outlives the caller's bounded join; once it returns,
        # the worker must drop the new connection instead of sending a request.
        (worker,) = page_probe_workers()
        lookup_may_finish.set()
        worker.join(timeout=30)
        assert page_probe_workers() == []
        server.join(timeout=4)
        assert received in ([], [b""])
    finally:
        lookup_may_finish.set()
        listener.close()
        server.join(timeout=4)


class _BlockingPageProbeClient:
    max_redirects = 20

    def __init__(
        self, release: threading.Event, sends: list[str], blocked: threading.Semaphore
    ) -> None:
        self._release = release
        self._sends = sends
        self._blocked = blocked

    def __enter__(self) -> _BlockingPageProbeClient:
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        del exc_type, exc, tb

    def close(self) -> None:
        # Deliberately ignores close, like a thread stuck in a DNS lookup.
        return None

    def build_request(self, method: str, url: str) -> object:
        del method

        class _Request:
            extensions: dict[str, object] = {}

        request = _Request()
        request.extensions = {"url": url}
        return request

    def send(self, request, *, stream: bool, follow_redirects: bool):
        del request, stream, follow_redirects
        self._sends.append("send")
        self._blocked.release()
        self._release.wait(60)
        raise httpx.ConnectError("released")


def test_page_probe_caps_abandoned_workers(db, monkeypatch, caplog, page_probe_workers):
    monkeypatch.setattr("graphyard.services._PAGE_PROBE_CLOSE_JOIN_SECONDS", 0.05)
    monkeypatch.setattr("graphyard.services._PAGE_PROBE_MAX_ABANDONED_WORKERS", 2)
    release, blocked = threading.Event(), threading.Semaphore(0)
    waits = _WorkerWaits(monkeypatch, blocked=blocked)
    sends: list[str] = []
    monkeypatch.setattr(
        "graphyard.services.httpx.Client",
        lambda **kwargs: _BlockingPageProbeClient(release, sends, blocked),
    )
    points = _capture_points(monkeypatch)
    spec = _create_spec(
        "https://user:invented-url-marker@example.invalid/?key=invented-url-marker",
        total_timeout_seconds=60,
        source_entity_id="synthetic_probe",
    )
    try:
        for _ in range(2):
            run_metric_collection_specs_once(due_only=False)
        assert len(sends) == 2
        assert len(page_probe_workers()) == 2
        assert "invented-url-marker" not in caplog.text
        assert (
            sum(
                r.getMessage()
                == "HTTP collector worker still running after cancellation"
                for r in caplog.records
            )
            == 2
        )

        points.clear()
        waits.timeouts.clear()
        result = run_metric_collection_specs_once(due_only=False)

        assert len(sends) == 2  # no third worker was started
        assert len(page_probe_workers()) == 2
        assert waits.timeouts == []  # refused without waiting
        assert result.warning == 1
        assert _metric_values(points)["service.http_page_success"] == 0.0
        spec.refresh_from_db()
        assert "_PageProbeDeadlineExceeded" in spec.last_error
    finally:
        release.set()
        for thread in page_probe_workers():
            thread.join(timeout=5)
    assert page_probe_workers() == []

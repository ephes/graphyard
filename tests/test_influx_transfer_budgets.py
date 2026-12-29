"""Synthetic transport regressions through the public query/write callers."""

import asyncio
from collections import Counter
from datetime import UTC, datetime, timedelta
import gzip
import json
import ssl

import httpx
import pytest

from graphyard import influx
from influx_deadline import ExchangeDeadline


REAL_CLIENT = httpx.AsyncClient

NOW = datetime(2026, 1, 1, tzinfo=UTC)
CSV = (
    b"#datatype,string,long,dateTime:RFC3339,double,string\n"
    b"#group,false,false,false,false,true\n#default,_result,,,,\n"
    b",result,table,_time,_value,metric\n,,0,2026-01-01T00:00:00Z,2,m\n"
)


class Stream(httpx.AsyncByteStream):
    def __init__(self, chunks, delay=0, deadline=None):
        self.chunks = chunks
        self.delay = delay
        self.deadline = deadline
        self.reads = 0
        self.closed = False

    async def __aiter__(self):
        for chunk in self.chunks:
            self.reads += 1
            if self.deadline:
                self.deadline.start()
            await asyncio.sleep(self.delay)
            yield chunk

    async def aclose(self):
        self.closed = True


@pytest.fixture(autouse=True)
def config(settings):
    settings.INFLUX_URL = "http://influx.local"
    settings.INFLUX_TOKEN = "synthetic"
    settings.INFLUX_ORG = "test"
    settings.INFLUX_BUCKET = "test"
    settings.INFLUX_API_MODE = "v2"


def install(monkeypatch, stream, status=200, encoding=None, header_deadline=None):
    requests = []
    real_client = REAL_CLIENT

    async def handle(request):
        requests.append(request)
        if header_deadline:
            header_deadline.start()
            await asyncio.sleep(10)
            requests.append("headers sent")
        return httpx.Response(
            status,
            stream=stream,
            headers={"Content-Encoding": encoding} if encoding else {},
        )

    monkeypatch.setattr(
        influx.httpx,
        "AsyncClient",
        lambda **kw: real_client(transport=httpx.MockTransport(handle), **kw),
    )
    return requests


def call(write):
    if write:
        return influx.write_points(
            [
                influx.MetricPoint(
                    ts=NOW,
                    metric="m",
                    value=2,
                    subject_type="host",
                    subject_id="test",
                    source_system="test",
                    collector_service="test",
                    collector_host="test",
                )
            ]
        )
    return influx.query_range("m", NOW, NOW + timedelta(seconds=1))


def test_requests_share_one_tls_context(monkeypatch):
    # Loading the CA bundle took a third of the time of a small ingest request.
    contexts = []
    install(monkeypatch, Stream([]), status=204)
    client = influx.httpx.AsyncClient
    monkeypatch.setattr(
        influx.httpx,
        "AsyncClient",
        lambda **kw: contexts.append(kw.get("verify")) or client(**kw),
    )
    assert call(True) == call(True) == 1
    first, second = contexts
    assert isinstance(first, ssl.SSLContext) and first is second
    assert first.verify_mode is ssl.CERT_REQUIRED and first.check_hostname


@pytest.mark.parametrize("write", [False, True])
@pytest.mark.parametrize("status", [200, 500, 404])
def test_decoded_limit_closes_early_and_never_replays(monkeypatch, write, status):
    monkeypatch.setattr(
        influx, "WRITE_MAX_BODY_BYTES" if write else "FLUX_QUERY_MAX_BODY_BYTES", 5
    )
    stream = Stream([b"123", b"456", b"never read"])
    requests = install(monkeypatch, stream, status)
    with pytest.raises(influx.InfluxTransferError, match="decoded byte limit") as err:
        call(write)
    assert stream.closed and stream.reads == 2 and len(requests) == 1
    if write:
        assert "acceptance uncertain; not retried" in str(err.value)


@pytest.mark.parametrize("write", [False, True])
def test_gzip_limit_counts_decoded_bytes(monkeypatch, write):
    monkeypatch.setattr(
        influx, "WRITE_MAX_BODY_BYTES" if write else "FLUX_QUERY_MAX_BODY_BYTES", 100
    )
    stream = Stream([gzip.compress(b"x" * 1000)])
    install(monkeypatch, stream, encoding="gzip")
    with pytest.raises(influx.InfluxTransferError, match="decoded byte limit"):
        call(write)
    assert stream.closed


@pytest.mark.parametrize("write", [False, True])
@pytest.mark.parametrize("status", [200, 500])
@pytest.mark.parametrize("headers", [False, True])
def test_whole_exchange_deadline(monkeypatch, write, status, headers):
    monkeypatch.setattr(
        influx,
        "WRITE_TOTAL_TIMEOUT_SECONDS" if write else "FLUX_QUERY_TOTAL_TIMEOUT_SECONDS",
        20,
    )
    deadline = ExchangeDeadline(monkeypatch)
    stream = Stream([b"x"] * 100, delay=0.02, deadline=deadline)
    requests = install(
        monkeypatch, stream, status, header_deadline=deadline if headers else None
    )
    with pytest.raises(influx.InfluxTransferError, match="total deadline"):
        call(write)
    assert deadline.delays == [20]
    # One request, cancelled before its headers or its body were complete.
    assert len(requests) == 1
    if not headers:
        assert stream.closed and stream.reads < 100


def test_valid_csv_and_204_write(monkeypatch):
    requests = install(monkeypatch, Stream([CSV]))
    assert call(False)[0].value == 2
    assert json.loads(requests[0].content)["dialect"]["annotations"] == [
        "datatype",
        "group",
        "default",
    ]
    install(monkeypatch, Stream([]), status=204)
    assert call(True) == 1


def test_bounded_404_falls_back_but_oversize_404_does_not(monkeypatch, settings):
    settings.INFLUX_API_MODE = "auto"
    install(monkeypatch, Stream([b"missing"]), status=404)
    fallback = []
    monkeypatch.setattr(
        influx, "_query_range_v3_sql", lambda *a, **kw: fallback.append(True) or []
    )
    assert call(False) == [] and fallback == [True]
    monkeypatch.setattr(influx, "FLUX_QUERY_MAX_BODY_BYTES", 1)
    install(monkeypatch, Stream([b"missing"]), status=404)
    with pytest.raises(influx.InfluxTransferError):
        call(False)
    assert fallback == [True]


def test_write_limit_diagnostic_is_bounded(monkeypatch):
    monkeypatch.setattr(influx, "WRITE_MAX_BODY_BYTES", 2048)
    install(monkeypatch, Stream([b"x" * 3000]), status=500)
    with pytest.raises(influx.InfluxTransferError) as err:
        call(True)
    assert len(str(err.value)) < 1200


@pytest.mark.parametrize("connected", [False, True])
def test_write_transport_error_distinguishes_unsent_from_uncertain(
    monkeypatch, connected
):
    from urllib3.exceptions import NewConnectionError, ProtocolError

    class Broken(Stream):
        async def __aiter__(self):
            yield b"diagnostic"
            raise httpx.ReadError("synthetic interrupted response")

    requests = []

    def handle(request):
        requests.append(request)
        if not connected:
            raise httpx.ConnectError("synthetic connection refused")
        return httpx.Response(200, stream=Broken([]))

    monkeypatch.setattr(
        influx.httpx,
        "AsyncClient",
        lambda **kw: REAL_CLIENT(transport=httpx.MockTransport(handle), **kw),
    )
    with pytest.raises(ProtocolError if connected else NewConnectionError) as err:
        call(True)
    assert len(requests) == 1
    assert ("acceptance uncertain" in str(err.value)) is connected
    assert "request not submitted" not in str(err.value)


def test_write_http_error_keeps_only_small_diagnostic(monkeypatch):
    from influxdb_client.rest import ApiException

    install(monkeypatch, Stream([b"x" * 5000]), status=500)
    with pytest.raises(ApiException) as err:
        call(True)
    assert len(err.value.body) == 1024


@pytest.mark.parametrize(
    "kind,expected",
    [
        ("dns", "NameResolutionError"),
        ("tls", "ApiException"),
        ("connect_timeout", "ConnectTimeoutError"),
    ],
)
@pytest.mark.parametrize("write", [False, True])
def test_public_transport_error_categories(monkeypatch, kind, expected, write):
    import socket
    import ssl

    def handle(request):
        if kind == "connect_timeout":
            raise httpx.ConnectTimeout("synthetic timeout")
        cause = (
            socket.gaierror(-2, "synthetic DNS")
            if kind == "dns"
            else ssl.SSLError("synthetic TLS")
        )
        raise httpx.ConnectError("synthetic connect") from cause

    monkeypatch.setattr(
        influx.httpx,
        "AsyncClient",
        lambda **kw: REAL_CLIENT(transport=httpx.MockTransport(handle), **kw),
    )
    with pytest.raises(Exception) as err:
        call(write)
    assert type(err.value).__name__ == expected
    assert "acceptance uncertain" not in str(err.value)
    if kind == "tls":
        assert err.value.status == 0
        assert "SSLError" in err.value.reason


@pytest.mark.django_db
def test_ingest_budget_failure_is_persistence_failure(client, monkeypatch):
    from django.urls import reverse
    from graphyard.models import IngestToken, PipelineHeartbeat

    monkeypatch.setattr("graphyard.views.timezone.now", lambda: NOW)
    credential = IngestToken(name="synthetic")
    credential.set_token("synthetic-credential")
    credential.save()
    monkeypatch.setattr(influx, "WRITE_MAX_BODY_BYTES", 5)
    requests = install(monkeypatch, Stream([b"too large"]))
    response = client.post(
        reverse("graphyard:metrics_ingest"),
        data=[
            {
                "ts": NOW.isoformat(),
                "host": "test",
                "metric": "m",
                "value": 2,
            }
        ],
        content_type="application/json",
        HTTP_AUTHORIZATION="Bearer " + "synthetic-credential",
    )
    assert response.status_code == 503
    assert response.json()["error"] == "Failed to persist metrics"
    assert (
        "acceptance uncertain"
        in PipelineHeartbeat.objects.get(name="metric_ingest").last_error
    )
    assert len(requests) == 1


def test_r102_flux_default_expansion_refused(monkeypatch):
    body = (
        "#datatype,string,long,string\n#group,false,false,false\n#default,,,"
        + "x" * 100_000
        + "\n,result,table,tag\n"
        + ",,0,\n" * 1000
    ).encode()
    install(monkeypatch, Stream([body]))
    with pytest.raises(influx.InfluxTransferError, match="expanded cell"):
        call(False)


@pytest.mark.parametrize("over_budget", [False, True])
def test_flux_admission_measures_labels_and_defaults_once_per_table(
    monkeypatch, over_budget
):
    measurements = Counter()
    reader = influx.csv.reader

    class MeasuredText(str):
        def encode(self, *args, **kwargs):
            measurements[self] += 1
            return super().encode(*args, **kwargs)

    def measured_reader(source):
        for row in reader(source):
            yield [MeasuredText(value) for value in row]

    monkeypatch.setattr(influx.csv, "reader", measured_reader)
    repeated_rows = 128
    body = (
        "#datatype,string,string\n#default,é,猫\n,clé,値\n"
        + ",,\n" * repeated_rows
        + "#datatype,string,string\n#default,é,é\n,clé,値\n,😀,\n"
    ).encode()
    # Two cells per row, four-byte and three-byte labels. The second table
    # overrides one default with a four-byte value and uses a two-byte default.
    limit = repeated_rows * (128 + 4 + 3 + 2 + 3) + (128 + 4 + 3 + 4 + 2)
    monkeypatch.setattr(influx, "_FLUX_MAX_EXPANDED_BYTES", limit - int(over_budget))
    if over_budget:
        with pytest.raises(influx.InfluxTransferError, match="expanded cell"):
            influx._admit_flux_csv(body)
    else:
        influx._admit_flux_csv(body)

    assert measurements == {"clé": 2, "値": 2, "é": 3, "猫": 1, "😀": 1}


def test_r102_successful_binary_write(monkeypatch):
    requests = install(monkeypatch, Stream([b"\xff\xfe"]))
    assert call(True) == 1
    assert len(requests) == 1


@pytest.mark.parametrize("values", ["1,99", "99,1"])
def test_r102_duplicate_decision_columns_refused(monkeypatch, values, capsys, caplog):
    body = (
        "#datatype,string,long,double,double\n#group,false,false,false,false\n"
        "#default,,,,\n,result,table,_value,_value\n,,0," + values + "\n"
    ).encode()
    install(monkeypatch, Stream([body]))
    with pytest.raises(
        influx.InfluxConfigurationError, match="duplicate column labels"
    ):
        call(False)
    assert "_value" not in capsys.readouterr().out
    assert "_value" not in caplog.text

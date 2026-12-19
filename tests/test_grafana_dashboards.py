from __future__ import annotations

import json
import re
from pathlib import Path

import pytest


GRAFANA_DASHBOARDS_ROOT = (
    Path(__file__).resolve().parents[1] / "deploy" / "grafana" / "dashboards"
)
DASHBOARD_PATHS = sorted(GRAFANA_DASHBOARDS_ROOT.glob("*/*.json"))


@pytest.mark.parametrize(
    "dashboard_path",
    DASHBOARD_PATHS,
    ids=lambda path: str(path.relative_to(GRAFANA_DASHBOARDS_ROOT)),
)
def test_provisioned_grafana_dashboards_are_valid_json(dashboard_path: Path) -> None:
    payload = json.loads(dashboard_path.read_text())

    assert payload["title"]
    assert payload["uid"]


def test_provisioned_grafana_dashboard_uids_are_unique() -> None:
    seen_uids: dict[str, Path] = {}

    for dashboard_path in DASHBOARD_PATHS:
        payload = json.loads(dashboard_path.read_text())
        uid = payload["uid"]

        assert uid not in seen_uids, (
            f"Duplicate Grafana dashboard uid {uid!r} in "
            f"{dashboard_path.relative_to(GRAFANA_DASHBOARDS_ROOT)} and "
            f"{seen_uids[uid].relative_to(GRAFANA_DASHBOARDS_ROOT)}"
        )
        seen_uids[uid] = dashboard_path


def test_overview_links_preserve_time_on_round_trip() -> None:
    dashboards = {}
    for path in DASHBOARD_PATHS:
        dashboard = json.loads(path.read_text())
        dashboards[dashboard["uid"]] = dashboard

    links = dashboards["graphyard-home"]["links"]
    assert links
    for link in links:
        url = link["url"]
        assert link["type"] == "link" and url.startswith("/d/"), url
        uid = url.split("/")[2]
        assert link.get("keepTime") is True, f"Overview link to {uid} loses time range"
        if uid == "logyard-home":
            continue  # Logyard provisions its dashboard separately.

        assert uid in dashboards, f"Missing provisioned dashboard UID: {uid}"
        assert any(
            back.get("type") == "link"
            and back.get("url", "").split("/")[:3] == ["", "d", "graphyard-home"]
            and back.get("keepTime") is True
            for back in dashboards[uid].get("links", [])
        ), f"{uid} needs a link to the overview that preserves the time range"


@pytest.mark.parametrize(
    ("dashboard_name", "dashboard_title", "subject_id", "extra_metrics"),
    [
        (
            "graphyard-macmini-infrastructure.json",
            "Macmini",
            "macmini",
            ("host.temperature_celsius", "host.fan_rpm"),
        ),
        (
            "graphyard-fractal-infrastructure.json",
            "Fractal",
            "fractal",
            (
                "host.temperature_celsius",
                "host.fan_rpm",
                "host.storage_filesystem_used_ratio",
                "host.storage_pool_used_ratio",
            ),
        ),
        (
            "graphyard-staging-infrastructure.json",
            "Staging",
            "staging",
            (),
        ),
        (
            "graphyard-production-infrastructure.json",
            "Production",
            "production",
            (),
        ),
        (
            "graphyard-marina-infrastructure.json",
            "Marina",
            "marina",
            (),
        ),
    ],
)
def test_host_dashboards_are_host_pinned_and_cover_device_metrics(
    dashboard_name: str,
    dashboard_title: str,
    subject_id: str,
    extra_metrics: tuple[str, ...],
) -> None:
    dashboard_path = GRAFANA_DASHBOARDS_ROOT / "host-infrastructure" / dashboard_name
    payload = json.loads(dashboard_path.read_text())

    queries = [
        target["query"]
        for panel in payload["panels"]
        for target in panel.get("targets", [])
        if "query" in target
    ]
    combined = "\n".join(queries)
    filesystem_panel = next(
        panel for panel in payload["panels"] if panel["title"] == "Filesystem Used"
    )
    latest_filesystem_panel = next(
        panel
        for panel in payload["panels"]
        if panel["title"] == "Latest Filesystem Values"
    )

    assert payload["title"] == dashboard_title
    assert "\"subject_type\" = 'host'" in combined
    assert f"\"subject_id\" = '{subject_id}'" in combined
    assert "host.cpu_seconds_total" in combined
    assert "host.load1" in combined
    assert "host.disk_read_bytes_total" in combined
    assert "host.disk_written_bytes_total" in combined
    assert "host.network_receive_bytes_total" in combined
    assert "host.network_transmit_bytes_total" in combined
    assert "host.filesystem_used_ratio" in combined
    assert subject_id in filesystem_panel.get("description", "")
    assert latest_filesystem_panel["fieldConfig"]["defaults"]["unit"] == "percentunit"
    for metric_name in extra_metrics:
        assert metric_name in combined


@pytest.mark.parametrize(
    ("dashboard_name", "dashboard_title", "subject_id"),
    [
        (
            "graphyard-fritz-box-7590-ax.json",
            "FRITZ!Box 7590 AX",
            "fritz_box_7590_ax",
        ),
        (
            "graphyard-usw-pro-xg-8-poe.json",
            "USW Pro XG 8 PoE",
            "usw_pro_xg_8_poe",
        ),
    ],
)
def test_network_device_dashboards_are_subject_pinned(
    dashboard_name: str, dashboard_title: str, subject_id: str
) -> None:
    dashboard_path = GRAFANA_DASHBOARDS_ROOT / "device-network" / dashboard_name
    payload = json.loads(dashboard_path.read_text())

    queries = [
        target["query"]
        for panel in payload["panels"]
        for target in panel.get("targets", [])
        if "query" in target
    ]
    combined = "\n".join(queries)

    assert payload["title"] == dashboard_title
    assert "\"subject_type\" = 'network_device'" in combined
    assert f"\"subject_id\" = '{subject_id}'" in combined
    assert "network_device.network_receive_bytes_per_second" in combined
    assert "network_device.network_transmit_bytes_per_second" in combined
    assert "\"device_class\" = 'temperature'" in combined


def _all_panels(panels: list[dict]) -> list[dict]:
    """Top-level panels plus the panels inside collapsed rows."""

    result = []
    for panel in panels:
        result.append(panel)
        result.extend(panel.get("panels", []))
    return result


def test_room_climate_dashboard_is_environment_sensor_only() -> None:
    dashboard_path = (
        GRAFANA_DASHBOARDS_ROOT / "room-climate" / "graphyard-room-climate.json"
    )
    payload = json.loads(dashboard_path.read_text())

    panels = _all_panels(payload["panels"])
    queries = [
        target["query"]
        for panel in panels
        for target in panel.get("targets", [])
        if "query" in target
    ]
    flux = [query for query in queries if "from(bucket:" in query]
    influxql = [query for query in queries if "from(bucket:" not in query]
    variable_names = [item["name"] for item in payload["templating"]["list"]]

    assert payload["title"] == "Graphyard Room Climate"
    assert variable_names == [
        "room",
        "outdoor_room",
        "collector_host",
        "source_system",
        "subject_id",
    ]
    # Every Flux query stays on Home Assistant room climate points.
    assert flux
    for query in flux + [payload["templating"]["list"][0]["query"]]:
        assert 'r.subject_type == "environment_sensor"' in query
        assert 'r.source_system == "homeassistant"' in query
    combined = "\n".join(flux)
    assert 'r.device_class == "temperature"' in combined
    assert 'r.device_class == "humidity"' in combined
    assert 'r.measurement_kind == "valve_position"' in combined
    assert 'r.measurement_kind == "setpoint"' in combined
    # Series stay keyed by entity_id; names and rooms come from the latest point.
    assert 'm: meta}, on: ["entity_id"])' in combined
    assert 'group(columns: ["entity_id", "name"])' in combined
    # One repeated row per room.
    rows = [panel for panel in payload["panels"] if panel["type"] == "row"]
    assert any(row.get("repeat") == "room" for row in rows)
    # The raw InfluxQL panels stay, collapsed at the bottom.
    assert rows[-1]["collapsed"] is True
    raw = "\n".join(influxql)
    assert "\"subject_type\" = 'environment_sensor'" in raw
    assert "\"device_class\" = 'temperature'" in raw
    assert "\"device_class\" = 'humidity'" in raw
    flux_uid = {
        panel["datasource"]["uid"]
        for panel in panels
        if panel.get("targets") and "from(bucket:" in panel["targets"][0]["query"]
    }
    assert flux_uid == {"graphyard-influxdb-flux"}


def test_room_climate_selector_windows_keep_one_schema_before_join() -> None:
    """A selector window (last, first, min, max) keeps every column of the chosen row
    (climate_attribute, source_entity_id, ...), so its tables differ and
    InfluxDB 2.7's join() panics ("index out of range") unless the input is
    reduced to one schema first. 2026-12-19: every Temperatur panel failed."""

    dashboard_path = (
        GRAFANA_DASHBOARDS_ROOT / "room-climate" / "graphyard-room-climate.json"
    )
    payload = json.loads(dashboard_path.read_text())
    queries = [
        target["query"]
        for panel in _all_panels(payload["panels"])
        for target in panel.get("targets", [])
        if "from(bucket:" in target.get("query", "")
    ]

    selector_joins = 0
    for query in queries:
        for match in re.finditer(
            r"aggregateWindow\([^)]*fn: (last|first|min|max)\b[^)]*\)", query
        ):
            rest = query[match.end() :]
            assert rest.startswith(
                '\n    |> keep(columns: ["_time", "_value", "entity_id"]), m: meta}'
            ), query
            selector_joins += 1
    # Setpoints (Temperatur) and valve positions (Ventilstellung).
    assert selector_joins == 2


def test_flux_datasource_is_provisioned_with_the_env_token() -> None:
    text = (
        GRAFANA_DASHBOARDS_ROOT.parent
        / "provisioning"
        / "datasources"
        / "graphyard.yaml"
    ).read_text()

    assert "uid: graphyard-influxdb-flux" in text
    assert "version: Flux" in text
    assert "token: ${GRAPHYARD_INFLUX_FLUX_TOKEN}" in text


def test_http_page_probes_dashboard_is_service_probe_only() -> None:
    dashboard_path = (
        GRAFANA_DASHBOARDS_ROOT / "service-http" / "graphyard-http-page-probes.json"
    )
    payload = json.loads(dashboard_path.read_text())

    queries = [
        target["query"]
        for panel in payload["panels"]
        for target in panel.get("targets", [])
        if "query" in target
    ]
    combined = "\n".join(queries)
    variable_names = [item["name"] for item in payload["templating"]["list"]]

    assert payload["title"] == "Graphyard HTTP Page Probes"
    assert "\"subject_type\" = 'service'" in combined
    assert "\"source_system\" = 'http_probe'" in combined
    assert "service.http_page_ttfb_seconds" in combined
    assert "service.http_page_total_seconds" in combined
    assert (
        "service\\.http_page_(ttfb_seconds|total_seconds|status_code|success|redirect_count)"
        in combined
    )
    assert "wersdoerfer_homepage" in combined
    assert "wersdoerfer_blog" in combined
    assert "wersdoerfer_weeknotes_2025_11_03" in combined
    assert "python_podcast_show" in combined
    assert "python_podcast_data_science" in combined
    assert "marina_adler_homepage" in combined
    assert variable_names == ["collector_host", "source_instance"]

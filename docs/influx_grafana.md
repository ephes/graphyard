# InfluxDB and Grafana Integration Notes

## Current Implementation Baseline

Graphyard writes points to one measurement (`INFLUX_MEASUREMENT`, default `graphyard_metrics`) in one bucket (`INFLUX_BUCKET`, default `graphyard`).

Stored point shape:

- Tags:
  - Canonical: `metric`, `subject_type`, `subject_id`, `source_system`, `source_instance`, `collector_service`, `collector_host`
  - Optional canonical: `source_entity_id`
  - Compatibility: `host` (host subjects only), optional `service`
  - Additional low-cardinality custom tags
- Field: `value` (float)
- Timestamp: UTC

## InfluxDB API Mode

Graphyard runtime supports both InfluxDB v2 and v3 query paths:

- `INFLUX_API_MODE=auto` (default):
  - tries Flux/v2-style query path first
  - falls back to SQL/v3-style query path when needed
- `INFLUX_API_MODE=v2`:
  - force Flux query mode
- `INFLUX_API_MODE=v3`:
  - force SQL query mode

For normal development, keep `INFLUX_API_MODE=auto`.
For production on the current InfluxDB v2 baseline, set `INFLUX_API_MODE=v2`.

### Query strings and logs

Flux queries treat configured names, buckets and tag filters as string literals,
including `${...}` text. Escaping follows the
[Flux string specification](https://docs.influxdata.com/flux/v0/spec/lexical-elements/).
The ingest normalization rejection record escapes metric names using at most
256 source characters before formatting, so newlines cannot forge log lines.
Error details in that record use at most 512 source characters before formatting.

## Grafana Provisioning and Compatibility

Graphyard includes Grafana provisioning:

- datasources: `Graphyard InfluxDB` (InfluxQL, uid `graphyard-influxdb`) and
  `Graphyard InfluxDB (Flux)` (uid `graphyard-influxdb-flux`, read-only token
  from `GRAPHYARD_INFLUX_FLUX_TOKEN`, which the ops deploy writes on the host)
- dashboard folders are derived from `deploy/grafana/dashboards/` filesystem paths
- default home dashboard: `Graphyard Overview` (uid `graphyard-home`)
- The dashboard header links from Graphyard Overview to local detail dashboards
  and their return links carry the selected time range (the plain links in the
  Overview's Scope and Navigation text panel do not). Logyard Overview is
  provisioned separately.
- folder names are the directory names:
  - `overview`
  - `host-infrastructure`
  - `room-climate`
  - `device-network`
  - `service-http`
- domain dashboards:
  - `Fractal`
  - `Macmini`
  - `Marina`
  - `Production`
  - `Staging`
  - `Studio`
  - `FRITZ!Box 7590 AX`
  - `USW Pro XG 8 PoE`
  - `Graphyard Room Climate`
  - `Graphyard HTTP Page Probes`

Important compatibility note:

- Provisioned dashboard queries are InfluxQL, except Room Climate, which
  uses Flux to join the latest Home Assistant metadata onto each series.
- InfluxDB 2 serves the InfluxQL datasource only with a v1-compatible read
  authorization and a database/retention-policy (DBRP) mapping to the v2
  bucket; the Flux datasource needs a separate read token. Django's v2 token
  configures neither (local setup: [Local InfluxDB 2 bootstrap](#local-influxdb-2-bootstrap)).
- If you standardize on InfluxDB v3, you need a different Grafana datasource/query setup (Flight SQL datasource and SQL-based panels).
- The provisioned datasource URL is intentionally `http://graphyard-influxdb:8086`.
  Grafana must be able to resolve that hostname from inside its container:
  local Procfile dev uses `--add-host=graphyard-influxdb:host-gateway`,
  and production should attach Grafana and InfluxDB to a shared Docker network.

### Dashboard Query Alignment (2026-03-11)

- Host dashboards are host-specific and host-only (`subject_type='host'`).
- Host dashboard CPU usage is derived from non-idle
  `host.cpu_seconds_total` counters.
- Host dashboards use `host.load1` for 1-minute system load.
- Host dashboard disk throughput is derived from
  `host.disk_read_bytes_total` / `host.disk_written_bytes_total`
  and filters loop/partition/md/dm device series to reduce double counting.
- Host dashboard network traffic is derived from
  `host.network_receive_bytes_total` / `host.network_transmit_bytes_total`
  and filters `docker0`, `lo`, and `tailscale0`.
- Fractal and Macmini host dashboards also include host-local thermal metrics
  from `fractal_thermal_endpoint` / `macmini_thermal_endpoint`.
- Fractal additionally includes the logical storage view from
  `host.storage_filesystem_used_ratio` and `host.storage_pool_used_ratio`.
- Network-device dashboards are device-specific and use
  `subject_type='network_device'`.
- Network-device traffic uses canonical
  `network_device.network_receive_bytes_per_second` /
  `network_device.network_transmit_bytes_per_second`.
- Network-device temperatures are pinned by `subject_id` and grouped by
  `entity_id`.
- Room Climate dashboard queries are room-sensor-only
  (`subject_type='environment_sensor'`, `source_system='homeassistant'`).
  Rooms are the Home Assistant areas (`area` tag from the env scan's
  `include_entity_metadata`; no area: "Ohne Raum"). Every Flux query keys
  series by `entity_id` and joins the entity's latest `friendly_name` and
  `area` within the time range, so a rename or a new area changes the legend
  and the room of the whole curve instead of splitting it. Points carry Home
  Assistant's `last_updated`, and an area change does not touch it: until the
  entity's next state change the old and new area share that timestamp, so
  the room may still show the old area for a while (a rename changes the
  state attributes and with it `last_updated`). Points written before the
  tags existed never win such a tie. Queries map every row to one schema
  before `sort()`: Grafana's Flux reader panics on sorted tables whose
  columns differ (old points have no `area`/`friendly_name`). Selector windows
  (`aggregateWindow(fn: last)` for setpoints and valve positions) keep every
  column of the chosen row (`climate_attribute`, `source_entity_id`, ...), so
  they `keep()` only `_time`, `_value` and `entity_id` before `join()`:
  InfluxDB 2.7's `join()` panics on tables whose columns differ ("index out of
  range", the red triangle on every Temperatur panel until 2026-12-19). The `room` options follow
  the selected time range. Layout: an
  overview (current temperature per room from room sensors, else thermostats;
  the outdoor area from the hidden constant `outdoor_room`, default `Balkon`;
  humidity per room), one row per room repeated over the multi-select
  variable `room` (temperature with the setpoint dashed, valve position,
  humidity), and the raw InfluxQL panels per `entity_id` in a collapsed row.
  Temperature and humidity select by `device_class`; valves by
  `measurement_kind='valve_position'` (a `metric_mapping` tag), setpoints by
  `measurement_kind='setpoint'` (env scan `climate_attributes`).
  Where the history starts (checked 2026-12-19 against Home Assistant's
  long-term statistics, which match): setpoints and valve positions since
  2026-11-24; the thermostats' own temperatures since 2026-11-10 or, for the
  entities renamed then, 2026-11-24 (the Aqara W600 in the Esszimmer has no
  valve position entity, the Flur no thermostat); the Esszimmer,
  Flur and Küche sensors since 2026-12-02 (the Esszimmer sensor is the former
  Wohnzimmer T1, whose earlier values stay under `sensor.wohnzimmer_sensor_*`
  and the Wohnzimmer; Home Assistant moved its statistics with the rename, so
  they are not Esszimmer history). The Kinderzimmer sensor reported only
  sporadically from late September to 2026-11-14 and not at all until
  2026-11-23; Home Assistant has the same gaps, so there is nothing to backfill.
  The recorder keeps states for 10 days.
- HTTP Page Probes dashboard queries are service-only (`subject_type='service'`) and scoped to the `service.http_page_*` metric family from `source_system='http_probe'`.
- Host filesystem panels use mountpoint-only legends:
  `${__field.labels.mountpoint}`.
- Device traffic panels use traffic-scope legends:
  `${__field.name}: ${__field.labels.traffic_scope}`.
- Dashboard refresh defaults follow collector cadence.
- Datasource UID remains `graphyard-influxdb` for provisioning stability.
- Provisioning keeps obsolete-file cleanup enabled (`disableDeletion: false`), so dashboards/folders removed from `deploy/grafana/dashboards/` are deleted on the next Grafana provisioning refresh.

## Local Development (`just dev`)

`just dev` starts a Procfile stack:

1. `django` (web/API)
2. `agent` (long-running collector + evaluator)
3. `influxdb` (`influxd` or `influxdb3`, data under `.dev/`)
4. `grafana` (Docker, `http://127.0.0.1:3000`)

Defaults for local Grafana login in this stack:

- username: `admin`
- password: `admin`

The launcher never removes an existing `graphyard-grafana` container. Docker
refuses the name conflict; inspect the reported ID before manually stopping or
removing your own instance. `--rm` cleans up the container started by the launcher
on exit, while `.dev/grafana` persists. The fixed name and loopback port permit
one local stack at a time across checkouts. See README for cleanup details.

### Local InfluxDB 2 bootstrap

InfluxDB 2 provides `influxd`. On macOS, Homebrew's `influxdb` formula is
InfluxDB 3 (`influxdb3`); install the keg-only v2 server and the v2 CLI and
put the server first on `PATH` in every shell that starts the stack:

```bash
brew install influxdb@2 influxdb-cli
export PATH="$(brew --prefix influxdb@2)/bin:$PATH"
```

The Procfile starts `influxd` with its default listener `:8086` on all
interfaces (the Grafana container reaches it through `host-gateway`). The
Grafana credentials below are published in this repository, so create them
only on a machine whose host firewall blocks incoming connections to port 8086
from other hosts (on macOS the application firewall for `influxd`), and keep
that block in place whenever this InfluxDB runs. Connections from the local
Grafana container still arrive through Docker's host gateway.

Run these steps only against a local development instance. Start just InfluxDB
first with `uvx honcho start influxdb` from the repo root (the Procfile prefers
`influxd` when both v2 and v3 are installed). Complete one-time setup at
`http://127.0.0.1:8086` with organization `graphyard` and bucket `graphyard`.
Install the separate `influx` v2 CLI if necessary; the server binary `influxd`
does not include it. Stop this InfluxDB process before later running `just dev`.

Copy the setup token and these values into `src/django/.env` for Django:

```dotenv
INFLUX_URL=http://127.0.0.1:8086
INFLUX_TOKEN=<local-v2-token>
INFLUX_ORG=graphyard
INFLUX_BUCKET=graphyard
INFLUX_MEASUREMENT=graphyard_metrics
INFLUX_API_MODE=v2
```

The setup token has administrative privileges; a bucket-scoped read/write token
can replace it in Django after bootstrap. Grafana has a separate read-only
identity. The launcher passes `GRAPHYARD_INFLUX_DB=graphyard`,
`GRAPHYARD_INFLUX_USER=dev` and `GRAPHYARD_INFLUX_PASSWORD=graphyard-dev` to
Grafana; it does not read Django's `.env`. These are local development credentials
only. The old `dev` password is too short for InfluxDB 2.

While the local server is running, prepare the mapping and v1 read credentials.
In a terminal, export the setup token as `INFLUX_TOKEN` (do not commit it), then:

```bash
export INFLUX_HOST=http://127.0.0.1:8086
export INFLUX_ORG=graphyard
GRAPHYARD_BUCKET_ID="$(influx bucket list --name graphyard --json \
  | uv run python -c 'import json,sys; print(json.load(sys.stdin)[0]["id"])')" \
  && test -n "$GRAPHYARD_BUCKET_ID" && export GRAPHYARD_BUCKET_ID
influx v1 dbrp create --db graphyard --rp autogen \
  --bucket-id "$GRAPHYARD_BUCKET_ID" --default
influx v1 auth create --username dev --password graphyard-dev \
  --read-bucket "$GRAPHYARD_BUCKET_ID"
```

These are one-time create commands, not reconciliation. For an existing setup,
inspect `influx v1 dbrp list` and `influx v1 auth list` first; confirm the mapping
is default for database `graphyard` and the `dev` authorization reads that exact
bucket. To repair an existing dev password, use
`influx v1 auth set-password --username dev --password graphyard-dev`.
See the upstream [DBRP](https://docs.influxdata.com/influxdb/v2/reference/cli/influx/v1/dbrp/create/)
and [v1 authorization](https://docs.influxdata.com/influxdb/v2/reference/cli/influx/v1/auth/create/)
command references. The `autogen` default matters because panel queries do not
supply a retention policy.

The Flux datasource `Graphyard InfluxDB (Flux)` (Room Climate) does not use
the v1 login. Create a local read-only token for the same bucket and export it
in the shell that later runs `just dev`:

```bash
GRAPHYARD_INFLUX_FLUX_TOKEN="$(influx auth create \
  --description graphyard-local-grafana-flux \
  --read-bucket "$GRAPHYARD_BUCKET_ID" --json \
  | uv run python -c 'import json,sys; print(json.load(sys.stdin)["token"])')" \
  && test -n "$GRAPHYARD_INFLUX_FLUX_TOKEN" && export GRAPHYARD_INFLUX_FLUX_TOKEN
```

The launcher passes only the variable name to `docker run`
(`-e GRAPHYARD_INFLUX_FLUX_TOKEN`); Docker copies the value from the
environment, so the token never appears in the process list. The value is
available only now: InfluxDB 2 can store tokens hashed, and then
`influx auth list` cannot show it again. To use it in later shells, save it
when you create it (password manager or an uncommitted file outside the
repository); if it is lost, delete the authorization
(`influx auth delete --id <id>` from `influx auth list`) and create a new one.
Without the variable the Flux datasource exists but cannot query.

Validate both identities before claiming dashboard readiness. From the repo root,
write one synthetic point using Django's configured v2 writer (no application
DB rows are needed):

```bash
uv run python src/django/manage.py shell <<'PYTHON'
from django.utils import timezone
from graphyard.influx import MetricPoint, write_points
assert write_points([MetricPoint(
    ts=timezone.now(), metric="local.bootstrap", value=1.0,
    subject_type="host", subject_id="local_bootstrap", source_system="manual",
    collector_service="bootstrap", collector_host="local_bootstrap",
)]) == 1
PYTHON
```

Then query through the same InfluxQL username/password/database that Grafana uses:

```bash
curl --fail-with-body --silent --show-error --user dev:graphyard-dev \
  --request POST http://127.0.0.1:8086/query \
  --data-urlencode 'db=graphyard' \
  --data-urlencode 'q=SELECT "value" FROM "graphyard_metrics" WHERE "metric" = '\''local.bootstrap'\'' AND time > now() - 5m ORDER BY time DESC LIMIT 1' \
  | uv run python -c 'import json,sys; r=json.load(sys.stdin)["results"]; assert all("error" not in x for x in r), r; assert r[0]["series"][0]["values"][0][1] == 1, r; print("InfluxQL read OK")'
```

Then read the same point with the Flux token, as the Flux datasource does
(`printf` is a shell builtin, so the token stays out of the process list):

```bash
printf 'header = "Authorization: Token %s"\n' "$GRAPHYARD_INFLUX_FLUX_TOKEN" \
  | curl --fail-with-body --silent --show-error --config - \
    --header 'Content-Type: application/vnd.flux' --header 'Accept: application/csv' \
    --request POST 'http://127.0.0.1:8086/api/v2/query?org=graphyard' \
    --data 'from(bucket: "graphyard") |> range(start: -5m) |> filter(fn: (r) => r._measurement == "graphyard_metrics" and r._field == "value" and r.metric == "local.bootstrap") |> last()' \
  | uv run python -c 'import csv,sys; rows=list(csv.reader(l for l in sys.stdin if l.strip() and not l.startswith("#"))); assert not any("error" in r[:3] for r in rows), rows; data=[dict(zip(rows[0], r)) for r in rows[1:]]; assert any(d.get("metric") == "local.bootstrap" and d.get("_value") in ("1", "1.0") for d in data), rows; print("Flux read OK")'
```

Require `InfluxQL read OK` and `Flux read OK`: a 200 response alone can contain
an InfluxQL error, and an empty series does not prove the writer works. A
missing `Flux read OK` with a working InfluxQL read points at an empty or
wrong `GRAPHYARD_INFLUX_FLUX_TOKEN`. This check reads the shell variable, but
Docker only receives an exported one: before `just dev`, in the same shell,
`printenv GRAPHYARD_INFLUX_FLUX_TOKEN >/dev/null && echo "Flux token exported"`
must print its message, else only Grafana's Flux datasource fails. A 401 means the read
credentials are missing/wrong; a database/retention-policy error or missing data
calls for checking the DBRP mapping and Django bucket/measurement.

Stop the standalone InfluxDB process and run `just dev`. Grafana's provisioned
URL is `http://graphyard-influxdb:8086`; Docker's `host-gateway` alias must reach
the host InfluxDB listener. If the preceding host query succeeds but Grafana
cannot connect, check that container-to-host path and listener/firewall settings.
Once the stack is up, rerun the write step above (both queries look back only
five minutes, and the first Grafana start can take longer while Docker pulls
the image). Then, in Grafana Explore, select `Graphyard InfluxDB` and run the
same synthetic SELECT, and `Graphyard InfluxDB (Flux)` with the Flux query
above, to validate the container path for both datasources. Real dashboard panels additionally need the
corresponding collector metrics and tags; the smoke point does not populate them.

### Local InfluxDB 3 path

The Procfile's `influxdb3 --without-auth` path is separate: use
`INFLUX_API_MODE=auto` (or `v3`) and the example bucket/database for Django.
Do not run the v2 setup/DBRP/auth commands against it. This repository's
provisioned Grafana datasources and panels use InfluxQL and Flux (InfluxDB 3
has no Flux); no ready-to-use v3 Grafana configuration is supplied. Configure a compatible datasource and adapt
panels separately before expecting dashboard data.

## Home Assistant Metrics Shape

Home Assistant collection specs normalize values into standard Graphyard metric points.

Typical conventions:

- metric name prefix: `ha.`
- subject mapping from `config.subject_mapping` resolves canonical `subject_type`/`subject_id`
- temperature/humidity series may include tags like `entity_id`, `device_class`, `unit`, `friendly_name`
- optional `config.metric_mapping.rules` can rewrite selected HA entity IDs to canonical metric names and scaled values (for example FRITZ!Box throughput into bytes/s)

The env-scan collector spec fetches `/api/states` once per run and extracts all matching sensors in one pass.

UniFi device traffic specs log in to the local controller and emit canonical
`network_device.network_receive_bytes_per_second` /
`network_device.network_transmit_bytes_per_second` metrics with tags such as
`traffic_direction`, `traffic_scope`, `port_idx`, and `port_name`.
The default `auth_mode=auto` tries the classic Network Application path
(`POST /api/login`, then `/api/s/<site>/stat/device`) and falls back to the
UniFi OS path (`POST /api/auth/login`, then
`/proxy/network/api/s/<site>/stat/device`). Collector failures retain bounded error categories in `last_error` (login/device
refusals are `ValueError`); remote response bodies and credential-bearing URLs
are omitted. See README's collector diagnostics contract.

HTTP page probe specs fetch public pages with `GET` from the Graphyard agent host
and emit bounded service-subject metrics:

- `service.http_page_ttfb_seconds`
- `service.http_page_total_seconds`
- `service.http_page_status_code`
- `service.http_page_success`
- `service.http_page_redirect_count`

Recommended modeling:

- `subject_type=service`
- stable page-level `subject_id`
- `source_system=http_probe`
- `source_instance=public_web`
- `collector_service=graphyard-agent`
- `collector_host=<probe host>` (currently `macmini` in production-style usage)
- `source_entity_id=<configured URL without userinfo, query or fragment>`; a URL with
  query parameters needs an explicit, stable, nonsecret `source_entity_id` in the spec

Current implementation scope for this collector:

- method: `GET`
- cadence: operator-configured per spec (the initial recommended scope is `300s`)
- TTFB semantics: measured to response headers; when redirects are followed, redirect time is included
- success semantics: final `2xx`/`3xx` response => `success=1`, otherwise `success=0`
- transport failure semantics: `status_code=0`, `success=0`, collector run remains a warning, not a crash

## Retention and Downsampling

Current production policy on `macmini`:

- bucket: `graphyard`
- retention: `180d`
- enforcement: applied in place by the ops-deploy service `services/graphyard`
  (`graphyard_core` deploy from ops-control, `Influx.retention_apply` and
  `bucket_retention`) via `influx bucket list/update` inside the
  `graphyard-influxdb` container
- downsampling: not enabled

Why this is the current baseline:

- live production volume on `2026-03-09` was about `1.63M` points/day
- the active write model is still one raw Influx bucket queried directly by the
  provisioned Grafana dashboards
- adding rollup buckets/tasks now would increase operator and query complexity
  without solving an observed production problem

Operational consequence:

- Grafana dashboards and ad hoc queries only retain raw history for the last
  180 days
- older raw points age out automatically
- if operators later need multi-year history, revisit this with explicit rollup
  buckets and matching dashboard/query changes instead of silently changing the
  current raw bucket contract

## Backup and Restore

Include both in backups:

- Django SQLite DB (`src/django/db.sqlite3` in this repo layout; production path may differ)
- InfluxDB data directory or export/backup artifacts

Production note:

- in the `ws-ops-misc` workspace, the operator path is the Echoport service-owned runner
  for `graphyard-backup`
- current production scope intentionally excludes Grafana DB state
- if Grafana datasource/admin reconciliation is needed after restore, rerun the
  auth part of the ops-deploy service `services/graphyard` from `ops-control`
  (`just deploy-one graphyard_auth_bootstrap`)

When Graphyard is operated from the `ws-ops-misc` workspace, the intended
production path is Echoport-triggered backup/restore, not ad hoc `just`
commands or standalone backup scripts. Any Graphyard-specific backup automation should
feed the Echoport/FastDeploy runner flow.

Restore order:

1. Restore InfluxDB data
2. Restore SQLite DB
3. Restart `graphyard-web.service`
4. Restart `graphyard-agent.service` (or run `manage.py start_agent --run-once` for a one-shot validation pass)
5. Verify `GET /v1/health` reports expected pipeline status

## Transfer limits

Python and Rust bound each Flux query exchange to 30 seconds and 10 MiB of
decoded response data, including error bodies. Each write exchange has a
30-second deadline and a 64 KiB decoded response cap; error diagnostics
retain at most 1 KiB. These fixed limits also apply when `INFLUX_TIMEOUT_MS=0`
disables the inactivity timeout. The deadline covers connect, upload, headers
and body reads. Clients close over-budget responses and do not retry writes:
InfluxDB may already have accepted a batch, so check the stored data before a
manual retry. Pre-request configuration failures are reported separately.

Auto mode falls back to SQL only after a complete, within-budget Flux 404.
An oversized, truncated or timed-out 404 is a query failure. Condition evaluation
continues to report a failed query safely and preserves the last known value.
Python uses httpx streaming with the Influx library's annotated CSV parser and
point serializer; Rust uses reqwest streaming. Both retain existing request
payloads and authentication. Successful transfers are not logged;
the Rust agent logs one line per failed HTTP response.

Before parsing Flux tables, Python caps the expanded result at 100,000 records,
500,000 cells and 16 MiB. Each cell counts 64 bytes plus the UTF-8 size of its
label and value, including a default substituted for an empty or missing value.
The admission check measures column labels and defaults once per table and
charges their bytes for every applicable cell.

Python normalizes query bounds to UTC and interprets naive bounds as UTC.
Rust takes UTC bounds directly. Both clients require the start to precede the
stop before selecting an InfluxDB transport. Returned samples must match the
requested metric and dimensions and fall at or after the start and strictly
before the stop.

# Graphyard

Graphyard is a Django-based metrics platform MVP.

It ingests metrics into InfluxDB with canonical subject/source/collector dimensions, evaluates derived conditions for Nyxmon polling, and provides a small host/service index with Grafana links.

The logged-in start page (`/`) also shows the operator view behind Nyxmon's
alert on the `/v1/conditions` summary: a Pipelines card with the heartbeat state
of `metric_ingest`, `metric_collectors` and `condition_evaluator`, and a
Conditions card with the enabled conditions, most severe first (critical,
warning, then the rest, each by name), capped at 200 rows with "Showing N of M".
Each row shows status, last value, the age of the last evaluation, the message
and a link to `/v1/conditions/<id>`. When the condition evaluator heartbeat is
warning or critical, a banner marks every condition status as possibly stale.
The page reads hosts, services, conditions, heartbeats and collector results in one database
snapshot, like `/v1/health`; on SQLite the configured `BEGIN IMMEDIATE`
briefly reserves the writer for those reads, so the page waits for a running
ingest commit. The JSON APIs are unchanged.

## Software inventory pilot

See [push inventory](docs/inventory.md) for host-bound reporting, private inventory
views and rollout prerequisites. Inventory admission and credential rotation
serialize on the same registered host row; simultaneous snapshot retries preserve
one immutable report, with SQLite contention returned as retryable HTTP 503.
Host latest and category pointers order reports by observation time, receive time,
then row ID; failed categories keep their last successful evidence. Fleet summaries
batch timestamps, category statuses, item counts and gaps in the database.
Per-host detail and export views read full reports. The application page reads
compact host summary evidence and the applications payload. The version page
reads reports referenced by the applications and packages categories.
Inventory summary, detail and version views each capture evidence in a short
database snapshot. Host detail and application pages read the host's warning
policy in that snapshot too, so a page never pairs a newer report with older
warning settings.
Monitoring status reads the fleet and release-source health in the same snapshot.
Attention totals and responses are built after the snapshot closes.
Application pages also capture one response-entry clock for host/application
freshness and every software-health projection, including threshold crossings
and wall-clock rollback.
SQLite's configured `BEGIN IMMEDIATE` briefly reserves the database writer during
these reads; competing ingests may need their existing retry on HTTP 503.
PostgreSQL readers own an outer repeatable-read transaction; do not wrap these
projection functions in an application transaction. This pilot does not make remote logins or install
producer schedules.

Cached public releases belong to the exact configured source definition,
including comparison targets. Definition changes and source reactivation clear
prior success before the next lookup;
older in-flight results cannot publish after a newer registry refresh, including
removal and A → B → A changes. Registry generations order publications even
when the wall clock moves backwards; timestamps govern freshness and display.
Unpublishable results make the refresh incomplete. Public release JSON rejects
duplicate object members and nonstandard numeric literals at every depth,
preserving prior successful evidence and continuing independent sources after a
failed lookup. Release refreshes have a five-minute monotonic budget (60 seconds
per source). A successful lookup must still be within the run budget at the publication
fence. Skipped unchanged sources retain their observation times. An
incomplete command reports skipped counts and exits unsuccessfully.
See [release cache policy](docs/inventory.md) for transport limits.

## Apple Health

See the [separate personal dashboard](docs/health-site.md) for weight and body composition trends, running pace trends against a personal target, quarterly comparisons by distance, weekly volume, personal training goals and simple experiments with an honest weight comparison.

See [Health Auto Export](docs/health-auto-export.md) for private metric and
workout ingestion and iPhone setup.

## MVP Scope

- `POST /v1/metrics` authenticated ingest (bearer token)
  - accepts JSON array payloads, object-with-`metrics` arrays, and NDJSON batches
    of one or more metrics
  - rejects duplicate object keys at every nesting level and integers beyond the
    Python decoder limit with bounded HTTP 400 parse errors, before sink or token
    usage/registry writes. Duplicate diagnostics give the object member position,
    never the key or value; NDJSON rejection counters include all nonempty lines.
    Repeated records in arrays remain supported.
- `POST /v1/health-auto-export` private Apple Health metrics and workouts
- `GET /v1/conditions`
- `GET /v1/conditions/<id>`
- `GET /v1/health`
- Long-running agent command (`start_agent`) for scheduling
- Generic metric collection specs (`MetricCollectionSpec`) in Django admin
- One-shot condition evaluation command (`evaluate_conditions`)
- One-shot disk-usage condition seed command (`seed_disk_usage_condition`)
- Django admin for tokens, conditions, host/service/subject registry
- Minimal authenticated host/service index UI
- App login page at `/login/` (separate from Django admin URL)

## Project Layout

- `src/django/` Django project wrapper (`manage.py`, `config.settings.*`)
- `src/graphyard/` application code (models, views, Influx boundary, commands)
- `deploy/systemd/` production service units
- `docs/` integration notes

## Local Setup

1. Install dependencies:

```bash
uv sync
```

2. Configure environment:

```bash
cp src/django/.env.example src/django/.env
```

3. Run migrations and create an admin user:

```bash
just manage migrate
just manage createsuperuser
```

4. Start the local development stack (Django + agent + InfluxDB + Grafana):

```bash
just dev
```

## Deployment Shorthand

For production-style rollout through ops-control:

```bash
just deploy
```

This delegates to `ops-control` and runs `just deploy graphyard <host>`.
`OPS_CONTROL` defaults to `~/projects/ops-control`, `HOST` to `macmini`.
Set the env vars `OPS_CONTROL` and/or `HOST` to override them.
`ops-control` deploys the default branch from GitHub, not your local checkout;
`DEPLOY_SOURCE=local just deploy` syncs `$PROJECTS_ROOT/graphyard` instead.
If `PROJECTS_ROOT` is unset or points to a location without a `graphyard/` checkout,
the deploy wrapper falls back to the parent directory of the current Graphyard repository.

## Procfile Dev Stack (Nyxmon-style)

Graphyard includes a root `Procfile` compatible with `honcho`, similar to Nyxmon.

Defined processes:

- `django` (Django dev server)
- `agent` (long-running scheduler loop)
- `influxdb` (local `influxd` or `influxdb3`, data under `.dev/`)
- `grafana` (Docker container on `127.0.0.1:3000`, data under `.dev/grafana`)

If `influxd` (InfluxDB 2, needed for the provisioned Grafana dashboards) is
missing on macOS, install the keg-only v2 server and CLI and put the server
first on `PATH` in the shell that runs `just dev`
(Homebrew's plain `influxdb` formula is InfluxDB 3, `influxdb3`):

```bash
brew install influxdb@2 influxdb-cli
export PATH="$(brew --prefix influxdb@2)/bin:$PATH"
```

On a fresh local InfluxDB 2 setup, complete one-time setup and copy the created token/org/bucket into `src/django/.env`. Grafana uses separate v1-compatible read credentials, a database-to-bucket mapping and a Flux read token; follow the [local v2 bootstrap and authenticated smoke test](docs/influx_grafana.md#local-influxdb-2-bootstrap) before expecting dashboard data.
With local `influxdb3` started by Procfile (`--without-auth`), the defaults in `.env.example` are sufficient for development.
`INFLUX_API_MODE=auto` (default) lets Graphyard query with Flux for InfluxDB 2 and automatically switch to SQL for InfluxDB 3 when needed in development.
For production, prefer `INFLUX_API_MODE=v2` to keep query behavior pinned to the current InfluxDB v2 baseline.
Django and the Rust agent accept `v2`, `v3` and `auto` case-insensitively.
An empty, whitespace-padded or unknown mode stops startup and names
`INFLUX_API_MODE` without displaying its value.

For Grafana in the Procfile stack:

- `just dev` starts Grafana via Docker (`grafana/grafana-oss`)
- URL: `http://127.0.0.1:3000`
- default login: `admin` / `admin`
- dev startup resets Grafana admin password to `admin` for deterministic local login
- datasources `Graphyard InfluxDB` (InfluxQL) and `Graphyard InfluxDB (Flux)`
  are auto-provisioned; the Flux one (used by `Graphyard Room Climate`) needs
  a read token of a local InfluxDB 2 in `GRAPHYARD_INFLUX_FLUX_TOKEN` in the
  shell that runs `just dev` (`scripts/dev_grafana.py` passes it on; InfluxDB 3 has no Flux).
  It is provisioned for organization `graphyard` and bucket `graphyard`
  (`GRAPHYARD_INFLUX_DB` in `scripts/dev_grafana.py`), so set up the local InfluxDB 2
  with those names for Room Climate
- dashboard folders are auto-provisioned from filesystem structure:
  - folder `overview` with dashboard title `Graphyard Overview`
  - folder `host-infrastructure` with dashboard titles `Fractal`, `Macmini`, `Marina`, `Production`, `Staging`, and `Studio`
  - folder `room-climate` with dashboard title `Graphyard Room Climate`
  - folder `device-network` with dashboard titles `FRITZ!Box 7590 AX` and `USW Pro XG 8 PoE`
  - folder `service-http` with dashboard title `Graphyard HTTP Page Probes`
- first run may take longer because Docker pulls the image

The local launcher (`scripts/dev_grafana.py`) reserves the fixed Docker name
`graphyard-grafana`. Docker refuses any existing container with that name,
including one from this checkout or another one; startup never stops or
removes it. The name conflict diagnostic includes the existing container ID.
Inspect it with `docker inspect graphyard-grafana` and stop it only after
confirming ownership. A container started here uses `--rm` and is removed when
stopped; `.dev/grafana` persists. For a stopped container left by an older
launcher, remove that specific ID manually after inspection. Two checkouts
cannot run this fixed-name/port stack concurrently: stop your own stack before
starting another. Use a separately configured Grafana for parallel stacks.

The launcher passes Grafana's InfluxQL login as `dev` / `graphyard-dev` (the
former `dev` password is too short for InfluxDB 2; change an existing one with
`influx v1 auth set-password --username dev --password graphyard-dev`) and
`GRAPHYARD_INFLUX_FLUX_TOKEN` by name only, so the token value never appears in
the `docker run` command line.

## Ingest Token Workflow (Manual Rotation)

Create a token:

```bash
just manage create_ingest_token --name macmini
```

Rotate a token for a host/service name:

```bash
just manage create_ingest_token --name macmini --rotate
```

Metric ingest revalidates the current token (credential, enablement, scope and
binding) after parsing, under a database write reservation held until the Influx
call returns. Revocation, rotation and admin/command scope or binding updates
serialize on that token row: a successful change completes after any previously
admitted write. A change committed before admission prevents the sink call.
On SQLite this holds the **database-wide writer lock** for the entire bounded
Influx call (up to 30 seconds): ingests for other tokens, inventory, scheduling
and heartbeat writers also wait. This serialization trades write concurrency for
revocation ordering; PostgreSQL locks only the token row. SQLite contention may
fail with a retryable 503; a failed administrative update has not revoked the
credential. Admission database failures return fixed-text 503 without attempting
a heartbeat write or misreporting a sink failure. This transaction orders admission only: a remote
write cannot be rolled back if its response or later bookkeeping fails.

Both credential issuance commands (`create_ingest_token` and
`create_inventory_credential`) accept `--database ALIAS`. Without it they use
the write router; inventory issuance refuses split write aliases before reading
any rows. Locks, retirement, related enrollment writes and replacement creation
use one selected transaction. Plaintext is printed only after its commit.

`create_ingest_token` displays nonsecret names with C0/DEL/C1 controls escaped
as visible `\xNN` text. Each name label is limited to 128 output characters,
including a trailing `...` when truncated. This applies to success and refusal
messages; stored names remain unchanged. The generated credential is printed
exactly once, unchanged, on its own `token=` line after successful commit.
Database integrity conflicts emit the fixed category `Token issuance conflicted`
without driver details or exception chains, including with `--traceback`. No
credential is printed on refusal, and retirement and creation both roll back.
Retry the command; if the conflict persists, review the token records privately.

Rotation is atomic: either the new token exists and the previous one is revoked, or the command
fails and nothing changed, so the previous token stays valid. Token names are unique, so the
previous row is kept as history under the name `<name> (retired #<id>)` (revoked, with its
`revoked_at` and `last_used_at`). Creating a token for a name whose token was already revoked
retires that row the same way; `--rotate` is only needed while the existing token is still enabled.

Revoke by id or name:

```bash
just manage revoke_ingest_token --id 1
just manage revoke_ingest_token --name macmini
```

Revocation uses the same write router as issuance. Use `--database ALIAS` to
select the writer explicitly. Supply both `--id` and `--name` to require a
match on both. If the selected token is renamed, rotated or already revoked
before the update, the command reports `No matching enabled token found` and
preserves the original revocation time.

The revocation receipt shows the numeric token ID and escapes C0/DEL/C1 controls
in the stored name as visible `\xNN` text, just like the audit reports.

### Single subject/host binding and rollout

Each ingest token now has an optional `bound_subject_id` (one canonical subject/host
identifier, no wildcards). A bound token may write only points whose normalized
`subject_id` **and** `collector_host` equal that binding. An explicit legacy `host`
must also match, including on non-host subjects. Names use the existing subject
normalization (`Edge.LAN` becomes `edge_lan`). These checks apply to every subject
type, so producers reporting distinct service/sensor/device subjects need separate
tokens and matching collector identities before binding. Existing multi-host scopes
remain additional restrictions; setting a binding does not widen them.

The whole JSON/NDJSON batch is checked before writing. A binding mismatch or a
service already registered to another host returns a clear `403`, writes no metrics,
and changes no registry or usage rows. Bound ingests cannot take over foreign services,
including when ownership changes after validation. Unbound tokens keep the current
behavior while `GRAPHYARD_REQUIRE_BOUND_INGEST_TOKENS=false` (the default). Setting it
to `true` rejects all unbound tokens with `403`, even those with a host scope.
Accepted batches update the host, subject and service registry once per distinct row,
in one transaction. `last_seen_at` moves at most once a minute, so steady ingest does
not write registry rows. Bound tokens write services only under the same
unowned-or-own-host condition.
Binding rejections log `metrics_ingest_rejected category=binding` with the token id
and point index (when known), and set a fixed-text warning heartbeat without host,
service or token names. Check web logs during rollout; the global heartbeat can later
return to OK when another producer succeeds.
Bindings are editable and visible in Django admin; an empty admin binding means unbound.
Rotation/re-creation of a revoked token retains its binding, even with `--unrestricted`
(which clears only the older multi-host scope).

Roll out in this order, **after the owner reviews the token-to-host mapping**:

1. Deploy the code and run migrations, including `0012_ingest_token_subject_binding`,
   with `GRAPHYARD_REQUIRE_BOUND_INGEST_TOKENS=false`. Existing tokens migrate to NULL
   bindings; no bindings are inferred by migration.
2. Run the read-only report: `just manage report_ingest_token_bindings --days 30`.
   It lists every token by **name only**, including disabled tokens, recent identifiers,
   last-seen times and a proposed binding only when exactly one identifier was observed.
   It never prints a credential or hash, and identifies tokens by stored name only.
   Retired names include their existing retirement suffix; their usage stays with
   the disabled row, not the new token. A fresh rotated token needs new observations.
3. Review each proposal against the intended producer/host mapping, then assign:
   `just manage bind_ingest_token --name macmini --subject macmini`.
   This command sets one exact binding by token name without printing credentials.
   Resolve multiple-identifier producers and review tokens with no observations;
   proposals are not automatic assignments. In admin, review the ServiceRegistry
   host mapping for every `service` tag the producers send. Service identifiers are
   globally unique: producers on different hosts must use distinct service names
   (for example `edge_mail` and `core_mail`). A conflicting service rejects the whole
   batch with an indexed 403, including unrelated points. Resolve conflicts and
   host-less service ownership before binding; a bound producer can claim an
   unregistered or host-less service. Legacy unbound producers and internal
   collectors keep their existing re-parenting behavior and can move a service away
   from a bound host, causing subsequent 403s. Coordinate their service names too;
   bindings do not reserve service names.
4. Once every active producer has a binding and has successfully ingested, set
   `GRAPHYARD_REQUIRE_BOUND_INGEST_TOKENS=true` and restart the web app.

Report data comes from the existing `ingest_token_host_usage.last_seen_at` table,
which records normalized **subject_id and collector_host** for accepted ingests since
host-usage recording was introduced. Host/subject registry last-seen rows alone cannot
attribute writes to tokens. Usage updates at most hourly, retains at most 500 identifiers
per token, and may miss writes during SQLite contention; there is no historical backfill.
A single observed identifier is evidence to review, not proof of exclusive ownership.
Wait for representative writes if the report is empty or incomplete.

For rollback, disable the requirement setting first. Clear individual bindings in admin
only after reviewing the resulting access. Migration 0012 is reversible and preserves
tokens, hashes and older scopes, but reversing it discards bindings. Older code cannot
enforce the new bindings. This feature applies to bearer metric ingest; inventory has
its own credentials and internal scheduled collectors do not use ingest tokens.

### Host scope (optional)

By default an ingest token may write metrics for any host. A token can be limited to the hosts it
is meant for:

```bash
just manage create_ingest_token --name edge --host-scope edge
just manage create_ingest_token --name webfarm --host-scope 'web-*,lb1'
```

- A scope is a list of host identifiers: exact names, or a prefix followed by one trailing `*`.
  Nothing else is accepted (letters, digits, `.`, `_`, `-`; at most 64 entries). `--host-scope` is
  comma-separated and may be repeated.
- An empty scope means unrestricted. Tokens created before this feature have an empty scope and
  keep working unchanged.
- For a scoped token every point is checked on **both** `subject_id` and `collector_host`, for every
  `subject_type`. A token that also writes service, sensor or network-device subjects needs those
  subject ids in its scope as well.
- Names are compared the way `subject_id` is normalized (lowercase, other characters folded to
  `_`), so `mac-mini.lan` and `mac_mini_lan` are the same host. `web-*` matches `web-1` and
  `web_1` but not `web`; `web*` also matches `web` and `webserver`.
- A request with any point outside the scope is rejected with `403`; nothing is written and no
  registry row is touched. The rejection is logged as `metrics_ingest_rejected category=scope` and
  sets the `metric_ingest` heartbeat to warning (without host names).
- `--rotate`, and re-creating a revoked name, keep the scope of the replaced token. Pass
  `--host-scope` to change it or `--unrestricted` to drop it. The scope can also be edited in the
  Django admin (ingest token → host scope, one entry per line or comma-separated).
- The locked current token scope is validated and canonicalized once per request;
  matching all points reuses only that immutable request-local representation.
  No matcher is retained across credential or scope changes.
- A stored scope that is not a valid list (damaged by hand, for example) allows nothing. Rotating
  or re-creating such a token fails and changes nothing until `--host-scope` or `--unrestricted`
  is given.

To choose scopes, see what each token really writes:

```bash
just manage report_ingest_token_hosts --days 30
```

The report is read-only. Both the host-scope and binding audits accept
`--days` from 1 through 36500 (default 30) and report a command error before
database reads if that range is exceeded or the cutoff falls outside the
supported datetime range.
Per enabled token (`--include-disabled` adds revoked ones) it lists the
host identifiers written in the period, marks those outside the token's current scope, and suggests a
`--host-scope` value only when the issuance CLI can read every identifier as
one exact entry. Case is normalized and repeated entries are folded as on issuance.
A comma, whitespace, wildcard or other unsupported character in any identifier
withholds the entire suggestion. All observations remain visible. For a token with more than 64 identifiers it prints no suggestion,
because a scope holds at most 64 entries: choose prefixes (for example `web-*`) or split the token.
The report validates and canonicalizes the current scope once per token and
reuses that matcher for each identifier. A damaged stored scope is labeled
invalid and every identifier is marked outside it.
Usage is recorded at ingest from this release onwards (table
`ingest_token_host_usage`, `last_seen` updated at most hourly, at most 500 identifiers per token),
so let it collect for a while before scoping existing tokens.

Both reports sort by stored token name, using ascending token ID when names
compare equal under the database collation.

The binding and host-scope reports project token metadata in batches of 100 and
read usage once per batch, without credential hashes or model hydration. Both
projections use the database alias selected for the token query. One short
snapshot covers the **entire** report on that alias. SQLite reserves the writer
with its configured `BEGIN IMMEDIATE`. PostgreSQL uses an outer repeatable-read/read-only
transaction. Do not wrap report commands in an application transaction on
PostgreSQL. Concurrent rotation, binding/scope edits and usage writes therefore
cannot mix report generations. The snapshot is released before the report
heading is printed, even when no tokens match.

Run the token audit alias and concurrent-write check against a disposable
PostgreSQL database using the [contract settings](#validation-commands) and
`tests/test_token_report_batches.py`.

A private temporary file holds only these projections (no credentials), is
removed automatically on completion/failure, and admits at most 64 MiB encoded
JSON. At most 500 usage identifiers per token are admitted, matching ingest's
retention cap. Oversized restored history or reports fail with empty stdout.
Narrow `--days` and retry. Memory remains bounded by one batch.
The default host-scope report reads enabled tokens only; `--include-disabled`
uses the same limits. Disabled/retired attribution retains its semantics.

Reports display stored C0/DEL/C1 controls as visible `\xNN` escapes; database
identities remain unchanged.

The scope does not limit metric names or `service` tags, and it does not apply to the
inventory API, which has its own per-host credentials.

Graphyard stores token hashes only.
Ingest tokens use a fast SHA-256 digest with the `graphyard-sha256$...` prefix (constant-time compare), and legacy hashes are upgraded on first successful use.
Hash upgrades are one-way; if you revert to code that only understands Django password hash formats, rotate ingest tokens.

Ingest authentication looks up the SHA-256 digest by equality before trying only
enabled legacy password-hash rows. Invalid credentials still cost one password
check per legacy row until those rows are upgraded or rotated. Run
`just manage check --database default` to report `graphyard.W001` while enabled
legacy rows remain on the default database. The check queries that alias directly
and tolerates an unmigrated database during setup.

## Metric Collection Specs

Metric collection is configured in Django admin via `MetricCollectionSpec`.
For production, specs can also be provisioned idempotently from a JSON file as
create/update reconciliation by spec name:

```bash
just manage apply_metric_collection_specs --file /etc/graphyard/metric-collection-specs.json
```

The file may be either a JSON list of spec objects or an object with a
`metric_collection_specs` list. Each definition requires `name` and `spec_type`.
Optional fields are `enabled` (defaults to `true`), `interval_seconds` (defaults
to 60) and `config` (defaults to an empty object and is validated by spec type).
Any other field on the definition rejects the entire file before preview or apply
queries the database. The error identifies the zero-based definition index and
one-based field position in file order, without echoing the field name or value.

Add `--prune` to delete existing rows whose
`name` is omitted from the file:

```bash
just manage apply_metric_collection_specs --file /etc/graphyard/metric-collection-specs.json --prune
```

Add `--dry-run` to preview an apply, with or without `--prune`, before it
creates, updates or deletes anything:

```bash
just manage apply_metric_collection_specs --file /etc/graphyard/metric-collection-specs.json --prune --dry-run
```

The preview reads the same writer database, compares and validates every
definition with the same code as an apply and prints the same lines and summary
counters, each prefixed with `planned ` (for example `planned deleted Old Probe`
and `planned summary total=3 created=1 updated=1 unchanged=1 deleted=1 changed=3`).
It writes no row, changes no timestamp or `next_run_time`, opens no write
transaction and still refuses `--prune` with an empty desired set. An invalid
definition fails the preview with the same indexed error as an apply, and a
row that no longer matches what the preview read fails it with the apply's
retry error. Failures only the database raises on write (for example a value a
PostgreSQL `jsonb` column refuses) show only at apply. Rows may
change between preview and apply: the apply plans again from the rows it reads
in its own transaction, so its counts can then differ from the preview, and its
conflict checks against edits during the apply stay in place.

Apply and preview print one line per action: a backslash or line break in a
spec name is written as a backslash escape (`\\`, `\n`, `\r`, `\u2028`, ...),
so distinct names stay distinct and cannot pose as another output line.

Files are opened once without blocking and must resolve to a regular file;
symlinks to regular files remain supported. Both declared size and actual reads
are capped at 2 MiB (an exact-limit valid file is accepted); parsed JSON paths
may traverse at most 64 edges from the document root, and the root or
`metric_collection_specs` list may hold at most 1,000 definitions. JSON
extensions such as NaN/Infinity and numbers that overflow to infinity are
refused.
Unreadable, nonregular, oversized, invalid UTF-8/JSON or decoder-depth-exhausting
inputs fail before any database query, with a bounded command error naming the
path and omitting content.
Before JSON admission, the reader checks the opened descriptor's identity, size
and modification time again and requires the observed byte count to match its
initial size. Detected in-place rewrites, growth or truncation fail before any
database query; retry with a stable file. Atomic path replacement remains
supported: a coherent already-opened generation may still be applied. Publish
spec files by atomic replacement rather than editing them in place.
Duplicate JSON members at every object level (including escaped-equivalent names
and identical values) are refused with only the member position. Repeated array
records still undergo the ordinary duplicate-spec-name check. Integers beyond
Python's decoder digit limit produce a controlled command error before model access.

Apply resolves the `MetricCollectionSpec` write router once. The initial snapshot,
all definition reads, creates, conditional updates, locks and pruning use that
same database alias inside one transaction, even when reads normally route to a
replica. Default and replica databases are not consulted unless selected as the
writer. Success lines and summary counters are printed only after that writer
transaction commits.
The routing oracle also runs on an isolated PostgreSQL test database (separate
`secondary` and `spec_writer` test databases, never a real service DB):

```bash
GRAPHYARD_TEST_DATABASE_URL=postgres://graphyard_test@127.0.0.1:5432/graphyard_test \
  uv run --with 'psycopg[binary]==3.2.10' pytest -q \
  --ds=config.settings.postgres_contract tests/test_spec_apply_routing.py
```

Apply compares the captured definition and update timestamp before writing.
Concurrent edits, duplicate creates or recognized database contention produce a
retry/conflict command error. Other database failures report a bounded storage
error category. Both omit private database detail and success output; the entire
apply, including prune, rolls back.
Prune considers only rows captured at the start of the transaction; concurrent new
rows are left for the next explicit reconciliation. An operator retry loads current
definitions before applying the desired file again.

Prune is opt-in and keyed only by `name`. Without `--prune`, unspecified specs
are left untouched. With `--prune`, the command refuses an empty desired spec
set so a broken render cannot wipe every spec row in one shot.

Validation errors for known definition fields identify the zero-based definition
index and affected field (including supported typed config knobs). They omit
names, values, unknown model fields and raw model-validation exception chains.
A failed apply emits no buffered success lines and rolls back all writes/pruning;
correct the indexed definition locally and retry. Successful reconciliation still
prints spec names and the stable summary counters.

Typed config values are validated on save (Django admin and
`apply_metric_collection_specs`, which aborts on the first invalid spec in the
file, including specs whose stored row is otherwise unchanged):

- Timeouts must be finite and no greater than 86400 seconds (one day), a portable transport/wait limit. The derived three-request total budget is validated too.
- `request_timeout_seconds` must be a number greater than 0 (numeric strings such as `"15"` are accepted; `"5s"` or `null` are not).
- `total_timeout_seconds` (HTTP page probe, HTTP JSON metric, Home Assistant and UniFi) must be a number greater than 0.
- `max_body_bytes` must be a positive integer.
- `verify_tls` and `follow_redirects` must be JSON booleans. Strings such as
  `"false"` are rejected instead of silently meaning `true`.

Each spec runs in isolation. If a spec fails at run time, for example because it
was saved before validation existed, it gets `last_status=critical` with the
error category in `last_error`. Its `next_run_time` still advances and the remaining specs
keep running. The run is reflected in the `metric_collectors` heartbeat on
`/v1/health`: `warning` when some specs failed, `critical` only when all did.
The heartbeat covers only the specs of the latest sweep. `/v1/health` and the start page
therefore also count the last result of every enabled spec by the same rule: a spec that runs
every five minutes and fails stays visible until it succeeds or is disabled, not just
in the minute it ran. A spec that has never run does not count. After login the
message names up to five such specs.
The Python heartbeat counts every accepted result and includes the first five
eligible diagnostics in scan order. Critical results always qualify, and
warnings qualify when they have an error message.

Collector exception messages are normalized before persistence in both runtimes:
`collector failure: <allowlisted type>` (unknown types become `Exception`), or
`collector HTTP error: status=<code>` for HTTP status exceptions. Required-field
and typed configuration validation messages stay useful. Body limits and total
deadlines use `_PageProbeLimitExceeded` and `_PageProbeDeadlineExceeded` types.
No exception messages, tracebacks, response bodies, URL queries or userinfo enter
these failure records or run summaries. Abandoned-worker warnings use fixed text. Python suppresses HTTP client's request
logs; Rust HTTP response logs contain only method and numeric status.
Previously stored errors are not rewritten by this change.

The one-shot condition command and the fleet-wide `condition_evaluator`
heartbeat count successful evaluations as `published` when the result was
stored and `superseded` when, at publication time, the condition no longer
matched the evaluated definition (an edit of an evaluated field, disabling or
deletion; a rename alone still publishes) or an equally recent or newer
attempt already published. A superseded result
preserves the successful exit and heartbeat status of an otherwise healthy run.
The heartbeat's `evaluated` count equals `published + superseded + failed`.
A stored failure diagnostic counts only toward `failed`. Targeted commands
report the same outcomes and leave the fleet heartbeat untouched.

Condition failures emit one ERROR event per condition in the web/agent logs:
`Condition failure condition_id=<id> stage=evaluation|publication category=<type>`
with `failure_published` true only when the fallback critical result was actually
saved. Deleted, disabled, reconfigured or newer/tied condition results report
false, as do storage errors.
Python also exposes ID/stage/category as log record fields. Raw query/SQL text,
exception messages and model representations are excluded. The Python scan
continues to later conditions if a fallback write or failure log handler raises
an ordinary exception. A heartbeat write failure still fails the whole run.
Persisted condition failure messages use the same safe category.

Due-only scheduler runs claim each selected slot with a conditional
`next_run_time` update **before** any collection. The claim also compares the
loaded definition (name, type, interval and config): if the spec was edited
between load and claim, no claim is taken, no request uses the old URL or
credentials, and the spec stays due for the next run with its current
definition. Another runner with the same
snapshot skips a lost claim. In both agents, claims last `min(max(3, interval_seconds), 300)` seconds and
renew every one third of that duration through collection, sink writes and
registry publication. Renewal and completion compare the exact claim timestamp
and captured definition, so an old owner cannot extend a replacement. Losing
renewal ownership cancels the outstanding collector; a store failure fails the
run. A crash or dropped run stops renewal, making the row eligible at its last
persisted lease expiry. Successful and failed attempts schedule the next regular
interval from the start of the sweep that ran them, so a spec that starts late in a
sweep is still due in the sweep one interval later. Times are whole seconds: if
sweeps start right at a second boundary, small timer jitter can still delay a run by
one sweep now and then (mainly in the Python agent, whose loop wakes up to 0.2 s late). No database lock spans network I/O.
A Rust scheduled run checks the deadline after obtaining an exclusive SQLite
lock for renewal and for completion, so no reader can delay the commit past it. At the deadline, renewal cancels the
outstanding collector and completion leaves the previous result intact. In both
cases the slot is due for another run. Cancellation cannot recall bytes
already accepted by an external sink. The Python agent renews from a
background thread while its synchronous collector runs; it cannot interrupt the
collector mid-request, so after a lost renewal it refuses the collector's sink
and registry publication and skips completion. Do not run both schedulers for the same specs. Explicit non-due runs
(including manual one-shot collection) continue to run every enabled spec,
regardless of its due time, but completion still requires the captured definition and schedule. Deleted, disabled, edited or
superseded collections contribute no counts, errors or heartbeat evidence; a run
with no accepted completions leaves the heartbeat untouched. Execution diagnostics
remain available, including fixed `Collection superseded spec_id=<id>` log events.
Metrics already sent during collection cannot be recalled by this publication fence.

Current supported `spec_type`:

- `home_assistant_sensor`
- `home_assistant_env_scan`
- `http_json_metric`
- `http_page_probe`
- `unifi_device_traffic`

Collectors emit canonical dimensions:

- `subject_type`, `subject_id`
- `source_system`, `source_instance`, optional `source_entity_id`
- `collector_service`, `collector_host`
- compatibility tags: `host` (host subjects only), optional `service`

Example `config` JSON for a Home Assistant sensor spec:

```json
{
  "base_url": "http://homeassistant.local:8123",
  "access_token": "replace-me",
  "entity_id": "sensor.living_room_humidity",
  "metric_name": "ha.sensor.living_room_humidity",
  "source_instance": "ha-main",
  "collector_service": "graphyard-agent",
  "collector_host": "macmini",
  "subject_mapping": {
    "default": {
      "subject_type": "environment_sensor",
      "subject_id_from": "entity_name_slug"
    }
  },
  "host_id": "homeassistant",
  "service_id": "homeassistant",
  "request_timeout_seconds": 10,
  "verify_tls": true
}
```

Example `config` JSON for a Home Assistant environment scan spec
(single Home Assistant API call that collects all matching temperature/humidity sensors,
plus optional metric remapping for selected infrastructure traffic sensors):

```json
{
  "base_url": "https://homeassistant.example.com",
  "access_token": "replace-me",
  "host_id": "homeassistant",
  "service_id": "homeassistant",
  "source_instance": "ha-main",
  "collector_service": "graphyard-agent",
  "collector_host": "macmini",
  "subject_mapping": {
    "default": {
      "subject_type": "environment_sensor",
      "subject_id_from": "entity_name_slug"
    },
    "rules": [
      {
        "match_entity_id_regex": "^sensor\\.fritz_box_.*_(cpu_temperature|upload_throughput|download_throughput)$",
        "subject_type": "network_device",
        "subject_id_template": "fritz_box_7590_ax"
      },
      {
        "match_entity_id_regex": "^sensor\\.usw_pro_xg_8_poe_temperature$",
        "subject_type": "network_device",
        "subject_id_template": "usw_pro_xg_8_poe"
      }
    ]
  },
  "metric_mapping": {
    "rules": [
      {
        "match_entity_id_regex": "^sensor\\.fritz_box_.*_download_throughput$",
        "metric_name": "network_device.network_receive_bytes_per_second",
        "value_multiplier": 1000,
        "extra_tags": {
          "traffic_direction": "receive",
          "traffic_scope": "wan"
        }
      },
      {
        "match_entity_id_regex": "^sensor\\.fritz_box_.*_upload_throughput$",
        "metric_name": "network_device.network_transmit_bytes_per_second",
        "value_multiplier": 1000,
        "extra_tags": {
          "traffic_direction": "transmit",
          "traffic_scope": "wan"
        }
      }
    ]
  },
  "metric_prefix": "ha.",
  "include_device_classes": ["temperature", "humidity"],
  "entity_id_regex": "(^sensor\\.fritz_box_.*_(upload_throughput|download_throughput)$|temperature|humidity)",
  "request_timeout_seconds": 10,
  "verify_tls": true
}
```

Rust-only `home_assistant_env_scan` knobs (the Python collector ignores them;
on a rollback to it the points lose these tags and the climate points stop):

- `include_entity_metadata` (default `false`): tag every point with the
  entity's `friendly_name`, its Home Assistant area (`area`, the entity's own
  area or its device's) and `device_role=thermostat` when its device has a
  `climate.*` entity. A tag the point already has (for example from
  `metric_mapping.extra_tags`) keeps its value, and these tags are added only
  while the point stays within the writer's 32 tags (in the order above). Areas come from one `POST /api/template` per spec,
  cached for `entity_metadata_refresh_seconds` (default `600`); a failed
  refresh keeps the previous map (or none), logs a warning and is retried on
  the next run, and the points are still written. Tag values that are empty,
  longer than 256 characters or contain control characters are left out;
  entities without an area get no `area` tag. `entity_id` stays the series
  key, so dashboards join the latest name and area onto it (Flux) instead of
  grouping by these tags.
- `climate_attributes` (default none, at most four lower-case names): every
  `climate.*` entity writes each listed numeric attribute as its own point,
  metric `<metric_prefix><entity_id>.<attribute>`, tags `entity_id`,
  `climate_attribute` and `measurement_kind` (`setpoint` for `temperature`,
  else `climate_<attribute>`), timestamp the entity's `last_updated`. Missing
  or non-numeric attributes (`hvac_action`) write nothing. Anything else in
  the list is a critical outcome (`invalid climate_attributes`).

Both agents use the current UTC time for a list or object in `last_updated`
without converting it to text. ISO timestamps with offsets and compact
calendar dates (such as `"20260304"` or `20260304`) still yield UTC point times.

Both Home Assistant collectors stream decoded response bytes with `max_body_bytes`
(default `10485760`, 10 MiB) and `total_timeout_seconds` (default: three request
timeouts, normally 30 seconds). Set these in either HA config when a legitimate
state inventory needs more room or time; both limits must be positive and total
budgets cannot exceed 86400 seconds. The deadline includes connection setup,
headers, body reads and JSON decoding. Budget exhaustion closes the response,
marks the spec critical and writes no points; the next spec still runs. HA shares
HTTP JSON/page probe cancellation and the four abandoned-worker limit below,
so the agent returns within the deadline plus about a second.

The Rust HA collectors additionally preflight the whole decoded collection before
filtering or normalizing rows: at most 4096 rows (and therefore output points),
128 subject/metric mapping rules in total, 4096 UTF-8 bytes per regex, 16,384
possible regex evaluations and 4 MiB of aggregate match-input bytes. Admission
counts every row against every rule plus the inclusion filter, even if filtering
or first-match selection would avoid some work. Patterns are cached before the
row loop and `fancy-regex` allows at most 1000 backtracking steps per match.
Plain patterns without fancy-regex-only features (lookaround, backreferences,
atomic or possessive groups, conditionals, `\K`, `\G`; all production patterns
are plain) run on the linear `regex` engine and do not count against that limit. Ordinary lookaround
patterns fit it on 255-byte entity ids; an unbounded backreference such as
`(\w+)_\1` on a long id can exceed it and then fails the collection as critical.

With `climate_attributes`, every `climate.*` row reserves one extra row per
configured attribute (entity id `<entity_id>.<attribute>`), whether or not
the attribute is present or numeric, against the row, match and match-input
ceilings and the output budget; with `include_entity_metadata`,
every reserved row (filtered rows included) is charged its friendly name
(up to 1024 bytes), the longest area and 64 bytes for the role and keys
against the same 8 MiB output budget. Enabling
either can therefore make a scan that fit before fail with
`collector failure: _HomeAssistantLimitExceeded` and write no points.

Output admission reserves at most 8 MiB of point string/tag bytes: for each row,
the largest configured extra-tags rule, both projected attribute tags, and eight
times its entity/configured dimension text (including a 256-byte default reserve).
This conservative reservation includes rows/rules that would later be ignored;
exact ceilings are accepted. It bounds the entity × tag-size product before tag
cloning or point allocation. Container counts remain bounded by the row and
existing spec-shape limits. Exceeding a ceiling is critical with
`collector failure: _HomeAssistantLimitExceeded`; regex runtime exhaustion is
critical with `collector failure: ValueError`. Neither case writes points or
registry entries, including otherwise valid neighbors. These fixed limits cannot
be raised with the HTTP knobs. They are Rust-specific safety behavior; the frozen
Python reference remains unchanged (see PLAN.md D-5).

Malformed HA scan rows (non-objects, missing/non-string identities, or sensor identities
that cannot produce a subject slug, such as `sensor.`) increment the scan's
`skipped` count before filtering/mapping. Valid neighboring readings still write
normally. The single-sensor collector retains its existing outcome contract.
Invalid inclusion regex/configuration and collection-limit/runtime failures
retain whole-collection failure semantics; row isolation cannot bypass them.

Example `config` JSON for an HTTP JSON metric spec:

```json
{
  "url": "https://example.internal/health",
  "metric_path": "$.queue.depth",
  "metric_name": "service.queue_depth",
  "host_id": "macmini",
  "service_id": "mail",
  "source_entity_id": "queue:depth",
  "request_timeout_seconds": 10,
  "verify_tls": true,
  "tags": {
    "source": "mail-health"
  }
}
```

HTTP JSON metric paths accept Unicode decimal digits for array indices,
including leading zeroes. Both agents use the Unicode 15.0 database of
Python 3.12; the fixture drift check fails when another interpreter's
database adds digit runs. Other digit glyphs such as `²`, and indices
outside the array, produce the usual missing-path result. Object keys
match the segment literally.

For HTTP JSON metrics, Python and Rust reserve the `spec_name` tag for the
collection spec's name. A configured `spec_name` is ignored, and other
configured tags are still included as strings.

HTTP JSON collectors stream decoded response bytes with `max_body_bytes` (default
`10485760`) and a monotonic `total_timeout_seconds` deadline (default: three
request timeouts), including connection setup and JSON parsing. Authentication and
TLS settings are preserved. Budget exhaustion marks the collector critical and
writes no metric. They share the page probe cancellation and four abandoned-worker
limit described below; the agent returns within the deadline plus about a second.

Page-probe `source_entity_id` defaults to the parsed configured URL with userinfo,
query and fragment removed; the transport still uses the full URL and credentials.
The original URL remains in the private collection configuration. URLs containing
query parameters require an explicit, stable, nonsecret `source_entity_id` (at
most 256 characters); without it, collection fails before transport or sink
calls. Give query-selected endpoints distinct IDs so they cannot collapse into
one series after query removal. Query-token
rotation then keeps the same series. Paths remain visible: use an explicit safe
ID when the path itself contains private data. Existing series that included
credentials/query/fragment move to the new identity on the next observation;
historical series are not rewritten or purged by this change.

Example `config` JSON for an HTTP page probe spec:

```json
{
  "url": "https://python-podcast.de/show/",
  "subject_id": "python_podcast_show",
  "service_id": "python_podcast",
  "source_system": "http_probe",
  "source_instance": "public_web",
  "collector_service": "graphyard-agent",
  "collector_host": "macmini",
  "request_timeout_seconds": 15,
  "total_timeout_seconds": 45,
  "follow_redirects": true,
  "verify_tls": true
}
```

This collector uses `GET` and writes bounded page-probe metrics for the target:

- `service.http_page_ttfb_seconds`
- `service.http_page_total_seconds`
- `service.http_page_status_code`
- `service.http_page_success`
- `service.http_page_redirect_count`

`subject_type` is fixed to `service` for this collector type.
`service.http_page_success` is `1` for final HTTP `2xx`/`3xx` responses and `0` otherwise.
When `follow_redirects=true`, `service.http_page_ttfb_seconds` includes redirect time before the final response.
Timeouts and transport errors emit `status_code=0` and `success=0`, while keeping the agent loop alive.
`request_timeout_seconds` is httpx's per-operation timeout: it bounds each
connect, write and read, not the whole probe. The response body is streamed and
capped by `max_body_bytes` (default `10485760`), counted across redirect hops;
exceeding it records the same `status_code=0`/`success=0` failure.
`total_timeout_seconds` (default: three times `request_timeout_seconds`) is a
wall-clock deadline for the whole probe: DNS, connect, TLS, headers, body and
redirects. An endpoint that drips bytes resets the per-operation timeout on every
read, so the probe runs in a worker thread; at the deadline the agent cancels it
(shutting down the probe's open sockets, closing its HTTP client, and making a
connection that only completes later, for example after a slow DNS lookup, close
itself before a request is sent), records the same `status_code=0`/`success=0`
failure with a `total_timeout_seconds` error, and moves on to the next spec. The
agent loop is held for at most the deadline plus about a second. A worker that
cannot be interrupted at once (a blocking DNS lookup) finishes in the background;
while four such workers are still running, further page probes fail immediately
with the same failure metrics instead of starting another thread.

Example `config` JSON for a UniFi device traffic spec:

```json
{
  "base_url": "https://127.0.0.1:8443",
  "username": "homeassistant",
  "password": "replace-me",
  "site_id": "default",
  "device_name": "USW Pro XG 8 PoE",
  "device_mac": "70:49:a2:21:53:45",
  "interface_selector": "uplink",
  "subject_type": "network_device",
  "subject_id": "usw_pro_xg_8_poe",
  "source_system": "unifi",
  "source_instance": "unifi-macmini",
  "collector_service": "graphyard-agent",
  "collector_host": "macmini",
  "service_id": "unifi",
  "request_timeout_seconds": 10,
  "verify_tls": false
}
```

Device selection: when `device_mac` is set it is authoritative (case and
surrounding whitespace ignored) and `device_name` is not consulted; otherwise
`device_name` must match exactly one device. When several devices match (for
example two devices with the same display name, listed in any order), the spec
records the warning `configured UniFi device is ambiguous; set a unique
config.device_mac` and writes no points, instead of using whichever device the
controller listed first. Migration: add the device's `device_mac` to specs that
select by name; a configured MAC no longer falls back to a matching name.

By default, UniFi auth uses `auth_mode=auto`: Graphyard first tries the classic
Network Application flow (`POST /api/login`, then `/api/s/<site>/stat/device`)
and falls back to the UniFi OS flow (`POST /api/auth/login`, then
`/proxy/network/api/s/<site>/stat/device`). Set `auth_mode` to `legacy` or
`unifi_os` only when an installation needs to pin one flow.
Login/device refusals record `collector failure: ValueError`; response bodies
and URLs are never retained as failure messages.

Collected points are written by the long-running agent to InfluxDB and update host/service registry metadata.
`host_id`/`service_id` remain supported for migration compatibility.
Write-path behavior is partial-success: invalid points are rejected per-point, while valid points in the
same batch are still written.
For `POST /v1/metrics`, request-level payload validation is fail-fast: if any point fails ingest payload
parsing/normalization before write, the request is rejected with `400` and no points are written.
Metric ingest timestamps must fall within the inclusive window of now minus
seven days through now plus five minutes. Configure
`GRAPHYARD_INGEST_MAX_AGE_SECONDS` (604800) and
`GRAPHYARD_INGEST_MAX_FUTURE_SECONDS` (300), in seconds, for deliberate backfills
or collector clock tolerance. Both settings accept 0 through 3153600000 (100 years). Collectors here emit current timestamps and have
no metrics retry buffer; external buffered senders must fit this window.
Each point accepts at most 32 supplied tags. Host, service and subject identifiers
are limited to their registry model fields' maximum lengths (currently 128
characters); `source_system` is limited to 64. Limits also apply after normalization
and legacy fallbacks. A service name longer than 64 characters needs an explicit
`source_system` within its limit, since the default uses the service name.
Other metric/dimension strings, tag keys and stringified tag values are limited
to 256 characters.
Tag keys that InfluxDB reserves or cannot store are rejected with `400`: an empty
key, `time`, and any key starting with `_` (such as `_field` or `_measurement`).
Written as-is, a `time` or `_` key could fail the whole InfluxDB batch, which
turns the `metric_ingest` heartbeat CRITICAL and answers `503`, and the client
library silently dropped an empty key with its value. As a parse rejection each
of them sets the heartbeat to WARNING like any other malformed payload. The check
matches exact, case-sensitive keys (`Time` and `field_` stay ordinary tags) and
applies only to `POST /v1/metrics`; collection specs (the Rust agent, or the
Python executor on a rollback) write their configured tags through the shared
writer as before.
An invalid point reports its index and rejects the whole request before writes.

Malformed bodies get the same bounded rejection instead of a server error: a body that is not valid
UTF-8 or whose JSON is nested too deeply to parse returns `400`, and a body larger than Django's
`DATA_UPLOAD_MAX_MEMORY_SIZE` (2.5 MB by default) returns `413`. Each response is JSON with a fixed
`error` message, counts as one parse rejection in the `metrics_ingest_rejected` log line and the
`metric_ingest` heartbeat, and writes nothing.
A token with a host scope (see "Host scope" above) gets `403` when any point names a host outside
its scope; that request writes nothing either.
Metric values must be finite numbers: `NaN`, `Infinity`, `-Infinity` (as JSON literals or strings
such as `"nan"`/`"inf"`) are rejected as invalid values, since InfluxDB cannot store them. Collection
specs skip such values like other non-numeric readings, and they are never counted as ingested nor
mark a subject as seen.
An empty batch (`[]` or `{"metrics": []}`) gets `202` with `"ingested": 0` and leaves the
`metric_ingest` heartbeat as it is: only a request that wrote at least one point counts as a
successful ingest.

Security note: metric collection `config` values are stored in SQLite and may contain secrets
(for example `access_token`, `bearer_token`, `basic_password`). Django admin masks known secret
keys for existing specs, but secrets are still plaintext at rest in the DB for MVP.
A staff account with only the view permission for collection specs sees the same
masked copy as a read-only "Config" row; a config that is not a JSON object is
shown as `********` as a whole. Every known secret key with a value other than
`null` or an empty string is masked, including numbers such as `0`. In that
read-only row, every URL value anywhere in the config (any string containing
`://` or starting with `http:`/`https:`) is shown as `********` in full, since
userinfo, path and query can all carry credentials.

### Registry bookkeeping for metric batches

The subject registry preflight and transactional reload query only the
normalized (subject type, subject ID) pairs present in the batch. They split
large queries to stay within the database's bind parameter limit.
For service ownership in the Python ingest path, each distinct service and
host pair keeps its latest position in the batch (the Rust agent walks every
occurrence and reaches the same result). The latest candidate whose host already existed or was
registered by that position wins. An unknown host can still fall back to an
earlier eligible candidate.

## Response privacy

Authenticated `GET /v1/conditions`, `GET /v1/conditions/<id>` and the owner
host/service index use Django's private, no-store, no-cache response policy
with immediate expiry. Browsers and intermediary caches must not store those
authenticated representations or reuse them after logout. This HTTP policy
cannot erase copies saved separately by a user or a page already displayed.
Anonymous condition responses retain the public id, name, status and evaluation
time (plus list summary); messages, configuration and values remain private.
Logout restores this public projection and the index requires login.

## Condition Evaluation

Create conditions in Django admin (`ConditionDefinition`) using:

- metric name
- optional `subject_type_filter` / `subject_id_filter`
- legacy `host_filter` (host-subject compatibility)
- operator (`gt|gte|lt|lte`)
- warning/critical thresholds (finite numbers; either threshold may be empty)
- lookback window and breach duration: each 1–10,080 whole minutes (one week)
- optional staleness allowance (`stale_after_seconds`) and `alert_when_stale`
  (see "Intermittent sources" below)

Both Python and Rust reject out-of-range stored durations before querying Influx.
An invalid historical definition stays enabled and unchanged, reports critical
`evaluation error: ValueError`, preserves its last value, and counts as a failed
evaluation. Review and correct its window/breach fields explicitly in admin or
with the seed command; migration does not rewrite definitions. Breach duration
may exceed the configured lookback window: the query still expands to include
the breach interval plus its carry-forward anchor. The one-week ceiling bounds
these two configured intervals; the existing staleness allowance is unchanged.

Run all enabled conditions once, or check one condition by ID:

```bash
just manage evaluate_conditions
just manage evaluate_conditions --condition-id 7
```

The Python evaluator reads enabled definitions from the writer database in
batches of 100, ordered by primary key. Each batch read finishes before any
Influx query or result write. The scan stops at the highest enabled key seen
at startup. Changes to definitions in later batches can take effect during the
same run. Publication still checks the captured definition and attempt timestamp.
The Rust evaluator also processes conditions in primary key order.

The command evaluates independent conditions even if one fails, then prints the
summary. A full scan exits 1 if any evaluation failed and 0 otherwise, including
when there are no enabled conditions. A condition reporting
warning or critical after a successful evaluation is not a command failure.
With `--condition-id N`, a successful evaluation exits 0. A failed evaluation,
or an ID without an enabled condition (missing, disabled, or outside the
signed 64-bit range) exits 1.
Targeted runs report their own outcome and leave the global `condition_evaluator` heartbeat and
its timestamps untouched. Only full scans update that heartbeat.

Seed (or update) a practical host disk-usage condition:

```bash
just manage seed_disk_usage_condition --host macmini --mountpoint /
```

Preview a threshold change before applying it, especially for a paused alarm:

```bash
just manage seed_disk_usage_condition --host macmini --mountpoint / --warning-threshold 0.85 --dry-run
```

The preview reads the write database and reports whether the named condition is
new, changed or identical. For a changed condition it shows each old and planned
field value, including `enabled: false -> true` when seeding would reactivate
the alarm. Omit `--dry-run` to apply against the state at execution time.

Seed ratios must be finite and between 0 and 1. For `gt`/`gte`, warning must
be at most critical (defaults: 0.8/0.9). For `lt`/`lte`, warning must be at
least critical, for example `--operator lte --warning-threshold 0.2
--critical-threshold 0.1`; 0.15 then reports warning.
Seeding validates before saving and creates/updates atomically by unique name
on the database selected by Django's write router for condition definitions.
If two first-time seeds race to create the same name on PostgreSQL, the
second locks the row created by the first and applies its definition as a
normal update.
Validation or database save failures leave new and existing conditions unchanged.

Defaults: warning `0.80`, critical `0.90`, operator `gte`, metric `host.filesystem_used_ratio`.

For a host that is not always online (for example a laptop that sleeps), add
`--stale-after-seconds N` and/or `--intermittent`:

```bash
just manage seed_disk_usage_condition --host atlas --stale-after-seconds 43200 --intermittent
```

Re-running the command without these flags resets them to the defaults, like
every other field it seeds.

### Intermittent sources

A condition turns `warning` when its newest sample is older than
`GRAPHYARD_CONDITION_DATA_STALE_WARNING_SECONDS` (default 600 s), or when the
condition window has no samples at all. Two per-condition fields (admin,
`seed_disk_usage_condition`, and the `config` of `GET /v1/conditions/<id>`)
relax this for intermittent sources:

- `stale_after_seconds`: the age the newest sample may reach before the
  condition turns `warning`. Empty means the global setting. The evaluator
  also looks back this far, so a sample within the allowance is still found
  and evaluated against the thresholds.
- `alert_when_stale` (default on): when off, stale or missing data reports
  `ok` with a message ending in `not alerting (intermittent)` instead of
  `warning`. Fresh data is still evaluated, so a real breach still alerts.

Conditions that set neither field behave exactly as before.

Influx query samples must be finite numbers on both Flux and SQL backends. A
NaN, infinity, invalid numeric value, non-object SQL row, or missing/invalid
time or value rejects the whole query, including when
other series are valid or the condition permits stale data. The evaluation run
marks the condition `critical` with an evaluation error; the previous
`last_value` remains and `last_evaluated` records the failed attempt, rather
than presenting an older valid sample as fresh evidence.

InfluxDB 3 SQL requests require identity encoding; any other response encoding
is rejected before body iteration or decompression. Responses are streamed with
a fixed 10 MiB body limit and a 30-second monotonic total deadline covering connection,
headers, and body reads. OS DNS resolution is an exception: cancellation stops
the request, but Python's event-loop cleanup may wait for the resolver thread to
finish. JSON decoding is size-bounded and its elapsed time is
checked before accepting the result. These limits are independent of
`INFLUX_TIMEOUT_MS`, the per-operation transport timeout. Limit exhaustion closes
the response and rejects the whole query with an evaluation error as above.
Narrow the condition filters or query window if a legitimate result exceeds the
limit; partial results are never evaluated.

Example supported condition: humidity above threshold for N minutes.

A condition breaches when its value is past the threshold for the whole breach
duration (`breach_minutes`). Each sample's value counts until the next sample,
so the last sample before the breach window covers the window start: the
condition breaches when that sample and every sample inside the window are past
the threshold. This works for series sampled every few minutes as well as every
minute; with a breach duration shorter than the sampling interval, the carried
sample alone decides. The carried sample may be at most `CONDITION_DATA_STALE_WARNING_SECONDS`
(default 600 s) older than the window start; without one (for example a series
that started recently), the first sample in the window must lie within one
minute of its start. An anchor that cannot reach the first in-window sample
within its carry lifetime is treated as absent for this initial grace. Every gap between samples, including the anchor-to-first
sample gap and the final carry to evaluation time, must fit that same allowance.
A larger `stale_after_seconds` or `--intermittent` changes freshness alerts only;
it cannot certify a continuous breach across missing data.

Condition results use the attempt start time as `last_evaluated`. A conditional
write rejects an older or equally timed success or failure after another result
has won. Failures advance this watermark while retaining the last observed value;
removed conditions are ignored. Heartbeats still count the attempts and failures
of their own run.

### Conditions that match several series

A condition matches more than one time series when its filters do not pin every
tag, for example a disk condition seeded with `--no-mountpoint-filter`, or a
metric reported by several collectors. Graphyard groups the samples by series
(every tag/dimension except time and value) and evaluates staleness and the
breach duration for each series on its own. The condition takes the worst series
status (`critical` > `warning` > `ok`):

- one series breaching the critical threshold for the full breach window makes the
  condition `critical`, even if other series are healthy;
- one stale series makes the condition at least `warning`, even if other series are fresh;
- the message names the deciding series by the dimensions that differ, for example
  `... [series: "mountpoint"="/data"] (1 of 3 series not OK)`, and `last_value` comes
  from that series. When every series is healthy, `last_value` is the newest
  sample and the message is `Condition is within thresholds (N series)`.

Python and Rust use severity, then the oldest latest-sample time, then the
lexicographically smallest structural series key (sorted dimension/tag pairs)
to choose a non-OK diagnostic. Healthy ties use the newest time and largest
structural key. Input series order and label escaping do not affect this choice.
The Python evaluator selects the deciding result and counts non-OK series in
one pass over the grouped series, retaining at most two candidate results.
Display labels JSON-quote both names and values (Unicode remains readable);
missing dimensions render as `null`, distinct from `""`. Commas, equals signs,
quotes and backslashes inside tags cannot impersonate another series.

Conditions that match a single series behave exactly as before. A series with no
samples in the condition window at all is not visible to the evaluator; pin the
filters if you need an alert for a series that disappears.

## Agent Runtime (Dev + Production)

Graphyard scheduler tasks run inside one long-lived process (`start_agent`), not per-run Python process spawns.

Useful options:

```bash
just dev
just manage start_agent --run-once
just manage start_agent --metrics-interval 60 --condition-interval 60
just manage start_agent --disable-metrics
just manage start_agent --disable-conditions
```

`start_agent --run-once` runs every enabled loop before exiting. It exits 1 if
any loop reports failed work or raises an exception, and 0 when all enabled
loops succeed. Disabled loops do not affect status; warning-only outcomes are
successful. Continuous mode keeps scheduling after failures. The Rust agent
uses the same contract.


A Rust port of the agent, `graphyard-agent`, lives in `agent-rs/` (contract:
[`agent-rs/PLAN.md`](agent-rs/PLAN.md), build and test:
[`agent-rs/README.md`](agent-rs/README.md), architecture, schema contract,
divergences and operations including the shadow run:
[`docs/agent-rs.md`](docs/agent-rs.md)). It is a drop-in for `start_agent`
with the same flags plus `--db`, `--check-schema`, `--version` and the shadow
mode `--influx-write-file`; its subcommand `graphyard-agent
evaluate-conditions [--condition-id N]` is the port of `evaluate_conditions`
above (same summary lines and exit codes, settings from the process
environment only). The Rust agent has been the production agent on macmini
since 2026-10-23 (release 0.2.0, cutover after a 24 h shadow run); release
0.3.0 replaced 0.2.0 there on 2026-11-12. The Python command above
stays installed as the rollback target until its retirement (slice S15b). Release archives of the Rust binary are
built and published locally by `agent-rs/scripts/local_release.py` (`just rs-release`,
`just rs-release-publish`) as `agent-rs-v<version>` releases; the first is
[`agent-rs-v0.1.0`](https://github.com/ephes/graphyard/releases/tag/agent-rs-v0.1.0),
the one macmini runs
[`agent-rs-v0.4.6`](https://github.com/ephes/graphyard/releases/tag/agent-rs-v0.4.6)
(since 2026-12-23; `agent-rs-v0.4.5` stays installed for rollback;
`agent-rs-v0.4.1` was the first release built locally, `agent-rs-v0.4.0`
carried the agent fixes of scout rounds 87 to 99, `agent-rs-v0.3.0` those of rounds 79 to 85,
`agent-rs-v0.2.0` added `evaluate-conditions`). The
[local release workflow](agent-rs/README.md#releases) validates and stages
`notes.md` before tagging and compares downloaded assets in bounded blocks.

## Nyxmon Integration Contract

Nyxmon can poll:

- `/v1/health` for pipeline/service health and staleness
- `/v1/conditions` for condition list plus summary counts (`total`, `ok`, `warning`, `critical`)
- `/v1/conditions/<id>` for detailed config/status of one condition

Status values are always `ok|warning|critical`. Heartbeat projection takes the
worse of stored status and age-derived status, preserving the recorded error and
details. Missing success evidence has at least warning severity. Success timestamps
more than 60 seconds in the future also warn with an unknown (`null`) age;
smaller clock skew is tolerated with age zero. Stored critical severity remains.
If the database probe, heartbeat/count reads or session lookup fails, health
returns HTTP 503 with overall/database `critical`, pipeline `warning` with unknown
success/age, and `null` condition counts. It stops database reads immediately,
discards partial evidence and uses a status-only payload if authentication cannot
be established. Database exception text is never included. Other health responses
retain HTTP 200, including stale/critical pipeline evidence.
Python heartbeat throttling suppresses only repeats of the last committed
state per name; transitions and retries after failed/rolled-back writes publish.
The retained Python agent uses this writer too; Rust writes every heartbeat and
needs no throttle correction.

The `metric_ingest` status follows the order in which the InfluxDB writes ended, not
the order in which their requests finish the bookkeeping. A request that is overtaken
by a newer write or by a newer rejected request leaves status, error, details and
`updated_at` alone; if its own write worked, it can still advance `last_success`.
`last_success` and `updated_at` are the time the write ended.

Standalone SQLite heartbeat writes retry BUSY up to twice, after 50 and
100 milliseconds. A Python heartbeat inside a caller-owned Django
transaction propagates contention on the first attempt so the caller can
roll back the transaction and decide whether to retry.

Health resolves the lazy session login first, outside the snapshot (Django may write
the session while resolving it, which a read-only PostgreSQL transaction refuses), and
then materializes heartbeats and condition counts in one short database snapshot.
One query fetches the three pipeline heartbeats and the one of the health export, one the
last result of every enabled collector, and one aggregate query fetches all
condition counts. The `metric_collectors` status is the worst of its heartbeat, the
heartbeat's age and those last results. Session lookup failures and snapshot read failures both count as
failed database evidence. SQLite's
configured `BEGIN IMMEDIATE` briefly reserves the writer (WAL/deferred readers use
their read snapshot); PostgreSQL uses an outer repeatable-read, read-only
transaction. Health opts out of per-request transactions and releases its snapshot
before querying remote InfluxDB or rendering the response. Application callers must
not wrap the snapshot in a PostgreSQL transaction. If InfluxDB client cleanup
fails, the server logs a separate warning with the exception type and keeps the
probe result or its original error.
Every `/v1/health` response, including anonymous, expired-session, unavailable and
method-error responses, carries `Cache-Control: private, no-store` and `Vary: Cookie`
while preserving other Vary fields. Detailed diagnostics must never be cached or
reused after logout; anonymous failures keep the reduced projection.

These endpoints need no credential, but unauthenticated callers get a reduced
payload: `/v1/health` returns the overall `status`, `checked_at`, each
component's `status` (pipelines also `last_success` and `age_seconds`) and the
condition counts. With the [health export receiver](docs/health-auto-export.md) enabled,
`components.health_export` holds only `last_success` and `age_seconds` of the last
stored export and never changes the overall status; `/v1/conditions` and `/v1/conditions/<id>` return `id`,
`name`, `status` and `last_evaluated` per condition plus the `summary` counts.
Messages, error texts, heartbeat details, the InfluxDB instance name, a
condition's `config` and `last_value` can contain internal hosts, URLs and
token names, so they are only included for a logged-in session (`/login/`).

## Production Runtime Pattern (systemd)

Required production entrypoint: `config.wsgi_proxy:application`.
See [web service deployment](docs/deployment.md) for the proxy and login throttle
address contract.

Use units in `deploy/systemd/`:

- `graphyard-web.service` (Django + Granian)
- `graphyard-agent.service` (long-running scheduler loop)

Set environment file based on `deploy/systemd/graphyard.env.example`.
For the SQLite-backed deployment profile, keep web concurrency conservative (`--workers 1`) and
use WAL + busy-timeout settings from `graphyard.env.example`. If SQLite selects a
different journal mode, the connection log includes the alias, requested mode
and effective mode. In-memory databases log the mismatch at info level.
File-backed databases log it at warning level.

## Validation Commands

After the deploy's `uv sync --python 3.15.3`, check the server environment with
`.venv/bin/python -m django --version` in the site. Do not use `uv run` or a
plain `uv sync` there: they follow `.python-version` (3.12, for local
development and CI) and would replace the venv. The current lock installs
Django 6.0.11.

The uv-managed development toolchain locks filelock 4.3.3 and virtualenv
21.16.0 to address their known advisories in developer tooling (both reach the
lock only through pre-commit in the `dev` group). Virtualenv also requires the
shared runtime dependency `packaging` 26.3 or later;
the inventory release version-parsing tests cover that usage. Runtime or Rust
exploitation has not been demonstrated. Run `uv sync --frozen` to install the
repaired graph. To rebuild the separately resolved Ruff hook environment with
this virtualenv, use a fresh cache:

```bash
PRE_COMMIT_HOME="$(mktemp -d)" uv run --frozen pre-commit run --all-files
```

Audit the frozen Python dependency graph with the same command CI uses:

```bash
uv run --frozen python scripts/audit_python.py
```

This exports runtime dependencies and all dependency groups (currently `dev`)
from `uv.lock`, excluding the project itself, then runs `pip-audit==2.10.1`
without resolving or installing the exported packages. Export and auditor failures
both fail the command. It needs access to the package index and advisory service.
The audit covers uv-managed pre-commit and its dependencies; Ruff's separately
resolved hook environment is outside this graph. Rust advisories remain covered
by `cargo deny`. The PostgreSQL contract job's separately injected `psycopg`
package is also outside the locked graph.

The token audit snapshot and disk-usage seed tests cover concurrent writes
on PostgreSQL. Point the contract settings at a disposable PostgreSQL instance
with a role that can create test databases.

```bash
GRAPHYARD_TEST_DATABASE_URL=postgres://graphyard_test@127.0.0.1:5432/graphyard_test \
  uv run --with 'psycopg[binary]==3.2.10' pytest -q \
  --ds=config.settings.postgres_contract tests/test_token_report_batches.py \
  tests/test_seed_disk_usage_condition_command.py
```

```bash
just test
just typecheck
just lint
just schema-check
```

`just schema-check` uses frozen dependencies and `config.settings.test` with
in-memory SQLite. It runs these same nonwriting checks as CI without secrets,
owner database access or migration creation:

```bash
uv run --frozen python src/django/manage.py check --settings=config.settings.test
uv run --frozen python src/django/manage.py makemigrations --check --dry-run --settings=config.settings.test
```

`just test`, `just typecheck` and `just lint` also run the Rust agent's checks (`just rs-lint`, `cargo check`,
`just rs-test`); they need the pinned Rust toolchain (`agent-rs/README.md`).

GitHub Actions (`.github/workflows/ci.yml`) runs the same lint, typecheck and test
commands, but only when started by hand (`workflow_dispatch`), not on a push or pull
request. The `python` job also runs Django
system and missing-migration checks; the Rust agent has its own `rust` job,
including `cargo deny`. The Python/Rust parity harness runs as `just rs-parity`
in the `parity` job. These checks need no secrets or InfluxDB.

## Influx + Grafana

See `docs/influx_grafana.md` for retention/downsampling notes and Grafana linking guidance.

Migration note: dashboards now filter primarily on canonical `subject_*`/`source_*` tags. Historical
series written before this migration may not have those tags, so old data can be absent from the new
subject-aware panels until fresh points are ingested.

## Login throttling

Required production entrypoint: `config.wsgi_proxy:application`.
See [web service deployment](docs/deployment.md) for the trusted loopback proxy
contract and its REMOTE_ADDR dependency.

Both `/login/` and the Django admin reserve password attempts before verification:
five failed or pending attempts per username/client address, or 50 per address,
in a fixed 15-minute window starting at the first reservation. A failure becomes
one counted failure; success releases only its own pending slots and clears the
pair's completed failures, preserving other concurrent attempts. Address failures
remain until expiry. Backend exceptions release pending slots without counting
a failed password; the exception still propagates. Sync and async authentication
use the same admission boundary. Window generations keep late completions from changing a
replacement window. Admission uses atomic cache add/increment operations; a race
with failure settlement may conservatively refuse an extra request. The throttle
backend owns password verification; the configured ModelBackend remains available
for sessions created before this change and is never a second password attempt. Configure
`GRAPHYARD_LOGIN_FAILURE_LIMIT`, `GRAPHYARD_LOGIN_ADDRESS_FAILURE_LIMIT` and
`GRAPHYARD_LOGIN_FAILURE_WINDOW_SECONDS`; a nonpositive username limit disables
throttling. Blocked attempts show the standard invalid-credentials form response
and do not check the password. Counters use a separate local-memory cache:
limits apply per process and reset on restart. Use a shared Django cache backend
for the `login_throttle` alias if multiple workers must share limits. Supported
backends are local memory and Memcached, whose atomic increments preserve
expiry; other cache backends are not supported. The local cache holds
up to 10000 keys; each window uses a generation pointer and up to two counters,
and exceeding capacity can evict active throttle state. Already locked
attempts do not create new keys. Address limits and window seconds must be
positive; proxy hops must be nonnegative. Invalid settings abort startup.
`GRAPHYARD_LOGIN_THROTTLE_PROXY_HOPS` defaults to 0 (use REMOTE_ADDR without reading forwarded headers in the throttle).
The shipped `config.wsgi_proxy` Granian wrapper already rewrites REMOTE_ADDR
for trusted loopback proxies; keep hops at 0 with that wrapper. With plain
`config.wsgi` behind a proxy that does not rewrite REMOTE_ADDR, hops 0 shares
one address bucket among all clients of the proxy.
Set it to the number of trusted proxy hops only when direct access to the app
is restricted and those proxies append/replace X-Forwarded-For. With one hop,
the rightmost address is used; spoofed entries to its left are ignored.

### Evaluation publication and metric acceptance

Python and Rust condition evaluators publish only while the captured metric,
filters, thresholds, time windows, staleness policy and enabled state still match.
Edits or disabling a condition during an Influx query leave the previous result
and watermark intact; the next normal evaluation uses the new definition. No
database lock spans the network query, and the newer-attempt fence still applies.

A successful Influx metric write is the ingest acceptance boundary (`202` with the
written count). Subsequent registry, token-usage or heartbeat database failures
log fixed `metrics_ingest_bookkeeping_degraded stage=...` diagnostics rather than
ask clients to resend accepted metrics. When available, the ingest heartbeat is
WARNING with `bookkeeping_degraded=true`; actual metric-write failures remain
`503`. Bookkeeping is best effort and is retried by later ingests, not backfilled.

### UniFi controller transfer policy

Use an absolute HTTP(S) `base_url` for the controller (prefer HTTPS with TLS
verification). Login passwords, cookies and CSRF headers stay on that exact
scheme/host/effective-port origin: cross-origin redirects and scheme changes,
including HTTPS downgrades, are refused. Same-origin redirects remain supported.
Point `base_url` at the final origin rather than a redirecting alias. Query and
fragment syntax (including empty `?`/`#`) is refused before login. `site_id` is a
single literal ASCII component using letters, digits, `_`, `-`, or `.`, except
`.` and `..`; slash, backslash, percent escapes, query/fragment delimiters and
other characters are refused before any credentials are sent. Empty/whitespace
site configuration retains the `default` fallback.

Explicit `port_idx:<n>` and `port_name:<name>` selectors require exactly one
matching port; duplicate matches fail the collection without metric or registry
writes, regardless of controller ordering. Index selectors use ASCII decimal
nonnegative integers and match only JSON integer identities, never booleans,
floats or numeric strings. A name-selected port's optional index must also be a
nonnegative JSON integer; missing/null indices remain supported. A unique name
selects its own port even if other ports have that index. `uplink` reads the device's own uplink telemetry. Its `port_idx` (or
`num_port` when missing/null) must be a nonnegative JSON integer; zero is a valid
identity. Optional port-name enrichment accepts only integer identities and
refuses duplicate matching metadata rather than choosing the first row. Missing
metadata remains supported. Both required B/s directions must be finite and
nonnegative: zero is valid, invalid/missing directions are skipped, and a partial
collection publishes its valid direction with WARNING and accurate counts.

UniFi login and device JSON rejects duplicate members at every depth (including
escaped equivalent keys). Ambiguity and expansion refusals abort authentication,
including auto mode, rather than accepting the legacy empty/non-JSON 2xx fallback.
Before selection, both runtimes admit at most 1,000,000 nodes (containers, member
names and values), 32 container levels and 4,096 items in **each** array (Python
measures them with an iterative scan before decoding, so an over-limit body is
refused without being built; the byte budget below bounds the scan), including
ignored arrays, device lists and port tables. Exact limits are accepted. A large
switch record with a full 48-port `port_table` is roughly 6,000-7,000 nodes, so
sites with well over a hundred such devices fit. Response `name`, `mac`, `speed`
and `rc` fields must be scalars with at most 256 characters as decoded (a long
decimal counts as its float rendering); nested structures are refused before tag
conversion. These fixed work limits supplement the byte/deadline budgets and refuse
the whole collection with the fixed diagnostic `UniFi evidence refused` and no
metric or registry publication. Bodies that are not UTF-8 JSON, contain an integer
beyond Python's 4,300-digit limit or have a syntax error (anywhere in the document,
even after a duplicate member or exceeded limit) keep their diagnostic category
(`collector failure: UnicodeDecodeError`, `ValueError` or `JSONDecodeError`) and
remain "unparseable" for the legacy login fallback. Both runtimes treat input
such as `NaN`, `Infinity` and UTF-16/32 bodies as unparseable (`JSONDecodeError`
or `UnicodeDecodeError`), even though Python's `json.loads` accepts them.

The Python digit pre-scan counts digits as it advances through each numeric
candidate without copying it. Decimal and exponent forms are exempt from the
integer digit limit, and quoted text is skipped. A body with an oversized
integer is still scanned for the limits below before anything is decoded: over a
limit it is reported as that `ValueError` (or as a `JSONDecodeError` if its
syntax is invalid) without being built, and only a body within the limits is
passed to `json.loads` for its exact error. After the digit check, an
iterative scan checks the whole body's syntax and measures nodes, depth and
array items without building Python objects. A valid body over a limit is
refused there; an invalid one is a `JSONDecodeError` ahead of any refusal
(raised by the scan itself once a limit was crossed, so the oversized body is
never decoded). Only bodies within the limits are decoded with the standard
library `json` module, which reports the detailed syntax error of an invalid
body; exponents beyond the float range decode to infinity as in `json.loads`.
Duplicate members (including escaped equivalents) and the `name`, `mac`,
`speed` and `rc` scalar checks need the decoded document and run after it.

Both Python and Rust UniFi collectors apply `max_body_bytes` (default 10 MiB)
to the sum of all login attempts, redirect bodies and device responses.
`total_timeout_seconds` (default three times `request_timeout_seconds`, maximum
86400) covers the whole exchange, including fallback authentication and JSON
parsing. HTTP-only work is canceled before metrics can be written. UniFi asks
for identity encoding and refuses unsolicited compressed responses before
reading/decoding them; controllers must honor `Accept-Encoding: identity`.
These changes take effect only after the web/Python command or rebuilt Rust
collector is deployed/restarted; no rollout is performed by this change.

### Rust HTTP decoder allocation limits

Rust bounded JSON collectors and page probes enforce `max_body_bytes` inside each
gzip/deflate/identity decoding stage, including intermediate stacked encodings,
before growing the output vector. The allowance is cumulative across chunks in a
response; the existing full-probe body count still includes redirect responses.
A tiny cap can reject a stacked encoding whose intermediate representation is
larger than its final payload. Normal compressed and split-chunk transfers remain
supported. Limit failures retain the existing body-limit category. This tighter
preallocation guard is Rust-specific; Python's general HTTP decoders still check
decoded chunks afterward. UniFi uses the separate identity-only policy above.

Rust additionally admits at most four recognized encoding layers before building
any decoders. Every response has a 64 MiB raw-body ceiling, tightened to the
installed decoded allowance plus 64 KiB when smaller, so gzip metadata and
nonproductive input also consume a finite budget. Overflow closes the connection
and refuses successful metric publication. See the [HTTP transport and cookie
admission contracts](docs/agent-rs.md#http-request-header-authority) for exact
limits, explicit Host/Cookie precedence and Rust-specific compatibility changes.

Inventory JSON rejects duplicate object names at every depth, including escaped
equivalents, before storing reports or changing category pointers. Repeated array
entries remain valid. All inventory reader HTML, JSON and SBOM responses carry
`Cache-Control: private, no-store`, including errors and login redirects.

### Admin definition ownership

Collection spec and condition admin pages edit definitions only. Scheduling,
collector results and condition observations are read-only and survive concurrent
runner publications. A signed, row-bound revision detects definition edits since
the page was opened (including secret rotation); conflicts require reloading.
Masked secrets are merged from the current locked spec. The admin holds the row
lock only during its database transaction, with no network work. Definition edits
preserve the last condition observation and watermark; the next scheduled
evaluation uses the new definition, and in-flight old-definition results cannot
publish. A definition edit does not manufacture a healthy observation.

Token admin changes carry a signed revision covering the name, enablement, scope,
binding, credential hash and revocation state. A stale security edit requires a
reload; usage timestamps do not invalidate a page and are never saved by the
form. Registry admin changes save only operator fields (display name, Grafana
URL, enablement and service host assignment where present). Existing registry
identifiers and observed source/last-seen fields are read-only. Identity or
service-host reassignment since opening the page requires a reload. SQLite
writer contention or a conflict at save returns a fixed-text HTTP 409, with no
automatic retry; reload and review the current state before submitting again.

### Observation ordering and query replies

Usage and registry updates recheck their observation watermark in the UPDATE.
Older arrivals cannot move last-seen times backwards or replace newer subject
provenance/service ownership. Equal-time provenance changes keep the first
committed observation. Unchanged rows retain the existing minute/hour refresh
throttles and usage row cap; bound tokens still cannot touch foreign services.

Both query runtimes reject the entire Influx v2/v3 response if a sample has a
missing/wrong metric, differs from any issued dimension/tag filter, or lies
outside the issued half-open range (`start <= timestamp < stop`). Unfiltered
dimensions may differ and sparse or empty series remain supported. A rejected
reply produces an evaluation failure without publishing a partial observed value.

### Shared writer admission

API ingestion and direct Python/Rust writers reject C0/C1 control characters
(including newline, tab, carriage return, NUL and DEL) in raw dimensions and custom
tag keys/values before stripping or normalizing. Literal backslash sequences stay
unchanged. Ordinary line-protocol escaping remains compatible.
Raw subject/host/service identifiers are limited to 128 Unicode characters,
`source_system` to 64, and other dimensions to 256. Each point admits at most 32
custom tags, with 256 characters per key/value, including reserved overrides.
With `INFLUX_API_MODE=auto`, Python and Rust writers admit timestamps only in the
inclusive common InfluxDB v2/v3 range `1677-09-21T00:12:43.145225Z` through
`2262-04-11T23:39:59.999999Z`, at UTC microsecond precision. Out-of-range points
are logged and skipped before writing, including Rust shadow-file writes; only
written points count. Explicit modes retain their existing sink-side checks.
See [timestamp compatibility](docs/agent-rs.md#writer-admission-and-timestamp-compatibility).
Direct writers skip invalid points and preserve valid siblings; API validation
still refuses a malformed batch before sink or registry effects.
The Rust writer additionally refuses the whole batch above 8 MiB encoded request
bytes, including newlines, before sending or appending a shadow file. No partial
chunks or automatic retries are introduced. Input points remain caller-owned;
this bounds additional writer memory, not collector response allocation. The
Python rollback writer does not yet apply this encoded request budget.

Shadow qualification tools require a separate private recorder output, and new
recording sessions reset replay baselines. See the [shadow tool contracts](docs/agent-rs.md#recorder-file-and-restart-contract)
for compatibility and evidence admission.

Rust HTTP cancellation/resolver admission, Flux expansion limits, parser deadlines
and private, locked shadow-file recovery are documented in the
[agent boundary contracts](docs/agent-rs.md#http-cancellation-and-resolver-admission).
Both query runtimes refuse duplicate Flux labels, and both condition evaluators
refuse conflicting values at the same series/timestamp before duration or anchor
selection. Identical duplicate observations remain supported. The Python
evaluator checks adjacent samples in each time-sorted series without copying the
sample list.

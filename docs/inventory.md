# Push inventory pilot

This implementation adds a receive-only software inventory area. It never connects
to producers or executes remote commands. No scheduling or fleet deployment is
installed by this change. Metrics and inventory credentials are separate.

## Endpoints and access

- `POST /v1/inventory`: host-bound inventory writer credential; exactly one full
  envelope, optionally wrapped in a one-element JSON array for Vector.
- `/inventory/`: authenticated overview, with per-host detail and report downloads.
- `GET /v1/inventory/status`: authenticated session or a separate read-only bearer
  credential from `GRAPHYARD_INVENTORY_MONITOR_TOKEN`. Writer credentials cannot read.

The monitoring token is disabled by default. Never distribute it to producers.
Enroll expected hosts explicitly so a machine that never reports is still visible.
Host registry entries must already exist and be enabled. Issue a credential with:

```sh
just manage create_inventory_credential --host studio
just manage create_inventory_credential --host atlas --intermittent
```

The issuance command accepts `--database ALIAS`; otherwise all participating
models must share one write-router alias. Selection, locks, enrollment updates,
retirement and creation stay on that database, and plaintext is printed only
after commit. A replacement failure rolls back retirement and freshness edits.

Issuance/rotation and ingest admission lock the registered host row first, then
access the inventory host, holding the lock through commit. The enabled-credential
recheck under that lock is the admission point: an ingest admitted first commits
before rotation. If rotation or host removal commits before locked reauthorization,
the in-flight credential receives HTTP 401 and the report is discarded.
SQLite uses the configured immediate transaction; PostgreSQL uses the row lock.
A partial unique constraint allows at most one enabled inventory credential per
host, including writes outside this command. A contended command either completes
atomically or returns a retry/conflict error without printing a credential.
Migration `0013_inventory_single_enabled_credential` first checks existing enabled
credentials. If it reports duplicate inventory host IDs, stop and explicitly revoke
the unwanted rows before rerunning migrations. It leaves every credential unchanged
on failure and never prints a digest or secret. The Rust agent requires migration
0015, which comes after 0013: an unresolved duplicate preflight
therefore blocks that agent's startup even though inventory is not an agent table.
Resolve the duplicate rows and complete migrations before adopting that agent. Reversing the migration removes
the constraint without changing credential rows.

Capture stdout securely: the command prints a credential once. Only its SHA-256
hash is stored. The credential contains its row ID plus a random secret. Use
`--rotate` to disable existing credentials and issue a replacement. Rotation
preserves existing host freshness settings unless explicitly supplied. Disabling the
host registry entry or the credential also denies future reports. No login/SSH
credential is involved.

## Report contract, schema 1

```json
{
  "schema_version": 1,
  "host": "studio",
  "snapshot_id": "a5a9bc81-0a8c-4caa-bcfb-29c4cb3db664",
  "observed_at": "2026-09-19T08:00:00Z",
  "collector": "software-estate/1",
  "categories": {
    "packages": {"status": "ok", "items": [{"name": "example", "version": "1.0"}]},
    "units": {"status": "ok", "items": []},
    "containers": {"status": "unsupported", "items": []},
    "applications": {"status": "ok", "items": []}
  },
  "gaps": ["dependency_graph:partial"]
}
```

All four categories must be explicit. Status is `ok`, `error` or `unsupported`;
failed/unsupported categories have no successful items. An error string is optional.
Item objects retain the collector's source-specific metadata, including dependency
requirements. The collector must allowlist sources and avoid secrets; the receiver
cannot infer whether arbitrary text in a producer's metadata contains a secret.
Host identity must match the credential. The envelope rejects unknown fields,
invalid identifiers, naive/future timestamps, excessive nesting and non-JSON numbers.
Inventory ingest caps the body at 2 MiB. A supplied `Content-Length` must
contain ASCII decimal digits and fit the byte limit, or ingest returns 413.
If the received length differs from an admitted declaration, ingest returns
400 before decoding or storing the report. Without a declaration the read is
still bounded by the same byte limit, so the byte cap also bounds decoding;
byte failures return 413. The decoded report may nest at most 16 levels (an
optional one-element Vector array wrapper is removed first and does not count);
deeper reports, duplicate object members, empty bodies and other undecodable
JSON return 400. The base report fixture is 429 bytes, and a 10000-package
variant is 490380 bytes. Large producers must reduce report content to the
byte limit.
The private reverse proxy must enforce a matching body/request-rate limit before
public use.

Reports are stored transactionally in the existing Django database; Influx does
not hold the inventory documents. HTTP 200 means the transaction committed.
For power-loss durability, deployments using SQLite must set
`GRAPHYARD_SQLITE_SYNCHRONOUS=FULL` (the existing application default is NORMAL).
This setting is a rollout prerequisite, not silently changed for existing metrics.
Storage failures return 503 so Vector can retry. 400/401/403/409/413/415 are permanent
problems requiring operator action; do not assume Vector retries these defaults.

UUID snapshot identities accept lowercase, uppercase and hyphenless spellings.
They are normalized to lowercase hyphenated UUIDs before hashing and new storage.
The acknowledgment echoes the submitted spelling so senders can match it exactly.
New report downloads contain the normalized identity; all other source evidence
is preserved.
Existing reports keep their original bytes and digests; on a digest mismatch,
the stored report is compared with only its UUID spelling normalized. Same-content
retries therefore remain duplicates across this transition; changed content is 409.

Equal snapshot identity and canonical content is accepted without another write
or refreshed timestamps. Reusing a retained snapshot identity with other content
returns 409. The writer must preserve snapshot ID across retries. Delayed reports
are stored but cannot replace newer category observations. Host latest and category attempt/success pointers use the same descending order:
observation time, then server receive time, then database row ID. Equal observation
times therefore prefer the later receive time (or larger row ID if both clocks
tie). Failed attempts still retain the last successful category. No server-side refresh of producer time is performed.

A category error updates latest-attempt state while retaining the last successful
category. An empty **successful** category records actual absence. Unsupported
categories and coverage gaps stay visible, not inferred as fully inventoried.
Partial application
probes still mark the entire applications category failed. Producers may attach
`partial_items` only to an `applications` category with `status: error` and empty
`items`. This optional list of objects shares the whole-report nesting and
byte limits with ordinary items. It contains individual probe results,
including their errors and coverage gaps. The private detail page labels these
latest-attempt results incomplete and keeps the last successful observation
separate. Partial evidence does not clear category-error alerts. The preview shows
at most 50 entries with bounded text and up to 10 coverage gaps per entry. Only
list-shaped coverage is previewed; other shapes remain in the full report. The
attempt-specific download retains complete evidence.

Deploy this receiver before enabling the producer policy boolean
`preserve_partial_applications: true`. The producer default is false; old reports
remain valid and unchanged. Older receivers reject `partial_items`. No database
migration is needed: snapshots retain the full validated report and its digest.

## Retention and monitoring

Retain the newest 32 received snapshots per host plus snapshots referenced by
latest category attempt/success. With four categories, at most eight additional
snapshots can be retained. Old unreferenced rows are pruned inside the ingest
transaction. Identity deduplication applies while a snapshot is retained; replay
of an older pruned report can create a historical row again, without advancing
newer category pointers. Keep the database in the existing backup procedure.

The status response enumerates enrolled, enabled hosts, including those with no
reports. A server observation older than the enrollment threshold (default 48 h)
is stale. Intermittent hosts still show age but suppress freshness alerts once
reports exist. Category errors and categories without an attempt require coverage
attention. An explicitly unsupported category counts as an attempt. `summary.total` and
`summary.attention` can be consumed by an existing Nyxmon JSON-Metrics check.
The endpoint exposes separate `summary.delivery_attention` and
`summary.coverage_attention` counts while preserving the combined `attention`.
A never-reporting enrolled host requires delivery attention even when intermittent;
a previously reporting intermittent host shows staleness without a delivery alert.
Coverage counts only hosts with a report; a missing first report is a delivery
problem. A previously reporting host can have both stale delivery and partial coverage.
Each host includes its effective `warning_after_seconds` and `alert_when_stale`.
Monitoring can therefore alarm on failed delivery without hiding known partial
application evidence. Inventory age and receipt age are separate; retries do not
make an old scan fresh.

The response has `schema_version: 1`, a server `generated_at` timestamp and
`Cache-Control: private, no-store`. Host summaries and cached release-source health
come from one database snapshot. Attention totals use that evidence and are
computed after the transaction closes. For enabled cached public sources,
`releases` includes `total`, `attention`, `status`, `max_age_seconds`, and source IDs
with their status and original attempt/success times. Failed, missing, stale/future and invalid
cached versions require attention; no raw diagnostic or credential is returned.
`summary.release_attention` repeats this failure count and `summary.release_total`
the enabled source count. Aggregate release status is `ok`, `attention`, or
`not_configured`; per-source status is `ok`, `failed`, `missing`, `stale`, or
`invalid`. An empty version counts as missing; a future check timestamp counts as
stale. The eight-day freshness budget allows one day beyond the weekly schedule;
a missed weekly refresh should produce one aggregate monitoring alert, rather
than stay silent for another week. An empty registry reports
`status: not_configured`, not healthy operation. A deployment that expects release
comparison must check its expected source count/status as well as zero attention.
The status request neither fetches upstreams nor changes observations. This is
refresh-operation health, not proof all installed software is current. Provision
monitoring separately with the existing read-only credential; producers retain
write-only credentials and cannot query status. For Nyxmon JSON-metrics clients,
the status endpoint also accepts HTTP Basic authentication with the fixed username
`inventory-monitor` and `GRAPHYARD_INVENTORY_MONITOR_TOKEN` as password. Use HTTPS.
The existing Bearer form remains supported; neither form grants ingest, UI session,
administration or report-download access. An empty monitor setting disables both
machine authentication forms. Provision a dedicated random URL-safe monitor
secret, never a writer token or Django login password. Clients send credentials
pre-emptively (Nyxmon/httpx BasicAuth does this); 401 responses intentionally do
not challenge browsers with a Basic login dialog.

The detail view displays metadata as reported and links to full JSON. The
[weekly version comparison](#weekly-version-comparison) has its own page. The
detail view does not resolve all dependency graphs, ingest
large CycloneDX artifacts separately, or provide a Grafana inventory dashboard.
Those remain integration work; existing manual ops-control reports are retained.

## Verification and rollout boundary

Django test-client checks exercise actual routing, authorization, transactions,
large requests, duplicate/conflicting reports, out-of-order/error retention, bounded
history, missing hosts, intermittent devices, HTML escaping and credential rotation.
The local Vector/HTTP outage experiment passed after the user enabled local
execution access: exact reports, retry after 503, disk-buffer recovery after
SIGKILL with the source removed, and retry after a lost response. That test uses
a synthetic HTTP receiver. The real Graphyard integration is now covered by the
repeatable probe below; production TLS/ingress verification remains outstanding.

The producer and Vector files are opt-in local pilot tools in ops-library; manual
preparation is documented in ops-control. The producer and sender files now also
ship byte-equal in ops-deploy (`services/software_estate_publisher/files`), from
where the direct sender probe below takes them; the Vector transport probe and
its Vector configuration still need the ops-library checkout and are not ported. No private receiver destination has been
selected automatically. The removed macmini pilot is not reinstalled. All changes
require the requested independent review before rollout. The user subsequently
selected Pi with openai-codex/gpt-5.6-sol for earlier reviews; Claude Code Opus is
used again for the transport integration.

Current local checkpoint: all 144 Graphyard tests pass, including 28 inventory
checks; migrations are in sync, Graphyard typecheck and direct Ruff checks pass.
The requested Pi review with openai-codex/gpt-5.6-sol completed. Its three findings
were repaired and independently re-reviewed; round 2 is CLEAN within the supplied
scope. No files were skipped or truncated. Redactions concern only synthetic test
credential literals, not the repaired production paths. The initial Claude and
Pi failures were caused by the earlier restricted execution environment and do
not count as reviews. Claude Code with Opus is available again for final review.
Committing this development checkpoint does not deploy a receiving service; live
verification remains outstanding.

Review repairs: credential lookup is inside the retryable storage-error boundary.
Each distinct referenced report is decoded once per host view, shared across
category attempts/successes. The detail page links the latest report even when
all probes failed; older successful reports retain separately labelled links.

The ingest path compares snapshot timestamps and duplicate digests without loading
stored report JSON when digests match. A digest mismatch loads that one report
for the legacy UUID comparison described above. Regression tests cover this for
new and duplicate deliveries, wrong content types, the disabled monitor credential
and invalid freshness settings.

Pilot follow-up: host
revocation needs the ORM in a Django shell, because the admin has no inventory pages.
The freshness policy is set with `create_inventory_credential --rotate
--warning-after-seconds N` (or `--intermittent`), which also rotates the credential.

Final Claude Code Opus review: the ingest-loading warning was fixed and the repair
was re-reviewed. Round 2 contains only two advisory suggestions about possible
future query/reordering changes; no Critical/Warning remains. We retain the current
queries: the endpoint regression explicitly detects any stored-report decoding,
and timestamp comparison precedes retention under the same host transaction lock.
No files were omitted or redacted from the repair review. The advisory result is
accepted for this local checkpoint; it is not a CLEAN verdict or rollout approval.


## Repeatable local transport integration

Run the real receiver and the installed Vector binary in an isolated process:

```sh
just test-inventory-transport
just test-inventory-transport --report /private/path/to/local-report.ndjson
```

Requires the Graphyard development dependencies, Vector already on PATH, and the
matching sibling ops-library checkout (`--library /path/to/ops-library` overrides
that source path). Unlike the direct sender probe, this probe still needs
ops-library: `vector_inventory_config.py` has no ops-deploy copy. The optional report is one schema-1 envelope produced by the
local collector. Only that explicitly supplied report leaves its source directory,
and only towards a new loopback receiver on this same machine.

The probe creates a private temporary directory, explicitly configures Django with
a newly migrated SQLite database and FULL synchronization, and binds two random
127.0.0.1 ports. It never imports the project's normal settings or .env. Generated
credentials and a login account belong solely to this temporary database. Vector
uses the production config generator and directory secret backend; no environment
interpolation override is enabled. The system Vector process stays independent.
Vector uses its default worker count unless the diagnostic `--vector-threads N`
override is supplied. Installed Vector 0.58 on macOS intermittently stalled on
individual small reports until another event or shutdown. Three complete runs with
one worker passed, but a later repeat failed again. One worker is therefore **not**
a reliable workaround; unattended inventory delivery is not approved. The exact
upstream cause is unresolved; the probe must fail when the stall occurs.


Assertions cover a >1 MiB and <2 MiB Unicode report, HTTP 503 retries, SIGKILL plus recovery
from the disk buffer with only the synthetic source removed, a dropped committed
response with idempotent retry, last-success preservation after a failed category,
host binding, revoked writers, a working separate monitor credential that writers
cannot substitute, and actual cookie/CSRF login. With `--report`, an
authenticated download must equal the input JSON exactly, so supply a report with
a lowercase hyphenated snapshot UUID (other accepted spellings are normalized
in new report downloads). A `result.json`, private
HTML captures, database and Vector log remain at the printed artifact path. Treat
that directory as private inventory data; saved HTML is a capture, not a running
service. The probe stops its Vector child and both listeners on exit and removes the
temporary writer secret files. No permanent
service, timer, SSH login or fleet receiver is created.

TLS, ingress body limits, production storage durability and unattended outbox
retention are separate rollout work. Passing loopback tests does not approve those.


Local integration checkpoint (2026-09-19): the complete scenario passed three times
with Vector 0.58 and one worker, including two runs with a real local report. Later runs also verified that missing and empty writer files reject actual
Vector startup. The subsequent single-worker failure supersedes the provisional
workaround recommendation; successful runs do not establish reliable delivery. Artifacts are private and outside the checkout. All 147 application/probe regression
tests and typechecking pass; `just typecheck` now includes the probe's function
bodies. The opt-in probe is intentionally separate from the fast offline suite.


Transport-probe review closure: Claude Code Opus re-reviewed the repairs. All
required findings are resolved or disproved by direct checks; round 3 has only
conditional suggestions about hypothetical mutable status elements or an empty
initial error placeholder. Status elements are integers and no such placeholder
exists, so neither change is needed. The actual Just recipe passed argument-forwarding
checks both without arguments and with a filename containing spaces on macOS.
Review bundles were complete and unredacted. This is an advisory closure, not a
CLEAN verdict or transport acceptance: the intermittent Vector stall remains open.

## Direct sender integration (preferred inventory transport)

The local inventory path now has a source-run stdlib HTTPS sender. The probe
takes it from the sibling ops-deploy checkout
(`src/ops_deploy/services/software_estate_publisher/files/send.py.txt` with
`emit`, `collect`, `outbox` and `publish`, byte-equal to the former ops-library
role files) and copies the five files as `.py` modules into `sender/` of its
private temporary directory; no ops-library checkout is needed. Existing Vector log
and metric routes remain unchanged. Production inventory deployment and weekly
local scheduling are separate rollout steps; no new service is installed here.

Run `just test-inventory-sender` to exercise that sender against real Graphyard
WSGI routes in a fresh private SQLite FULL database on loopback. It never loads
the normal application settings or `.env`, never touches an existing DB, and
requires no Vector binary. `--ops-deploy /path/to/ops-deploy` selects another
checkout; `--library /path/to/ops-library` still runs the legacy
`roles/software_estate/files` in place. A missing or incomplete source (any of
the five modules) fails the
probe before Django is configured and is recorded in `result.json`.
The probe uses synthetic reports and short-lived local credentials. It removes
its credential file and stops its listeners on completion, retaining private
`result.json` and DB artifacts under the printed temporary directory.
This new probe records `listeners_stopped` for its own listener threads; sender
subprocesses are awaited (and killed/reaped by `subprocess.run` on timeout).
The older Vector probe retains its existing `processes_stopped` field.

Coverage includes >1 MiB and <2 MiB Unicode reports, a real 503 rejection followed by a new
sender process, a lost reply after commit followed by idempotent replay, delayed
snapshots/category errors, package removal, host-binding rejection and credential
revocation. The retry test first verifies persistent backoff, then advances only
its private fixture's eligibility time rather than waiting an hour. The sender's
tests in ops-library (`tests/test_software_estate.py`, not ported to ops-deploy)
additionally exercise 429, invalid acknowledgments, TLS,
process termination, capacity, file permissions and concurrent invocations.

The sender removes a report only after HTTP 200 with `status: stored`, matching
`snapshot_id` and boolean `duplicate`. Both first delivery and duplicate delivery
use this contract. Rejected reports remain on disk and do not obstruct other
eligible reports; network/429/5xx retries are deferred persistently. It sends no
commands and has no SSH functionality. The earlier Vector probe remains available
as a diagnostic for its unresolved inventory-specific low-traffic stall.


## Application evidence view

`/inventory/<host>/applications/` provides an authenticated, read-only view of
already received application data. Open **Applications** on the host overview or
**Applications, versions and dependencies** on its report. No producer contact,
new scan, upstream API request or software upgrade occurs when reading this page.

The view distinguishes installed/running versions, service presence/state, Git
commit/dirty state and installed Python dependency metadata. macOS bundle entries
are expanded into individual applications. All named applications are searchable
by name with 20 entries per page. The search compares names case-insensitively
before building macOS bundle rows, and the observed total counts entries before
filtering. Unnamed entries remain available without a search filter. Failed or
malformed bundle scans retain an explicit diagnostic row. The query is limited
to 100 characters. Missing fields remain Unknown, Not verified or Not assessed.

When an application attempt fails, partial evidence is labelled incomplete. If
there is no usable partial evidence, the last successful application snapshot is
labelled historical, with its own age and download link. A fresh host report never
makes that older evidence current. Latest-attempt downloads remain separate.
An empty application list does not establish absence of installed software.

Update findings display only reported cached APT comparisons; cache age is unknown.
A false update flag means no newer cached candidate, not proof of currentness.
There is no upstream comparison for other applications in this view. Python
requirements are declarations from installed metadata; optional activation and a
complete dependency graph remain unverified. This page is not a complete SBOM.

Each page projects at most 20 applications, with bounded text, ten coverage gaps,
ten cached package comparisons, and ten Python packages with five requirements
each. Counts and the exact source-report download expose the full evidence. Nested
report values are shape-checked and rendered as escaped text, never executable HTML
or external links. Malformed coverage and comparison shapes are labelled explicitly. Unknown nested
shapes do not manufacture success or versions.

## Python SBOM downloads

The application view links to an authenticated, read-only CycloneDX 1.6 JSON
export when an application has successful Python distribution metadata. The URL
`/inventory/<host>/<snapshot-id>/python-sbom/?application=<exact-id>` pins the
export to an immutable received report, including historical or partial reports.
It never contacts a producer or upstream service. Writer tokens cannot download
it; a normal reader session is required. Missing snapshots return 404; missing,
ambiguous or malformed Python/application evidence returns 422.

The export includes **all** reported Python distributions, normalized PyPI package
URLs, original installed metadata (including declared requirements and license
text) as properties, source report digest, snapshot ID, collector and observation
time. Serial identity is deterministic for this export format and exact evidence.
`EXPORT_VERSION` identifies the export contract in tool provenance and serial
identity; bump it when changing the exported meaning or structure.
Git/coverage/runtime evidence is retained as source properties. Application and
category failure states remain explicit even if their Python sub-probe succeeded.

This is an **incomplete, package-only SBOM**. It does not establish artifact
identity, file hashes, active dependency edges, license compliance, update status
or vulnerability status. OS/native/frontend/container contents are outside its
scope. Requirement extras/markers are not evaluated; declared licenses are not
promoted to validated SPDX licenses. No empty dependency graph is invented.
Duplicate normalized package names are rejected rather than merged. An empty
successful package list produces an explicitly incomplete empty package inventory.
Download time does not refresh the observation. Exact source JSON remains available.

Export code uses the standard library only. Tests validate documents with the
CycloneDX project's strict 1.6 JSON schema validator (a development dependency):
<https://cyclonedx-python-library.readthedocs.io/en/stable/autoapi/cyclonedx/validation/json/>.

## Recorded software-health observations

An application's optional `software_health` subprobe carries an allowlisted local
observation from the existing software-live monitor. The view shows the source
observation time, OS support/PostgreSQL/Traefik verdicts and versions, and APT
security-update counts. These are recorded results, not a receiver-side query.
The receiver never contacts producers or monitoring endpoints.

Host identity, schema, timestamp and nested display shapes are checked. An absent,
malformed, future or already-stale-at-collection source is unavailable. An
observation older than 30 minutes when viewed has an explicit historical banner;
weekly inventory collection does not make monitoring current. Unknown APT status
or stale indexes yields an unknown count, never zero. A known count only concerns
the distribution security repositories observed by that monitor, not all software.
Source errors and inventory coverage gaps remain separate from recorded warning
verdicts; a successfully read warning is still a warning. The report download keeps
the exact underlying observation and its timestamp.


## Weekly version comparison

`/inventory/versions/` is a session-authenticated, paginated comparison of installed
application/Python/Homebrew observations with explicit public release sources.
It supports host, component/application and finding filters. Each row links the
immutable source report and the release API, showing both observation times.
The page never makes outbound requests and never modifies host reports.
The release cache, host list and every category pointer and report shown come from
one short database snapshot, so
a concurrent ingest or pruning cannot mix report generations or drop a host's
evidence mid-render; rendering holds no transaction. The page loads reports
referenced by the applications and packages category pointers. Pointers and
reports are batched with a constant number of queries regardless of fleet size,
each referenced report is decoded once, and a host filter reads only that host's
evidence.
Within the page request, rows that use the same release source share its URL,
cache status and parsed upstream version. Installed versions and observation
ages are evaluated for each row.

`refresh_inventory_releases --file /etc/graphyard/inventory-releases.json` refreshes
a separate database cache. The registry is an array of `{kind, project, targets}`;
each target has `{kind, name}`. Sources support `pypi`, `github`, `brew` (formulae),
and target kinds are `python`, `application`, `brew`. Registry identifiers are
validated; URLs are constructed for fixed public HTTPS endpoints. Inventory content
cannot register sources, select destinations, or send private package names outward.
Cached success belongs to the complete source definition (`kind`, `project` and
`targets`). Changing it atomically clears the version, success/attempt timestamps
and error before looking up the replacement, even inside the freshness window.
Registry synchronization leaves enabled rows with unchanged definitions untouched.
Registry replacement disables all removed, enabled sources in one filtered
update and preserves their evidence while disabled. Re-enabling a source clears
its version, success/attempt timestamps and error, even when the definition is
identical. Comparisons require a successful lookup after reactivation. A
continuously enabled, unchanged definition retains last-good evidence on lookup
failure. Results
publish only while their registry generation and enabled definition still match,
with the attempt-time fence retained. A newer refresh fences older in-flight
successes and failures, including removal/re-enable and A → B → A edits, even
with equal wall-clock timestamps. Network I/O stays outside database transactions.

Release endpoints must return HTTP 200 without a `Content-Range` header.
Graphyard refuses other statuses and range-marked responses before reading the
body. Requests ask for `Accept-Encoding: identity`; a compressed reply, or one
declaring a `Content-Length` above 16 MiB (or an invalid one), is refused before its
body is read. A declared length uses ASCII decimal digits, with leading zeroes
allowed. Before decoding, Graphyard requires the received byte count to match
any declaration. With or without this header, each body is bounded to 16 MiB.
A chunk that would cross the limit is refused before buffering. A length mismatch
or excessive JSON nesting counts as a lookup failure for that source. Later
sources are still checked while time remains.
Each source has a 60-second monotonic elapsed budget. The whole refresh has a
300-second monotonic budget from entry, including registry replacement. The
command checks the remaining budget before each lookup and caps that source's
deadline and HTTP operation timeout to the remaining run allowance. The
request deadline cancels an in-progress body read when the elapsed budget runs
out and closes the response. The normal HTTP operation timeout is 20 seconds.
Elapsed checks also cover response validation and JSON parsing. Database work and
cleanup run to completion. Failure to close the HTTP client attempts to log
`Inventory release HTTP client close failed`. Even if writing that warning
fails, completed counts and the final registry generation check determine the
refresh result, or the original refresh error propagates.
A source that exhausts its allowance records a bounded lookup failure and retains
last-good evidence for the unchanged definition. After acquiring the publication
fence, the refresh checks the run deadline before accepting a successful result.
A success at or beyond that deadline and later sources needing a lookup count as
skipped. Skipping leaves the version, error and timestamps of unchanged,
continuously enabled definitions untouched. Changed or reactivated definitions
remain invalidated even if their new lookup is skipped. After expiry, the
command reads the remaining cache statuses together to distinguish fresh hits
from skipped lookups. Output reports failed and skipped counts; any skipped sources
make the command incomplete with a nonzero exit status. Rerun normally to resume
(still-fresh successes are skipped without network requests). The refresh tries
never-attempted sources first, then sources with the oldest attempt timestamps,
using configuration order for ties. This gives due sources left waiting by an
incomplete run priority over recent attempts. `--force` also rechecks fresh
sources and uses the same ordering and deadlines.
HTTP redirects, proxy environment settings, prereleases/dev/local versions, yanked
PyPI releases, disabled formulae and oversized responses are refused. No GitHub
credential is used; rate limits appear as failed checks. A PyPI response must
provide a project name as a string that matches the registered project after
normalization. The latest release must have at least one non-yanked artifact.
The lookup does not run a compatibility resolver.
Release response JSON rejects duplicate object members and the nonstandard
literals `NaN`, `Infinity` and `-Infinity` at every depth, including in ignored
metadata. Duplicate names are refused even when written with different escapes
or paired with identical values. Repeated array entries remain supported. Invalid
JSON records a private, fixed-text lookup failure. The prior successful version
and timestamp survive, and independent sources continue.

The explicit registry defines package identity; matching a distribution name is not
proof of its original download registry. Private/repacked distributions must not be
mapped to public packages unless that identity is intended by the operator.

The weekly job refreshes sources at least six days old, leaving margin for
request duration and timer jitter; a failed lookup retains the prior version
and successful timestamp but forces unknown status. Both source and installation
must be no more than eight days old and not future-dated to compare. Source health
and version comparison use the same cache rules. An empty cached version or absent
success timestamp is missing evidence. Failed, stale and invalid evidence each
have their own explanation, and the views retain the source timestamps. Historical
fallback reports remain unknown. If an application probe failed, its application
and Python package findings are unknown even when its nested Python probe succeeded.
The rows still show the observed versions and link to the source report. When the
entry reports `status: error` and its release evidence is current, the reason names
the failed application probe; release-source problems (no registered source, failed,
missing, stale or invalid release evidence) keep their own reason. Successful
application entries within partial reports can still be compared, with explicit
partial-basis markers and host coverage notes. Exact version matches mean only a
match to that checked stable release; an installed version ahead of the source is
distinct.
Python package versions use PEP 440 ordering. Homebrew excludes rebuild suffixes
and formula revisions; casks and arbitrary OS versions have no upstream comparator.
APT comparisons retain their locally recorded candidate and explicitly unknown
index age. No Debian epoch/revision is compared to a GitHub semantic version.

A weekly systemd oneshot can run as the existing Graphyard account. It needs only
public HTTPS access and its existing database rights, no producer access. Refreshes
are serialized by a private `.inventory-releases.lock` next to the Django database;
rsync must exclude that lock from both deletion and replacement. A writer acquires
the lock before opening the registry file and holds it through validation and
refresh. A read or validation failure releases the lock for the next invocation. To review a registry
edit on the Graphyard host, run the following in order:

```sh
just manage refresh_inventory_releases --file /etc/graphyard/inventory-releases.json --check
just manage refresh_inventory_releases --file /etc/graphyard/inventory-releases.json --plan
just manage refresh_inventory_releases --file /etc/graphyard/inventory-releases.json
```

All three modes accept registry files up to and including 1 MiB. Each JSON
field may appear only once per object, including within a target. Remove the
repeated field before retrying. Rejection precedes database access and lookups.

`--check` validates the file alone. `--plan` also reads the current database
and lists changed source IDs, including which cached evidence the refresh will
clear. Both previews skip lookups and leave the cache, generation and refresh
lock untouched. On a WAL database, SQLite may create its usual `-wal` and
`-shm` companion files when opening a reader. The last command applies the
registry file and checks due sources. Another
refresh or file edit between preview and execution can change the outcome.

`--force` bypasses the cache age for an operator acceptance check. Removed sources
are disabled on the next valid refresh; invalid configuration changes nothing.
Registry generations alone order publication, including forced refreshes after
a backward wall-clock adjustment. Wall times remain observation/freshness data;
future-dated evidence is still unknown for comparison. An older in-flight generation
cannot publish even if its wall time is later. A current result that cannot update
its enabled, matching source counts as skipped and makes the command incomplete.
A disabled timer retains previous cache rows, which become stale normally.

Apply migration 0009 before serving this page. Rollback can disable the timer and
revert the application code while retaining the additive cache table and all source
reports. Back up SQLite consistently; do not replace a running database file.

Source contracts: [PyPI JSON API](https://docs.pypi.org/api/json/),
[GitHub latest release API](https://docs.github.com/en/rest/releases/releases#get-the-latest-release),
[Homebrew API](https://formulae.brew.sh/docs/api/).


## Related systemd units

Application evidence can include an optional `related_units` projection from the
collector's unit inventory in the same snapshot. The application page displays
these explicit worker/runtime bindings under their existing application; it does
not count them as separate application entries. Unit states retain the report's
source time and partial/historical/stale labels. Active can include completed
oneshot jobs and is not a whole-stack health check, dependency proof or image ID.

The bounded presentation accepts up to 32 unique exact `.service` names, each up
to 200 characters (`[a-zA-Z0-9_.@-]+\.service`), and state strings up to 40 characters.
This is the same allowlist as the producer; escaped or colon-bearing unit names
require a deliberate contract extension. Empty row lists display "No related
units recorded" alongside their source status and never establish complete
coverage. The current producer omits the field when its configured binding list
is empty. Malformed input displays
an explicit evidence error rather than an empty success. If the unit inventory
status is error/unsupported, every state is shown as unknown even if uploaded rows
claim active. A missing unit is not-observed, not proof of absence. Older reports
without this field show no related-unit section and acquire no inferred bindings.
Rendering performs no collection, outbound lookup, database mutation or current
unit-inventory join; downloading the source report retains the exact evidence.


Credential migration and concurrency checks use synthetic fixtures on SQLite and
PostgreSQL. For an isolated PostgreSQL test database (never a real service DB):

```bash
GRAPHYARD_TEST_DATABASE_URL=postgres://graphyard_test@127.0.0.1:5432/graphyard_test \
  uv run --with 'psycopg[binary]==3.2.10' pytest -q \
  --ds=config.settings.postgres_contract \
  tests/test_inventory_credential_lifecycle.py tests/test_inventory_admission.py \
  tests/test_inventory_migration_alias.py tests/test_inventory_projection.py
```

Run these files locally to check row-lock admission, retry identity and inventory
read snapshots on PostgreSQL.
The normal suite uses SQLite; the Rust agent's production store remains SQLite-only.

Migration alias tests run 0012→0013 against two isolated databases on the selected
backend. Default-database duplicates must not affect a clean secondary migration;
secondary duplicates refuse without changing credentials, and explicit correction
permits a retry that installs the constraint on that secondary database.

The SBOM contract tests validate both complete and partial application exports
against the local CycloneDX 1.6 schemas bundled by `cyclonedx-python-lib` 11.12.0
(pinned with hashes in `uv.lock`). Its public `JsonStrictValidator` resolves schema
references from bundled resources without network access. The oracle additionally
checks component references and every provenance property against the exact
synthetic snapshot: JSON Schema alone does not enforce `bom-ref` referential
integrity. Invalid component types, dangling references and swapped provenance
are rejected by counterfactual tests; normalized duplicate packages remain refused.
Run `uv run --frozen pytest tests/test_inventory_sbom.py` offline after dependencies
are installed. This is contract coverage, not a new exporter format.

Release registry refreshes reserve a monotonic database configuration generation
before policy replacement. A delayed, superseded refresh cannot re-enable removed
sources or restore old target mappings, even when the newer registry is empty.
Policy replacement and each result publication briefly lock the same generation
row. Results from an obsolete generation cannot publish; they retain their
separate attempt-time fence and never change enablement or targets. Superseded
policy refreshes return without fetching, reporting their sources as skipped.
Before each due lookup, the refresh checks whether it still owns the registry
generation. If a newer refresh takes over after that check, the publication
fence still discards the in-flight result. The superseded run stops, counts
remaining due lookups and any discarded success as skipped, and reports the run
incomplete. Fresh cache hits keep their timestamps and an in-flight failure
still counts as failed. The generation is checked once more before a
refresh returns: a newer refresh that started at any point before then (also while
only fresh cache hits were walked, or after every due result was published) makes
the run incomplete with a nonzero exit; rerun the command.
No database lock spans public-source I/O.


## Coherent inventory reads

The inventory index, monitoring status and application page use database
projections for timestamps, category attempt statuses, last-success item counts
and latest gaps. The application page loads the applications category payload
from its latest attempt and last successful snapshot. Host detail still
materializes full reports. Historical successes remain visible when the newest
category failed. Partial evidence does not replace successful items.

All pointer/report reads complete inside a short database snapshot before rendering or
serialization. SQLite uses the configured `BEGIN IMMEDIATE` transaction, briefly reserving the
database writer; concurrent ingests may return retryable HTTP 503 and succeed
after the read completes. PostgreSQL uses an outermost read-only
repeatable-read transaction. Projection callers must not nest PostgreSQL reads in an
ordinary application transaction (Django's durable transaction guard refuses this).
An ingest that rotates pointers and prunes reports concurrently cannot produce missing
coverage in a previously complete generation. Empty hosts and disabled-host filtering
retain their existing behavior.

Inventory JSON rejects duplicate object names at every depth, including escaped
equivalents, before storing reports or changing category pointers. Repeated array
entries remain valid. All inventory reader HTML, JSON and SBOM responses carry
`Cache-Control: private, no-store`, including errors and login redirects.

### Projection clock

The application response captures one timestamp at entry and uses it for host
freshness, application-observation freshness and every software-health row. A
clock step during projection cannot change the verdict between rows or helpers.
The application observation notice and version comparisons both require a
nonnegative observation age within their respective freshness limits.
Health source time remains distinct from report observation time; persistence
keeps its own receive/observation timestamps. Rendering is read-only.

### Freshness setting admission

`--warning-after-seconds` and the InventoryHost model validators accept 60 through
2,147,483,647 seconds inclusive, the portable PositiveIntegerField range. Invalid
CLI values fail before any database query, credential retirement or secret output.
Rotation without the option preserves the existing policy. Migration 0016 records
the shared validators; it does not change the storage type or rewrite existing
policies. Existing out-of-range policies need an explicit operator correction.

//! `influx.py:write_points` (PLAN.md section 6.4): normalise, build the line
//! protocol batch, `POST /api/v2/write` as `influxdb-client` 1.50.0 does
//! with `SYNCHRONOUS` write options.
//!
//! The request (pinned by `fixtures/line_protocol.json` from the Python
//! client talking to a recording server): `POST
//! <INFLUX_URL>/api/v2/write?org=<INFLUX_ORG>&bucket=<INFLUX_BUCKET>&precision=ns`
//! with the query encoded like `urllib.parse.urlencode`, the headers
//! `Accept-Encoding: identity`, `Content-Type: text/plain`, `Accept:
//! application/json`, `Authorization: Token <token>` and the client's
//! `User-Agent`, the lines joined with `\n` as body. One request per call,
//! a fresh connection (the Python client is closed after each call), no
//! retries, no redirects, no proxy from the environment. The timeout
//! is an inactivity timeout. Independently, the whole write exchange is
//! limited to 30 seconds and 64 KiB decoded response data. Over-budget writes
//! have uncertain acceptance and are never replayed. Error diagnostics are
//! limited to 1 KiB. Ordinary 2xx responses succeed after the bounded read.
//!
//! Validation and reserved-key log records come first. If any points remain,
//! configuration is checked before the normalization rejection summary. The
//! summary precedes the HTTP request or shadow-file append.

use std::fmt;
use std::fs::{File, OpenOptions};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use graphyard_core::line_protocol::{PreparedWrite, prepare_auto_write, prepare_write};
use graphyard_core::logline::{LogEvent, LogLevel};
use graphyard_core::model::MetricPoint;
use graphyard_core::pycompat::{PyError, py_float_repr, py_str_repr};
use graphyard_core::settings::{InfluxApiMode, Settings};
use graphyard_core::utc::UtcDateTime;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::header::{
    ACCEPT, ACCEPT_ENCODING, AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue, USER_AGENT,
};
use reqwest::{StatusCode, Url};

use crate::config::{
    INVALID_AUTHORIZATION_HEADER, InfluxClientConfig, InfluxConfigurationError, RequestTimeout,
};

/// The `User-Agent` of `influxdb-client` 1.50.0, kept for a zero-change
/// cutover like the collectors' `python-httpx/0.28.1` (PLAN.md 6.1).
pub const USER_AGENT_VALUE: &str = "influxdb-client-python/1.50.0";

/// Maximum decoded response bytes, including successful writes.
pub const WRITE_MAX_BODY_BYTES: usize = 64 * 1024;
/// Whole-exchange deadline, independent of inactivity timeouts.
pub const WRITE_TOTAL_TIMEOUT: Duration = Duration::from_secs(30);
pub(crate) const ERROR_DIAGNOSTIC_BYTES: usize = 1024;

/// Open the final component without following links or blocking on a FIFO.
#[cfg(unix)]
fn open_shadow_file(path: &Path) -> std::io::Result<File> {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .append(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.nlink() != 1 {
        return Err(std::io::Error::other(
            "shadow output must be a regular file with one link",
        ));
    }
    // Apply through the admitted descriptor, never through the pathname.
    file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    Ok(file)
}

#[cfg(not(unix))]
fn open_shadow_file(_path: &Path) -> std::io::Result<File> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "private shadow output requires Unix file semantics",
    ))
}

/// The write path of the v2 API.
pub const WRITE_PATH: &str = "/api/v2/write";

/// `urllib.parse.quote_plus`: everything but ASCII letters, digits and
/// `_.-~` is percent-encoded (UTF-8), the space becomes `+`.
const QUOTE_PLUS: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'_')
    .remove(b'.')
    .remove(b'-')
    .remove(b'~')
    .remove(b' ');

pub(crate) fn quote_plus(text: &str) -> String {
    utf8_percent_encode(text, QUOTE_PLUS)
        .to_string()
        .replace(' ', "+")
}

/// A failed `write_points`: what Python raises, by class.
#[derive(Debug)]
pub enum WriteError {
    /// `InfluxConfigurationError` of `_build_client` (P1 text).
    Configuration(InfluxConfigurationError),
    /// `ValueError`/`OverflowError` of the request timeout (`urllib3`,
    /// CPython).
    Timeout(PyError),
    /// The client's `ApiException` for a non-2xx answer, or with status 0
    /// for a TLS failure (P2 text).
    Api { status: u16, message: String },
    /// A urllib3 exception before or during the exchange (P2 text):
    /// `URLSchemeUnknown`, `LocationParseError`, `NewConnectionError`,
    /// `NameResolutionError`, `ConnectTimeoutError`, `ReadTimeoutError`,
    /// `ProtocolError`, `UnicodeDecodeError` for a body that is not UTF-8,
    /// or `ValueError` for a header value http.client rejects.
    Transport {
        class: &'static str,
        message: String,
    },
}

impl WriteError {
    /// `type(err).__name__` of the Python exception.
    pub fn python_class(&self) -> &'static str {
        match self {
            Self::Configuration(_) => InfluxConfigurationError::PYTHON_CLASS,
            Self::Timeout(err) => err.python_class(),
            Self::Api { .. } => "ApiException",
            Self::Transport { class, .. } => class,
        }
    }
}

impl fmt::Display for WriteError {
    /// `str(err)`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Configuration(err) => err.fmt(f),
            Self::Timeout(err) => err.fmt(f),
            Self::Api { message, .. } | Self::Transport { message, .. } => f.write_str(message),
        }
    }
}

impl std::error::Error for WriteError {}

impl From<InfluxConfigurationError> for WriteError {
    fn from(err: InfluxConfigurationError) -> Self {
        Self::Configuration(err)
    }
}

/// Hand a record of the pure code to the `log` facade.
fn emit(event: &LogEvent) {
    match event.level {
        LogLevel::Info => log::info!("{}", event.message),
        LogLevel::Warning => log::warn!("{}", event.message),
        LogLevel::Error => log::error!("{}", event.message),
    }
}

/// The Python client warns once per process (`warnings.warn`,
/// `SyntaxWarning`, default filter) about a measurement starting with `#`.
static HASH_MEASUREMENT_WARNED: AtomicBool = AtomicBool::new(false);

fn warn_hash_measurement(measurement: &str) {
    if measurement.starts_with('#') && !HASH_MEASUREMENT_WARNED.swap(true, Ordering::Relaxed) {
        log::warn!(
            "SyntaxWarning: The measurement name '{}' start with '#'. The output Line protocol will be interpret as a comment by InfluxDB.",
            graphyard_core::logline::escape_log_value(measurement)
        );
    }
}

/// Build an HTTP client: HTTP/1.1, no redirects, no retries, no proxy, no
/// idle connections, TLS with the system trust store (D-12); `timeout` is
/// the connect timeout and the per-read inactivity timeout.
pub(crate) fn build_client(timeout: Option<Duration>) -> Result<reqwest::Client, reqwest::Error> {
    // reqwest is built without a provider of its own and panics without one.
    crate::install_crypto_provider();
    let mut builder = reqwest::Client::builder()
        .http1_only()
        .http1_title_case_headers()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .no_proxy()
        .pool_max_idle_per_host(0);
    if let Some(timeout) = timeout {
        builder = builder.connect_timeout(timeout).read_timeout(timeout);
    }
    builder.build()
}

/// The InfluxDB write client. One per process; every write uses a new
/// connection, like the Python client that is closed after each call.
/// reqwest sets read timeouts per client, so the client is built for the
/// timeout in use and kept until the timeout changes.
///
/// [`InfluxWriter::to_file`] is the shadow mode of `--influx-write-file`
/// (PLAN.md 3.1): every batch that would be posted is appended to a file
/// instead and no write request is ever built.
#[derive(Debug)]
pub struct InfluxWriter {
    clients: Mutex<Option<(Option<Duration>, reqwest::Client)>>,
    file: Option<Arc<tokio::sync::Mutex<crate::shadow::ShadowFile>>>,
    total_timeout: Duration,
    max_body_bytes: usize,
}

impl InfluxWriter {
    /// A writer with a client for the default timeout (10 s); a write with
    /// another timeout builds its own client.
    ///
    /// # Errors
    /// When reqwest cannot build the client (TLS setup).
    pub fn new() -> Result<Self, reqwest::Error> {
        let timeout = Some(Duration::from_secs(10));
        let client = build_client(timeout)?;
        Ok(Self {
            clients: Mutex::new(Some((timeout, client))),
            file: None,
            total_timeout: WRITE_TOTAL_TIMEOUT,
            max_body_bytes: WRITE_MAX_BODY_BYTES,
        })
    }

    /// The shadow writer: opens (creates) `path` for appending. Every batch
    /// goes through the same normalisation, log records, configuration,
    /// timeout and URL checks as a real write, then is appended as a
    /// `# write <utc> points=<n> bytes=<b>` header, line protocol and matching
    /// commit trailer, then synced and counted. No HTTP client is built.
    ///
    /// # Errors
    /// When the file cannot be opened.
    pub fn to_file(path: &Path) -> std::io::Result<Self> {
        let file = open_shadow_file(path)?;
        Ok(Self {
            clients: Mutex::new(None),
            file: Some(Arc::new(tokio::sync::Mutex::new(
                crate::shadow::ShadowFile::new(file),
            ))),
            total_timeout: WRITE_TOTAL_TIMEOUT,
            max_body_bytes: WRITE_MAX_BODY_BYTES,
        })
    }

    /// Override transfer budgets for synthetic tests.
    pub fn with_response_limits(mut self, total_timeout: Duration, max_body_bytes: usize) -> Self {
        self.total_timeout = total_timeout;
        self.max_body_bytes = max_body_bytes;
        self
    }

    /// The client for `timeout`, built when it differs from the cached one.
    fn client(&self, timeout: Option<Duration>) -> Result<reqwest::Client, reqwest::Error> {
        let mut cached = self
            .clients
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if let Some((cached_timeout, client)) = cached.as_ref()
            && *cached_timeout == timeout
        {
            return Ok(client.clone());
        }
        let client = build_client(timeout)?;
        *cached = Some((timeout, client.clone()));
        Ok(client)
    }

    /// `write_points(points)`: the number of points written.
    ///
    /// Logs the validation and reserved-key records, then writes the valid
    /// points; `Ok(0)` without a request when there is nothing valid.
    ///
    /// # Errors
    /// See [`WriteError`]; the points were then not written (as far as the
    /// client knows).
    pub async fn write_points(
        &self,
        settings: &Settings,
        points: &[MetricPoint],
    ) -> Result<u64, WriteError> {
        if points.is_empty() {
            return Ok(0);
        }
        let prepared = if settings.influx_api_mode() == InfluxApiMode::Auto {
            prepare_auto_write(&settings.influx_measurement, points)
        } else {
            prepare_write(&settings.influx_measurement, points)
        };
        // An oversized batch carries exactly one `metrics_write_rejected
        // category=request_bytes` event; log it before refusing the request.
        for event in &prepared.events {
            emit(event);
        }
        if prepared.request_too_large {
            return Err(WriteError::Transport {
                class: "ValueError",
                message: "metric write exceeds 8 MiB request byte limit".into(),
            });
        }
        if prepared.is_empty() {
            if let Some(event) = prepared.rejected_event() {
                emit(&event);
            }
            return Ok(0);
        }
        let config = InfluxClientConfig::from_settings(settings)?;
        warn_hash_measurement(&settings.influx_measurement);
        if let Some(event) = prepared.rejected_event() {
            emit(&event);
        }
        match &self.file {
            Some(file) => append_batch(file, &config, settings, &prepared).await?,
            None => self.post(&config, settings, &prepared).await?,
        }
        Ok(prepared.written() as u64)
    }

    /// `write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=…)` for
    /// a prepared, non-empty batch.
    async fn post(
        &self,
        config: &InfluxClientConfig,
        settings: &Settings,
        prepared: &PreparedWrite,
    ) -> Result<(), WriteError> {
        tokio::time::timeout(
            self.total_timeout,
            self.post_exchange(config, settings, prepared),
        )
        .await
        .unwrap_or_else(|_| Err(budget_error("write", "total deadline", &[])))
    }

    async fn post_exchange(
        &self,
        config: &InfluxClientConfig,
        settings: &Settings,
        prepared: &PreparedWrite,
    ) -> Result<(), WriteError> {
        let timeout = config.request_timeout().map_err(WriteError::Timeout)?;
        let url = write_url(&config.host, &settings.influx_org, &settings.influx_bucket)?;
        let target = Target::of(&url);
        let client = self
            .client(timeout.map(|timeout| timeout.duration))
            .map_err(|err| WriteError::Transport {
                class: "ValueError",
                message: format!("Invalid client configuration: {}", root_cause(&err)),
            })?;
        let request = client
            .post(url.clone())
            .header(ACCEPT_ENCODING, "identity")
            .header(CONTENT_TYPE, "text/plain")
            .header(ACCEPT, "application/json")
            .header(AUTHORIZATION, authorization(&config.token)?)
            .header(USER_AGENT, USER_AGENT_VALUE)
            .body(prepared.body());
        let response = request.send().await.map_err(|err| {
            let error = transport_error(&err, &target, timeout);
            if err.is_connect() {
                error
            } else {
                uncertain_write(error)
            }
        })?;
        let status = response.status();
        log_failed_response(status);
        let headers = diagnostic_headers(status, response.headers());
        // Complete the bounded transfer before crediting a successful status.
        let body = bounded_body(response, self.max_body_bytes, "write", &target, timeout).await?;
        if status.is_success() {
            return Ok(());
        }
        let body = String::from_utf8_lossy(&body[..body.len().min(ERROR_DIAGNOSTIC_BYTES)]);
        Err(WriteError::Api {
            status: status.as_u16(),
            message: api_exception_text(
                status,
                &headers,
                &body[..body.floor_char_boundary(ERROR_DIAGNOSTIC_BYTES.min(body.len()))],
            ),
        })
    }
}

/// One line per answered request that failed. Successful ones are not logged:
/// the agent's per-minute summaries cover them.
pub(crate) fn log_failed_response(status: StatusCode) {
    if !status.is_success() {
        log::info!(
            "Influx HTTP response: method=POST status={}",
            status.as_u16()
        );
    }
}

fn diagnostic_headers(status: StatusCode, headers: &HeaderMap) -> Vec<String> {
    if status.is_success() {
        return Vec::new();
    }
    headers
        .iter()
        .map(|(name, value)| {
            format!(
                "{}: {}",
                py_str_repr(name.as_str()),
                py_str_repr(&String::from_utf8_lossy(value.as_bytes()))
            )
        })
        .collect()
}

fn uncertain_write(mut error: WriteError) -> WriteError {
    let message = match &mut error {
        WriteError::Transport { message, .. } | WriteError::Api { message, .. } => message,
        _ => return error,
    };
    message.push_str("; write acceptance uncertain; not retried");
    error
}

pub(crate) fn budget_error(label: &str, budget: &str, diagnostic: &[u8]) -> WriteError {
    let mut message = format!("InfluxDB {label} response exceeded {budget}");
    if label == "write" {
        message.push_str("; write acceptance uncertain; not retried");
        if !diagnostic.is_empty() {
            message.push_str(": ");
            message.push_str(&String::from_utf8_lossy(
                &diagnostic[..diagnostic.len().min(ERROR_DIAGNOSTIC_BYTES)],
            ));
        }
    }
    WriteError::Transport {
        class: "InfluxTransferError",
        message,
    }
}

pub(crate) async fn bounded_body(
    mut response: reqwest::Response,
    limit: usize,
    label: &str,
    target: &Target,
    timeout: Option<RequestTimeout>,
) -> Result<Vec<u8>, WriteError> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|err| {
        let error = transport_error(&err, target, timeout);
        if label == "write" {
            uncertain_write(error)
        } else {
            error
        }
    })? {
        if chunk.len() > limit.saturating_sub(body.len()) {
            body.extend_from_slice(
                &chunk[..chunk
                    .len()
                    .min(ERROR_DIAGNOSTIC_BYTES.saturating_sub(body.len()))],
            );
            return Err(budget_error(label, "decoded byte limit", &body));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// `Authorization: Token <token>` as the write request carries it. A value
/// the HTTP stack refuses (a control character such as a line break) is the
/// same credential-free `ValueError` in both write modes.
fn authorization(token: &str) -> Result<HeaderValue, WriteError> {
    HeaderValue::try_from(format!("Token {token}")).map_err(|_| WriteError::Transport {
        class: "ValueError",
        message: INVALID_AUTHORIZATION_HEADER.into(),
    })
}

/// The shadow write: the request's timeout, URL and header checks (so a
/// setting the real write rejects fails here too), then a locked, validated
/// append of the framed batch and its commit trailer.
async fn append_batch(
    file: &Arc<tokio::sync::Mutex<crate::shadow::ShadowFile>>,
    config: &InfluxClientConfig,
    settings: &Settings,
    prepared: &PreparedWrite,
) -> Result<(), WriteError> {
    config.request_timeout().map_err(WriteError::Timeout)?;
    write_url(&config.host, &settings.influx_org, &settings.influx_bucket)?;
    authorization(&config.token)?;
    let body = prepared.body();
    // A `#`-prefixed measurement makes rows that the capture framing (and
    // shadow_compare.py) read as comments: refuse before appending, so the
    // capture stays readable for later writers and the comparison.
    if body.split('\n').any(|row| row.starts_with('#')) {
        return Err(WriteError::Transport {
            class: "ValueError",
            message: "shadow capture refuses line protocol rows starting with '#'".into(),
        });
    }
    let bytes = body.len() + 1;
    let record = format!(
        "# write {} points={} bytes={bytes}\n{}\n# commit points={} bytes={bytes}\n",
        UtcDateTime::now().rfc3339_micros(),
        prepared.written(),
        body,
        prepared.written()
    );
    crate::shadow::append(file, record.as_bytes())
        .await
        .map_err(|err| WriteError::Transport {
            class: "OSError",
            message: err.to_string(),
        })
}

/// `str(ApiException)` of the Python client: status, reason, headers (as
/// urllib3's `HTTPHeaderDict` repr; header names arrive lower-cased here)
/// and body.
fn api_exception_text(status: StatusCode, headers: &[String], body: &str) -> String {
    let mut text = format!(
        "({})\nReason: {}\n",
        status.as_u16(),
        status.canonical_reason().unwrap_or("")
    );
    if !headers.is_empty() {
        text.push_str(&format!(
            "HTTP response headers: HTTPHeaderDict({{{}}})\n",
            headers.join(", ")
        ));
    }
    if !body.is_empty() {
        text.push_str(&format!("HTTP response body: {body}\n"));
    }
    text
}

/// The request URL: `conf.host + "/api/v2/write"` and the urlencoded query,
/// parsed like urllib3 (`parse_url`): a URL without a scheme is `http`,
/// schemes other than `http`/`https` are refused.
///
/// # Errors
/// `URLSchemeUnknown` or `LocationParseError` (P2 texts).
pub fn write_url(host: &str, org: &str, bucket: &str) -> Result<Url, WriteError> {
    urllib3_url(format!(
        "{host}{WRITE_PATH}?org={}&bucket={}&precision=ns",
        quote_plus(org),
        quote_plus(bucket)
    ))
}

/// A request URL of the Python client parsed like urllib3 (`parse_url`), as
/// [`write_url`] describes; the v2 query uses it too.
///
/// # Errors
/// `URLSchemeUnknown` or `LocationParseError` (P2 texts).
pub(crate) fn urllib3_url(text: String) -> Result<Url, WriteError> {
    // urllib3 `_SCHEME_RE = ^(?:[a-zA-Z][a-zA-Z0-9+-]*:|/)`; anything else
    // is read as `//<text>`, a host without a scheme (http).
    let scheme_end = text
        .char_indices()
        .take_while(|(index, c)| {
            if *index == 0 {
                c.is_ascii_alphabetic()
            } else {
                c.is_ascii_alphanumeric() || *c == '+' || *c == '-'
            }
        })
        .count();
    let has_scheme = scheme_end > 0 && text[scheme_end..].starts_with(':');
    let text = if has_scheme || text.starts_with('/') {
        text
    } else {
        format!("http://{text}")
    };
    if has_scheme {
        let scheme = text[..scheme_end].to_ascii_lowercase();
        if scheme != "http" && scheme != "https" {
            return Err(WriteError::Transport {
                class: "URLSchemeUnknown",
                message: format!("Not supported URL scheme {scheme}"),
            });
        }
    }
    let url = Url::parse(&text).map_err(|err| WriteError::Transport {
        class: "LocationParseError",
        message: format!("Failed to parse: {text} ({err})"),
    })?;
    if url.host_str().is_none_or(str::is_empty) {
        return Err(WriteError::Transport {
            class: "LocationParseError",
            message: "No host specified.".to_owned(),
        });
    }
    Ok(url)
}

/// Host and port as urllib3 names them in its messages.
pub(crate) struct Target {
    https: bool,
    host: String,
    port: u16,
}

impl Target {
    pub(crate) fn of(url: &Url) -> Self {
        Self {
            https: url.scheme() == "https",
            host: url.host_str().unwrap_or_default().to_owned(),
            port: url.port_or_known_default().unwrap_or(80),
        }
    }

    fn connection(&self) -> String {
        format!(
            "{}(host={}, port={})",
            if self.https {
                "HTTPSConnection"
            } else {
                "HTTPConnection"
            },
            py_str_repr(&self.host),
            self.port
        )
    }

    fn pool(&self) -> String {
        format!(
            "{}(host={}, port={})",
            if self.https {
                "HTTPSConnectionPool"
            } else {
                "HTTPConnectionPool"
            },
            py_str_repr(&self.host),
            self.port
        )
    }
}

/// Every error of the chain, outermost first. `io::Error::source` skips
/// the error an `io::Error` wraps (its `get_ref`), so that one is visited
/// explicitly (hyper-rustls reports TLS failures that way).
fn chain<'a>(
    err: &'a (dyn std::error::Error + 'static),
) -> Vec<&'a (dyn std::error::Error + 'static)> {
    let mut errors = Vec::new();
    let mut pending = vec![err];
    while let Some(current) = pending.pop() {
        errors.push(current);
        if let Some(source) = current.source() {
            pending.push(source);
        }
        if let Some(inner) = current
            .downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::get_ref)
        {
            pending.push(inner);
        }
    }
    errors
}

/// `[Errno N] <strerror>` of the first OS error in the chain.
fn os_error(err: &(dyn std::error::Error + 'static)) -> Option<String> {
    chain(err).into_iter().find_map(|current| {
        let code = current.downcast_ref::<std::io::Error>()?.raw_os_error()?;
        let text = std::io::Error::from_raw_os_error(code).to_string();
        let suffix = format!(" (os error {code})");
        let strerror = text.strip_suffix(&suffix).unwrap_or(&text);
        Some(format!("[Errno {code}] {strerror}"))
    })
}

/// The innermost message of the chain (hyper/reqwest wrap the cause).
fn root_cause(err: &(dyn std::error::Error + 'static)) -> String {
    chain(err)
        .last()
        .map_or_else(|| err.to_string(), ToString::to_string)
}

fn chain_has(err: &(dyn std::error::Error + 'static), text: &str) -> bool {
    chain(err).iter().any(|current| current.to_string() == text)
}

/// The text of a TLS failure, if the failure is one: a rustls error in the
/// chain (certificate, protocol), or the connection closing during the
/// handshake of an `https` connect, which tokio-rustls reports as an
/// `UnexpectedEof` I/O error without a rustls error (Python's ssl module:
/// `EOF occurred in violation of protocol`, an `SSLError` as well).
fn tls_error(err: &reqwest::Error, target: &Target) -> Option<String> {
    let errors = chain(err);
    if let Some(tls) = errors.iter().find_map(|current| {
        current
            .downcast_ref::<rustls::Error>()
            .map(ToString::to_string)
    }) {
        return Some(tls);
    }
    if !(target.https && err.is_connect()) {
        return None;
    }
    errors.into_iter().find_map(|current| {
        let io = current.downcast_ref::<std::io::Error>()?;
        (io.kind() == std::io::ErrorKind::UnexpectedEof && io.raw_os_error().is_none())
            .then(|| format!("EOF occurred in violation of protocol ({io})"))
    })
}

/// The urllib3 exception (class and P2 text) for a reqwest failure.
pub(crate) fn transport_error(
    err: &reqwest::Error,
    target: &Target,
    timeout: Option<RequestTimeout>,
) -> WriteError {
    let seconds = timeout.map_or_else(|| "None".to_owned(), |t| py_float_repr(t.seconds));
    let (class, message) = if err.is_builder() {
        (
            "ValueError",
            format!("Invalid request: {}", root_cause(err)),
        )
    } else if err.is_timeout() && err.is_connect() {
        (
            "ConnectTimeoutError",
            format!(
                "{}: Connection to {} timed out. (connect timeout={seconds})",
                target.connection(),
                target.host
            ),
        )
    } else if err.is_timeout() {
        (
            "ReadTimeoutError",
            format!(
                "{}: Read timed out. (read timeout={seconds})",
                target.pool()
            ),
        )
    } else if err.is_connect() && chain_has(err, "dns error") {
        (
            "NameResolutionError",
            format!(
                "{}: Failed to resolve {} ({})",
                target.connection(),
                py_str_repr(&target.host),
                os_error(err).unwrap_or_else(|| root_cause(err))
            ),
        )
    } else if let Some(tls) = tls_error(err, target) {
        // rest.py: `except urllib3.exceptions.SSLError as e: raise
        // ApiException(status=0, reason=f"{type(e).__name__}\n{e}")`.
        return WriteError::Api {
            status: 0,
            message: format!("(0)\nReason: SSLError\n{tls}\n"),
        };
    } else if err.is_connect() {
        (
            "NewConnectionError",
            format!(
                "{}: Failed to establish a new connection: {}",
                target.connection(),
                os_error(err).unwrap_or_else(|| root_cause(err))
            ),
        )
    } else {
        (
            "ProtocolError",
            format!(
                "('Connection aborted.', {})",
                os_error(err).unwrap_or_else(|| py_str_repr(&root_cause(err)))
            ),
        )
    };
    WriteError::Transport { class, message }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quote_plus_matches_urlencode() {
        assert_eq!(quote_plus("my org~*/\u{fc}+&"), "my+org~%2A%2F%C3%BC%2B%26");
        assert_eq!(quote_plus("b&c=d e%"), "b%26c%3Dd+e%25");
        assert_eq!(quote_plus("a_b.c-d"), "a_b.c-d");
        assert_eq!(quote_plus(""), "");
    }

    #[test]
    fn write_url_follows_urllib3_parsing() {
        let url = write_url("http://127.0.0.1:8086", "o", "b").unwrap();
        assert_eq!(
            url.as_str(),
            "http://127.0.0.1:8086/api/v2/write?org=o&bucket=b&precision=ns"
        );
        let url = write_url("127.0.0.1:8086", "o", "b").unwrap();
        assert_eq!(url.scheme(), "http");
        assert_eq!(url.port(), Some(8086));
        let err = write_url("ftp://h", "o", "b").unwrap_err();
        assert_eq!(err.python_class(), "URLSchemeUnknown");
        assert_eq!(err.to_string(), "Not supported URL scheme ftp");
        let err = write_url("FTP://h", "o", "b").unwrap_err();
        assert_eq!(err.to_string(), "Not supported URL scheme ftp");
        assert_eq!(
            write_url("not a url", "o", "b").unwrap_err().python_class(),
            "LocationParseError"
        );
        assert_eq!(
            write_url("/relative", "o", "b").unwrap_err().python_class(),
            "LocationParseError"
        );
        assert_eq!(
            write_url("http://[::1", "o", "b")
                .unwrap_err()
                .python_class(),
            "LocationParseError"
        );
    }

    #[test]
    fn only_failed_responses_render_diagnostic_headers() {
        let mut headers = HeaderMap::new();
        let value = "a".repeat(1024);
        for _ in 0..32 {
            headers.append(
                "x-influx-diagnostic",
                HeaderValue::from_str(&value).unwrap(),
            );
        }

        assert!(diagnostic_headers(StatusCode::NO_CONTENT, &headers).is_empty());
        assert_eq!(
            diagnostic_headers(StatusCode::BAD_REQUEST, &headers),
            vec![format!("'x-influx-diagnostic': '{value}'"); 32]
        );
    }

    #[test]
    fn api_exception_text_has_the_python_layout() {
        let text = api_exception_text(
            StatusCode::BAD_REQUEST,
            &["'content-type': 'application/json'".to_owned()],
            "{\"code\":\"invalid\"}",
        );
        assert_eq!(
            text,
            "(400)\nReason: Bad Request\nHTTP response headers: HTTPHeaderDict({'content-type': 'application/json'})\nHTTP response body: {\"code\":\"invalid\"}\n"
        );
        assert_eq!(
            api_exception_text(StatusCode::UNAUTHORIZED, &[], ""),
            "(401)\nReason: Unauthorized\n"
        );
    }

    #[test]
    fn errors_report_python_classes() {
        let err = WriteError::from(InfluxConfigurationError("x".to_owned()));
        assert_eq!(err.python_class(), "InfluxConfigurationError");
        assert_eq!(err.to_string(), "x");
        let err = WriteError::Timeout(PyError::value_error("v"));
        assert_eq!(err.python_class(), "ValueError");
        let err = WriteError::Api {
            status: 500,
            message: "m".to_owned(),
        };
        assert_eq!(
            (err.python_class(), err.to_string().as_str()),
            ("ApiException", "m")
        );
    }
}

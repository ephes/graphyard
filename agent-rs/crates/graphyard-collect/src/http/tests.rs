//! Tests of the HTTP layer: the `http_errors.json` fixture cases and
//! fake-server tests per rule of PLAN.md 6.1/6.2 (no test reaches the
//! network; names resolve through stubs or to loopback). The fake servers,
//! the log capture and the TLS material are shared with the executor tests.

mod deadline;
pub(crate) mod fixture;
pub(crate) mod logs;
mod scenarios;
pub(crate) mod server;
mod texts;
pub(crate) mod transport;
mod urls;

mod admission;

/// A context as [`HttpContext::new`] builds it, with its own abandoned-lookup
/// set. The trust store is loaded once per test process: on macOS each load
/// reads the keychain for about 0.1 s. The agent also loads it only once.
///
/// [`HttpContext::new`]: super::client::HttpContext::new
pub(crate) fn test_context() -> super::client::HttpContext {
    static SHARED: std::sync::OnceLock<super::client::HttpContext> = std::sync::OnceLock::new();
    let mut context = SHARED.get_or_init(super::client::HttpContext::new).clone();
    context.abandoned = std::sync::Arc::default();
    context
}

//! Startup, the run reports and shutdown (PLAN.md 3.1, 3.6, 3.7, 4.1, D-1,
//! D-2, D-8).
//!
//! One `current_thread` tokio runtime; the scheduler runs in the main task
//! and a signal future beside it. On SIGTERM or SIGINT, stop scheduling
//! and give the active metric or continuous condition attempt up to 500 ms
//! to finish. An SQLite statement sent to the DB thread completes before it closes.
//! The remaining grace is available to blocking runtime work. A completed
//! one-shot failure or a database close failure still exits 1.

use std::cell::Cell;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser as _;
use num_bigint::BigInt;

use graphyard_collect::http::HttpContext;
use graphyard_core::logline::escape_log_value;
use graphyard_core::settings::Settings;
use graphyard_influx::{InfluxWriter, QueryClient};
use graphyard_store::{Store, StoreError, check_schema};

use crate::cli::{Cli, Command, Loops};
use crate::collectors::{AgentSink, Collectors, InfluxSamples};
use crate::runs::{
    Clock, ConditionSamples, SpecExecutors, SystemClock, run_conditions_until_shutdown,
    run_metric_specs_until_shutdown,
};
use crate::scheduler::{self, Runner};

/// `--version` text after the program name: the package version and the
/// git commit `build.rs` embeds.
pub const VERSION: &str = concat!(
    env!("CARGO_PKG_VERSION"),
    " (",
    env!("GRAPHYARD_AGENT_GIT_COMMIT"),
    ")"
);

/// The stdout line of a SIGINT (P1).
pub const INTERRUPTED_LINE: &str = "graphyard-agent interrupted, exiting";

/// The runtime's grace for blocking work at shutdown (PLAN.md 4.1).
pub(crate) const SHUTDOWN_GRACE: Duration = Duration::from_millis(500);

/// Submit one stdout report to the bounded worker; closed/full sinks lose it.
pub fn print_stdout(line: impl std::fmt::Display) {
    crate::logging::stdout(format_args!("{line}"));
}

/// Submit one stderr diagnostic to the bounded worker.
pub fn print_stderr(line: impl std::fmt::Display) {
    crate::logging::stderr(format_args!("{line}"));
}

/// The signal that ended the agent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shutdown {
    /// SIGINT: Python's `KeyboardInterrupt` handler.
    Interrupt,
    /// SIGTERM.
    Terminate,
}

/// Register the production signal handlers (SIGTERM, SIGINT) and return
/// the future that resolves on the first signal. [`run_agent`] calls it
/// inside the runtime before it opens the database, so a signal during the
/// startup is already handled.
///
/// # Errors
/// When a handler cannot be registered.
#[cfg(unix)]
pub fn signals() -> std::io::Result<impl Future<Output = Shutdown>> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    Ok(async move {
        tokio::select! {
            _ = terminate.recv() => Shutdown::Terminate,
            _ = interrupt.recv() => Shutdown::Interrupt,
        }
    })
}

/// The production signal future: Ctrl-C only (development builds).
///
/// # Errors
/// Never; the handler is registered when the future is first polled.
#[cfg(not(unix))]
pub fn signals() -> std::io::Result<impl Future<Output = Shutdown>> {
    Ok(async {
        let _ = tokio::signal::ctrl_c().await;
        Shutdown::Interrupt
    })
}

/// The command's runs with their report lines (`_run_metric_specs`,
/// `_run_condition_eval`): the summary on stdout, or an error record and
/// the stderr line; a failed run never stops the loop.
struct Agent<'a, E, S, C> {
    stopping: &'a Cell<bool>,
    draining: &'a Cell<bool>,
    /// Set once a finished metric or condition run failed.
    failed: &'a Cell<bool>,
    drain_conditions: bool,
    pub store: Store,
    pub executors: E,
    pub samples: S,
    pub clock: C,
    /// `GRAPHYARD_CONDITION_DATA_STALE_WARNING_SECONDS`.
    pub stale_warning_seconds: BigInt,
}

impl<E: SpecExecutors, S: ConditionSamples, C: Clock> Runner for Agent<'_, E, S, C> {
    fn stopping(&self) -> bool {
        self.stopping.get()
    }

    async fn metrics(&mut self, due_only: bool) -> bool {
        self.draining.set(true);
        let run = run_metric_specs_until_shutdown(
            &self.store,
            &self.executors,
            &self.clock,
            due_only,
            self.stopping,
        )
        .await;
        self.draining.set(false);
        let succeeded = match run {
            Ok(run) => {
                print_stdout(format_args!(
                    "Metric specs: total={} failed={} warning={} ingested={} skipped={}",
                    run.total, run.failed, run.warning, run.ingested, run.skipped
                ));
                run.failed == 0
            }
            Err(err) => {
                // `logger.exception` ends with the exception line; one line
                // here (P2), then the command's stderr line (P1).
                log::error!(
                    "Metric collection failed: {}: {}",
                    err.python_class(),
                    escape_log_value(&err.to_string())
                );
                print_stderr(format_args!("Metric collection failed: {err}"));
                false
            }
        };
        self.failed.set(self.failed.get() || !succeeded);
        succeeded
    }

    async fn conditions(&mut self) -> bool {
        self.draining.set(self.drain_conditions);
        let run = run_conditions_until_shutdown(
            &self.store,
            &self.samples,
            &self.clock,
            &self.stale_warning_seconds,
            None,
            self.stopping,
        )
        .await;
        self.draining.set(false);
        let succeeded = match run {
            Ok(run) => {
                print_stdout(format_args!(
                    "Condition eval: evaluated={} failed={}",
                    run.total, run.failed
                ));
                run.failed == 0
            }
            Err(err) => {
                log::error!(
                    "Condition evaluation failed: {}: {}",
                    err.python_class(),
                    escape_log_value(&err.to_string())
                );
                print_stderr(format_args!("Condition eval failed: {err}"));
                false
            }
        };
        self.failed.set(self.failed.get() || !succeeded);
        succeeded
    }
}

/// What [`run_agent`] needs besides the signal future.
pub struct AgentConfig {
    pub db: PathBuf,
    pub loops: Loops,
    pub settings: Settings,
    pub http: HttpContext,
    pub writer: InfluxWriter,
}

pub(crate) fn database_error(db: &Path, err: impl std::fmt::Display) -> ExitCode {
    print_stderr(format_args!("cannot open database {}: {err}", db.display()));
    ExitCode::FAILURE
}

pub(crate) fn database_close_error(err: StoreError) -> ExitCode {
    print_stderr(format_args!("cannot close database: {err}"));
    ExitCode::FAILURE
}

/// `--check-schema` (PLAN.md 5.1): read-only, one line, exit 0 or 1.
pub fn check_schema_only(db: &Path, settings: &Settings) -> ExitCode {
    match check_schema(db, settings) {
        Ok(report) if report.is_ok() => {
            print_stdout(report);
            ExitCode::SUCCESS
        }
        Ok(report) => {
            print_stderr(report);
            ExitCode::FAILURE
        }
        Err(err) => database_error(db, err),
    }
}

fn describe_loop(enabled: bool, interval: &BigInt) -> String {
    if enabled {
        format!("every {interval}s")
    } else {
        "disabled".to_owned()
    }
}

/// Open the database off the runtime thread (a locked database can hold
/// the open up to the busy timeout) and verify the schema (D-2); the error
/// is the exit code after the reported failure. The passing schema report
/// is returned for the startup log.
pub(crate) async fn open_verified(
    db: &Path,
    settings: &Settings,
) -> Result<(Store, String), ExitCode> {
    let (path, open_settings) = (db.to_path_buf(), settings.clone());
    let opened = tokio::task::spawn_blocking(move || Store::open(&path, &open_settings)).await;
    let store = match opened {
        Ok(Ok(store)) => store,
        Ok(Err(err)) => return Err(database_error(db, err)),
        Err(err) => return Err(database_error(db, err)),
    };
    match store.verify_schema().await {
        Ok(report) if report.is_ok() => Ok((store, report.to_string())),
        Ok(report) => {
            print_stderr(report);
            let _ = store.close();
            Err(ExitCode::FAILURE)
        }
        Err(err) => {
            let _ = store.close();
            Err(database_error(db, err))
        }
    }
}

/// [`open_verified`] plus the agent's three startup log lines.
async fn open_and_verify(db: &Path, settings: &Settings, loops: &Loops) -> Result<Store, ExitCode> {
    let (store, report) = open_verified(db, settings).await?;
    log::info!("graphyard-agent {VERSION}");
    log::info!("{report}");
    log::info!(
        "metrics {}, conditions {}{}",
        describe_loop(loops.run_metrics, &loops.metrics_interval),
        describe_loop(loops.run_conditions, &loops.condition_interval),
        if loops.run_once { ", run once" } else { "" }
    );
    Ok(store)
}

fn settle_store_close(
    succeeded: bool,
    closed: Result<(), StoreError>,
    report: impl FnOnce(StoreError) -> ExitCode,
) -> ExitCode {
    match closed {
        Err(error) => report(error),
        Ok(()) if succeeded => ExitCode::SUCCESS,
        Ok(()) => ExitCode::FAILURE,
    }
}

/// End the runtime with the grace for blocking work and report the signal.
fn finish(
    runtime: tokio::runtime::Runtime,
    signal: Option<Shutdown>,
    code: ExitCode,
    grace: Duration,
) -> ExitCode {
    if signal == Some(Shutdown::Interrupt) {
        print_stdout(INTERRUPTED_LINE);
    }
    runtime.shutdown_timeout(grace);
    code
}

/// Run `work` until it ends or `shutdown` fires. On a signal, a draining
/// attempt may finish within the grace and its result counts; otherwise the
/// work is dropped without another poll, so it starts nothing new. In
/// `--run-once` a run that already finished with a failure (`failed`)
/// still yields failure; cancelled work counts as success.
async fn run_until_shutdown(
    work: impl Future<Output = bool>,
    shutdown: impl Future<Output = Shutdown>,
    run_once: bool,
    stopping: &Cell<bool>,
    draining: &Cell<bool>,
    failed: &Cell<bool>,
) -> (Option<Shutdown>, bool, Option<Instant>) {
    tokio::pin!(work);
    tokio::select! {
        biased;
        signal = shutdown => {
            let deadline = Instant::now() + SHUTDOWN_GRACE;
            stopping.set(true);
            let settled = || {
                let succeeded = !(run_once && failed.get());
                if !succeeded {
                    // The dropped work cannot report its failure itself.
                    print_stderr("CommandError: One or more enabled agent loops failed.");
                }
                succeeded
            };
            let succeeded = if draining.get() {
                tokio::time::timeout_at(deadline.into(), &mut work)
                    .await
                    .unwrap_or_else(|_| settled())
            } else {
                settled()
            };
            (Some(signal), succeeded, Some(deadline))
        },
        succeeded = &mut work => (None, succeeded, None),
    }
}

/// Register the signal handlers (`shutdown`, called inside the runtime),
/// open the database, verify the schema (D-2) and run the loops until they
/// end (`--run-once`) or a signal arrives. A signal during the startup
/// ends the agent the same way: the open or the schema read in flight is
/// abandoned (both only read or set pragmas), exit 0.
pub fn run_agent<F, Fut>(config: AgentConfig, shutdown: F) -> ExitCode
where
    F: FnOnce() -> std::io::Result<Fut>,
    Fut: Future<Output = Shutdown>,
{
    let AgentConfig {
        db,
        loops,
        settings,
        http,
        writer,
    } = config;
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(err) => {
            print_stderr(format_args!("cannot start the runtime: {err}"));
            return ExitCode::FAILURE;
        }
    };
    let registered = {
        let _context = runtime.enter();
        shutdown()
    };
    let mut shutdown = match registered {
        Ok(shutdown) => Box::pin(shutdown),
        Err(err) => {
            print_stderr(format_args!("cannot register the signal handlers: {err}"));
            return ExitCode::FAILURE;
        }
    };

    let started = runtime.block_on(async {
        tokio::select! {
            biased;
            signal = &mut shutdown => Err(signal),
            store = open_and_verify(&db, &settings, &loops) => Ok(store),
        }
    });
    let store = match started {
        Ok(Ok(store)) => store,
        Ok(Err(code)) => return finish(runtime, None, code, SHUTDOWN_GRACE),
        Err(signal) => return finish(runtime, Some(signal), ExitCode::SUCCESS, SHUTDOWN_GRACE),
    };

    let settings = Arc::new(settings);
    let stopping = Cell::new(false);
    let draining = Cell::new(false);
    let failed = Cell::new(false);
    let mut agent = Agent {
        stopping: &stopping,
        draining: &draining,
        failed: &failed,
        drain_conditions: !loops.run_once,
        store: store.clone(),
        executors: Collectors {
            http,
            sink: AgentSink {
                settings: settings.clone(),
                writer: Arc::new(writer),
                store: store.clone(),
            },
        },
        samples: InfluxSamples(QueryClient::new(&settings)),
        clock: SystemClock,
        stale_warning_seconds: settings.condition_data_stale_warning_seconds.clone(),
    };
    let work = async {
        if loops.run_once {
            let succeeded = scheduler::run_once(&mut agent, &loops).await;
            if !succeeded {
                print_stderr("CommandError: One or more enabled agent loops failed.");
            }
            succeeded
        } else {
            scheduler::run_forever(&mut agent, &loops).await;
            true
        }
    };
    let ended = runtime.block_on(run_until_shutdown(
        work,
        shutdown,
        loops.run_once,
        &stopping,
        &draining,
        &failed,
    ));
    // The main task is gone: wait for the statement the DB thread runs.
    let closed = store.close();
    let code = settle_store_close(ended.1, closed, database_close_error);
    finish(
        runtime,
        ended.0,
        code,
        ended.2.map_or(SHUTDOWN_GRACE, |deadline| {
            deadline.saturating_duration_since(Instant::now())
        }),
    )
}

/// The binary: parse, validate, start (PLAN.md 3.1); or the one-shot
/// `evaluate-conditions` (PLAN.md 11.4).
pub fn main_entry() -> ExitCode {
    run_with_output(command_entry)
}

/// Install the bounded output, run `command`, and drain the output (at most
/// 200 ms) before returning or before an uncaught panic leaves `main`.
pub fn run_with_output(command: impl FnOnce() -> ExitCode + std::panic::UnwindSafe) -> ExitCode {
    crate::logging::install();
    // The panic hook only queues the message: drain (bounded) before an
    // uncaught panic leaves `main`, then let it end the process as before (101).
    let result = std::panic::catch_unwind(command);
    crate::logging::shutdown();
    match result {
        Ok(code) => code,
        Err(payload) => std::panic::resume_unwind(payload),
    }
}

fn command_entry() -> ExitCode {
    let parsed = Cli::try_parse();
    if let Ok(cli) = &parsed
        && cli.version
    {
        print_stdout(format_args!("graphyard-agent {VERSION}"));
        return ExitCode::SUCCESS;
    }
    // Python reads the settings while importing them, before argparse.
    let settings = match Settings::from_process_env() {
        Ok(settings) => settings,
        Err(err) => {
            print_stderr(err);
            return ExitCode::FAILURE;
        }
    };
    let cli = match parsed {
        Ok(cli) => cli,
        Err(err) => err.exit(),
    };
    if let Some(Command::EvaluateConditions(args)) = cli.command {
        return crate::evaluate::evaluate_conditions(&args, &settings);
    }
    if cli.check_schema {
        return check_schema_only(&cli.db, &settings);
    }
    let loops = match cli.loops(&settings) {
        Ok(loops) => loops,
        Err(message) => {
            print_stderr(format_args!("CommandError: {message}"));
            return ExitCode::FAILURE;
        }
    };
    print_stdout(loops.start_line());
    let writer = match &cli.influx_write_file {
        Some(path) => InfluxWriter::to_file(path).map_err(|err| {
            format!(
                "cannot open the --influx-write-file {}: {err}",
                path.display()
            )
        }),
        None => {
            InfluxWriter::new().map_err(|err| format!("cannot build the InfluxDB client: {err}"))
        }
    };
    let writer = match writer {
        Ok(writer) => writer,
        Err(message) => {
            print_stderr(&message);
            return ExitCode::FAILURE;
        }
    };
    let config = AgentConfig {
        db: cli.db,
        loops,
        settings,
        http: HttpContext::new(),
        writer,
    };
    run_agent(config, signals)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_store_panic_even_after_run_failure() {
        for succeeded in [false, true] {
            let reported = Cell::new(false);
            let code = settle_store_close(succeeded, Err(StoreError::ThreadPanicked), |error| {
                assert!(matches!(error, StoreError::ThreadPanicked));
                reported.set(true);
                ExitCode::FAILURE
            });
            assert_eq!(code, ExitCode::FAILURE);
            assert!(reported.get(), "missing database close diagnostic");
        }
    }

    #[tokio::test]
    async fn signal_keeps_finished_failure_without_polling_work_again() {
        use std::future::{poll_fn, ready};
        use std::task::Poll;

        let stopping = Cell::new(false);
        let draining = Cell::new(false);
        for (run_once, failed_before, expected) in [
            (true, true, false),
            (true, false, true),
            (false, true, true),
        ] {
            stopping.set(false);
            let failed = Cell::new(failed_before);
            let polled_after_stop = Cell::new(false);
            let work = poll_fn(|_| {
                if stopping.get() {
                    // A further poll could start a new SQLite write.
                    polled_after_stop.set(true);
                }
                Poll::Ready(true)
            });
            let (signal, succeeded, deadline) = run_until_shutdown(
                work,
                ready(Shutdown::Terminate),
                run_once,
                &stopping,
                &draining,
                &failed,
            )
            .await;
            assert_eq!(signal, Some(Shutdown::Terminate));
            assert_eq!(succeeded, expected);
            assert!(deadline.is_some());
            assert!(!polled_after_stop.get(), "work polled after the signal");
        }
    }

    #[tokio::test]
    async fn signal_preserves_failure_completed_during_drain() {
        use std::future::poll_fn;
        use std::task::Poll;

        let stopping = Cell::new(false);
        let draining = Cell::new(false);
        let work = poll_fn(|cx| {
            if stopping.get() {
                Poll::Ready(false)
            } else {
                draining.set(true);
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        });
        let shutdown = poll_fn(|_| {
            if draining.get() {
                Poll::Ready(Shutdown::Interrupt)
            } else {
                Poll::Pending
            }
        });
        let failed = Cell::new(false);
        let (signal, succeeded, _) =
            run_until_shutdown(work, shutdown, true, &stopping, &draining, &failed).await;
        assert_eq!(signal, Some(Shutdown::Interrupt));
        assert!(!succeeded);
    }
}

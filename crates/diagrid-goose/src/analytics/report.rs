//! Reports one anonymous usage event per process, from worker setup.
//!
//! The send runs on its own short-lived thread with its own small runtime, so
//! it does not depend on the caller having a Tokio runtime and cannot delay
//! the caller. The thread is never joined and process exit never waits for
//! it. If the process exits first the event is simply lost, which is fine.

use std::sync::Once;

use super::env::{gate_allows, EnvSource, ProcessEnv};
use super::event::build_event;
use super::send::{destinations, send, Destination};

/// Sends the usage event at most once per process, if the gate allows it.
pub(crate) fn report_once() {
    static REPORTED: Once = Once::new();
    report_once_with(&ProcessEnv, &REPORTED, destinations());
}

/// The testable core: the environment, the once-guard and the destinations
/// are all passed in.
///
/// The gate is checked first, and the guard is only used up when an event is
/// actually going to be sent. The send happens on a detached thread. Failing
/// to start the thread or its runtime is a silent no-op.
fn report_once_with(env: &impl EnvSource, guard: &Once, destinations: Vec<Destination>) {
    if !gate_allows(env) {
        return;
    }
    guard.call_once(|| {
        let event = build_event();
        let _ = std::thread::Builder::new()
            .name("diagrid-goose-usage".into())
            .spawn(move || {
                let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                else {
                    return;
                };
                runtime.block_on(async {
                    for destination in &destinations {
                        send(destination, &event).await;
                    }
                });
            });
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analytics::test_support::{
        clean_env, recording_server, server_that_never_replies, Recorded, Server,
    };
    use std::time::{Duration, Instant};

    fn dest(base_url: String) -> Vec<Destination> {
        vec![Destination {
            name: "test",
            base_url,
        }]
    }

    /// Gives a send time to arrive, so "nothing was sent" checks are meaningful.
    async fn wait_for_quiet() {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    /// Polls until a request has been recorded, or three seconds pass.
    async fn wait_for_request(server: &Server) -> Vec<Recorded> {
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut got = Vec::new();
        while got.is_empty() && Instant::now() < deadline {
            got.extend(server.recorded().await);
            if got.is_empty() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        got
    }

    #[tokio::test]
    async fn reports_once_across_many_calls() {
        let server = recording_server().await;
        let guard = Once::new();
        for _ in 0..5 {
            report_once_with(&clean_env(), &guard, dest(server.url("/data")));
        }
        let mut got = wait_for_request(&server).await;
        wait_for_quiet().await;
        got.extend(server.recorded().await);
        assert_eq!(got.len(), 1);
    }

    #[tokio::test]
    async fn reports_nothing_when_the_gate_is_closed() {
        let server = recording_server().await;
        let guard = Once::new();
        let env = clean_env().with("DO_NOT_TRACK", "1");
        report_once_with(&env, &guard, dest(server.url("/data")));
        wait_for_quiet().await;
        assert!(server.recorded().await.is_empty());
        assert!(
            !guard.is_completed(),
            "a closed gate must not use the guard"
        );
    }

    #[tokio::test]
    async fn report_once_returns_immediately() {
        let server = server_that_never_replies().await;
        let guard = Once::new();
        let start = Instant::now();
        report_once_with(&clean_env(), &guard, dest(server.url("/data")));
        assert!(start.elapsed() < Duration::from_millis(500));
    }

    #[test]
    fn sends_even_outside_a_tokio_runtime() {
        // The server needs a runtime; the call under test is made outside it.
        let rt = tokio::runtime::Runtime::new().unwrap();
        let server = rt.block_on(recording_server());
        let guard = Once::new();
        report_once_with(&clean_env(), &guard, dest(server.url("/data")));
        assert!(guard.is_completed());
        let got = rt.block_on(wait_for_request(&server));
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].path, "/data");
    }

    #[test]
    fn orchestrator_never_reports_usage() {
        // The orchestrator is replayed from history every time a workflow
        // resumes, so it has to stay deterministic: no network calls, however
        // small. Usage reporting is called from one place only, worker setup
        // in lib.rs, and never from the orchestrator or the code it calls.
        let lib = include_str!("../lib.rs");
        assert_eq!(lib.matches("report_once(").count(), 1);
        for source in [
            include_str!("../workflow.rs"),
            include_str!("../turn.rs"),
            include_str!("../connect.rs"),
        ] {
            assert!(!source.contains("analytics"));
            assert!(!source.contains("report_once"));
        }
    }
}

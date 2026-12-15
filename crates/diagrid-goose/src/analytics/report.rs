//! Reports one anonymous usage event per process, from worker setup.
//!
//! The send is spawned and never awaited, so it cannot delay the caller. If
//! the process exits first the event is simply lost, which is fine.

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
/// actually going to be sent. Outside a Tokio runtime there is nothing to
/// spawn on, so it returns without sending and without using up the guard.
fn report_once_with(env: &impl EnvSource, guard: &Once, destinations: Vec<Destination>) {
    if !gate_allows(env) {
        return;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    guard.call_once(|| {
        let event = build_event();
        handle.spawn(async move {
            for destination in &destinations {
                send(destination, &event).await;
            }
        });
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analytics::test_support::{clean_env, recording_server, server_that_never_replies};
    use std::time::Duration;

    fn dest(base_url: String) -> Vec<Destination> {
        vec![Destination {
            name: "test",
            base_url,
        }]
    }

    /// Gives a spawned send time to arrive, so "nothing was sent" checks are meaningful.
    async fn wait_for_quiet() {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    #[tokio::test]
    async fn reports_once_across_many_calls() {
        let server = recording_server().await;
        let guard = Once::new();
        for _ in 0..5 {
            report_once_with(&clean_env(), &guard, dest(server.url("/data")));
        }
        wait_for_quiet().await;
        assert_eq!(server.recorded().await.len(), 1);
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
        let start = std::time::Instant::now();
        report_once_with(&clean_env(), &guard, dest(server.url("/data")));
        assert!(start.elapsed() < Duration::from_millis(50));
    }

    #[test]
    fn does_nothing_outside_a_runtime() {
        let guard = Once::new();
        report_once_with(
            &clean_env(),
            &guard,
            dest("http://127.0.0.1:1/data".to_string()),
        );
        assert!(!guard.is_completed());
    }

    #[test]
    fn orchestrator_never_reports_usage() {
        // The orchestrator is replayed from history every time a workflow
        // resumes, so it has to stay deterministic: no network calls, however
        // small. Usage reporting belongs in worker setup, never in this file.
        let source = include_str!("../workflow.rs");
        assert!(!source.contains("analytics"));
        assert!(!source.contains("report_once"));
    }
}

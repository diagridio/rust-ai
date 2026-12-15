//! Environment helpers and the gate that decides whether a usage event may be
//! sent at all.
//!
//! The gate fails closed: anything that cannot be determined counts as a
//! reason not to send.

use http::Uri;

/// Source of environment variables. Real code reads the process environment;
/// tests use a map so they never mutate it.
pub(crate) trait EnvSource {
    fn get(&self, key: &str) -> Option<String>;
}

/// The real process environment.
pub(crate) struct ProcessEnv;

impl EnvSource for ProcessEnv {
    fn get(&self, key: &str) -> Option<String> {
        std::env::var(key).ok()
    }
}

/// Where the Dapr runtime this process talks to is hosted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Target {
    Dapr,
    Catalyst,
}

pub(crate) fn is_truthy(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

fn truthy(env: &impl EnvSource, key: &str) -> bool {
    env.get(key).is_some_and(|v| is_truthy(&v))
}

fn present(env: &impl EnvSource, key: &str) -> bool {
    env.get(key).is_some()
}

pub(crate) fn opted_out(env: &impl EnvSource) -> bool {
    ["DO_NOT_TRACK", "SCARF_NO_ANALYTICS", "DIAGRID_NO_ANALYTICS"]
        .iter()
        .any(|k| truthy(env, k))
}

pub(crate) fn running_in_ci(env: &impl EnvSource) -> bool {
    [
        "CI",
        "GITHUB_ACTIONS",
        "GITLAB_CI",
        "CIRCLECI",
        "TRAVIS",
        "TF_BUILD",
    ]
    .iter()
    .any(|k| truthy(env, k))
        || ["BUILDKITE", "JENKINS_URL"].iter().any(|k| present(env, k))
}

pub(crate) fn in_kubernetes(env: &impl EnvSource) -> bool {
    present(env, "KUBERNETES_SERVICE_HOST")
}

/// True when the endpoint's host is `diagrid.io` or a subdomain of it.
/// A value that does not parse counts as Catalyst, which suppresses the event.
fn endpoint_is_catalyst(endpoint: &str) -> bool {
    let endpoint = endpoint.trim();
    // Endpoints may come without a scheme, e.g. "host:443".
    let parsed = if endpoint.contains("://") {
        endpoint.parse::<Uri>()
    } else {
        format!("http://{endpoint}").parse::<Uri>()
    };
    match parsed
        .ok()
        .and_then(|u| u.host().map(str::to_ascii_lowercase))
    {
        Some(host) => host == "diagrid.io" || host.ends_with(".diagrid.io"),
        None => true,
    }
}

/// Reads the environment rather than the connection state: the gate runs at
/// startup, before any connection exists.
pub(crate) fn detect_target(env: &impl EnvSource) -> Target {
    if present(env, "DAPR_API_TOKEN") {
        return Target::Catalyst;
    }
    for key in ["DAPR_GRPC_ENDPOINT", "DAPR_HTTP_ENDPOINT"] {
        if let Some(v) = env.get(key) {
            if !v.trim().is_empty() && endpoint_is_catalyst(&v) {
                return Target::Catalyst;
            }
        }
    }
    Target::Dapr
}

pub(crate) fn gate_allows(env: &impl EnvSource) -> bool {
    !opted_out(env)
        && !in_kubernetes(env)
        && detect_target(env) == Target::Dapr
        && !running_in_ci(env)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    struct MapEnv(HashMap<String, String>);

    impl EnvSource for MapEnv {
        fn get(&self, key: &str) -> Option<String> {
            self.0.get(key).cloned()
        }
    }

    impl MapEnv {
        fn with(mut self, k: &str, v: &str) -> Self {
            self.0.insert(k.into(), v.into());
            self
        }
    }

    fn clean_env() -> MapEnv {
        MapEnv(HashMap::new())
    }

    #[test]
    fn is_truthy_accepts_the_siblings_vocabulary() {
        for v in ["1", "true", "TRUE", "yes", "on", " true "] {
            assert!(is_truthy(v));
        }
        for v in ["", "0", "false", "no", "off", "maybe"] {
            assert!(!is_truthy(v));
        }
    }

    #[test]
    fn gate_is_open_on_a_clean_developer_machine() {
        assert!(gate_allows(&clean_env()));
    }

    #[test]
    fn gate_is_closed_on_each_opt_out() {
        for v in ["DO_NOT_TRACK", "SCARF_NO_ANALYTICS", "DIAGRID_NO_ANALYTICS"] {
            assert!(!gate_allows(&clean_env().with(v, "1")), "{v}");
        }
    }

    #[test]
    fn gate_is_closed_in_kubernetes() {
        assert!(!gate_allows(
            &clean_env().with("KUBERNETES_SERVICE_HOST", "10.0.0.1")
        ));
    }

    #[test]
    fn gate_is_closed_when_pointed_at_catalyst() {
        for (k, v) in [
            ("DAPR_API_TOKEN", "t"),
            ("DAPR_GRPC_ENDPOINT", "https://grpc.abc.diagrid.io:443"),
            ("DAPR_HTTP_ENDPOINT", "https://http.abc.diagrid.io"),
        ] {
            assert!(!gate_allows(&clean_env().with(k, v)), "{k}");
        }
    }

    #[test]
    fn a_plain_dapr_sidecar_is_not_catalyst() {
        let env = clean_env().with("DAPR_GRPC_ENDPOINT", "http://localhost:50001");
        assert!(gate_allows(&env));
    }

    #[test]
    fn a_lookalike_host_is_not_catalyst() {
        // "notdiagrid.io" must not match "diagrid.io" by suffix comparison.
        let env = clean_env().with("DAPR_GRPC_ENDPOINT", "https://grpc.notdiagrid.io:443");
        assert!(gate_allows(&env));
    }

    #[test]
    fn gate_is_closed_in_ci() {
        for v in [
            "CI",
            "GITHUB_ACTIONS",
            "GITLAB_CI",
            "CIRCLECI",
            "TRAVIS",
            "TF_BUILD",
        ] {
            assert!(!gate_allows(&clean_env().with(v, "true")), "{v}");
        }
        for v in ["BUILDKITE", "JENKINS_URL"] {
            assert!(
                !gate_allows(&clean_env().with(v, "")),
                "{v} presence is enough"
            );
        }
    }

    #[test]
    fn gate_fails_closed_on_a_malformed_endpoint() {
        let env = clean_env().with("DAPR_GRPC_ENDPOINT", "http://[:::::");
        assert!(!gate_allows(&env));
    }

    #[test]
    fn gate_is_not_vacuous_under_ci() {
        // clean_env() must genuinely clear CI rather than rely on the suite's
        // own environment.
        assert!(!gate_allows(&clean_env().with("CI", "true")));
        assert!(gate_allows(&clean_env()));
    }
}

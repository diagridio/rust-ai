# Durable Workflows for AI agents (Rust)

**Make your AI agents resilient to failure and outages**

This is the Rust counterpart to [`python-ai`](https://github.com/diagridio/python-ai), [`dotnet-ai`](https://github.com/diagridio/dotnet-ai), and [`typescript-ai`](https://github.com/diagridio/typescript-ai): an extension SDK for the open-source [Dapr](https://github.com/dapr/dapr) project that wraps AI agent frameworks in Dapr Workflows so agents can recover from failures, persist state across restarts, and scale effectively — for agent frameworks whose runtime lives natively in Rust rather than being callable from Python/.NET/TypeScript.


## Getting started

### Prerequisites

- **Rust 1.88 or newer**, e.g. via [rustup](https://rustup.rs) — check with `rustc --version`.
- **Dapr**, set up for local development: [install the Dapr CLI](https://docs.dapr.io/getting-started/install-dapr-cli/), then run `dapr init`, which starts the Redis, placement and scheduler containers (Docker required) that Dapr Workflows run on. Validated with Dapr 1.18.
- **Goose**, installed:

  ```bash
  curl -fsSL https://github.com/aaif-goose/goose/releases/download/stable/download_cli.sh | bash
  ```

  `diagrid-goose` is validated against Goose v1.54.0; to install exactly that version, change the end of the command to `| GOOSE_VERSION=v1.54.0 bash`.
- **A model provider for Goose.** Installing Goose is not enough: without a provider, the quickstart stops with `Configuration value not found: GOOSE_PROVIDER`. Set one in either of two ways:
  - Run `goose configure` (the installer offers it too): choose a provider and model, and enter its API key. Goose saves this in its config file, and you can re-run `goose configure` any time.
  - Or export it in the shell you run the quickstart from, e.g. for Anthropic:

    ```bash
    export GOOSE_PROVIDER=anthropic GOOSE_MODEL=claude-sonnet-5-5 ANTHROPIC_API_KEY=sk-ant-...
    export GOOSE_DISABLE_KEYRING=1
    ```

    For OpenAI, use `GOOSE_PROVIDER=openai GOOSE_MODEL=gpt-4.1-mini OPENAI_API_KEY=sk-...`. `GOOSE_DISABLE_KEYRING=1` keeps Goose from reaching for a system keyring; on servers and in containers there isn't one, so always set it there — Goose sets the same flag for the unattended runs its own scheduler starts.

  Either way, `goose info -v` should now show your provider and model.

### Run the quickstart

```bash
git clone https://github.com/diagridio/rust-ai
cd rust-ai/crates/diagrid-goose
dapr run --app-id goose-quickstart --resources-path ./examples/resources \
    -- cargo run --example quickstart
```

[`examples/quickstart.rs`](https://github.com/diagridio/rust-ai/blob/main/crates/diagrid-goose/examples/quickstart.rs) runs a two-turn conversation with Goose as a Dapr Workflow, one activity per turn, and prints something like:

```text
Turn 1
  you:   Pick a random fruit and reply with only its name.
  goose: Mango

Turn 2
  you:   In one sentence: where in the world does it grow best?
  goose: Mangoes grow best in the tropics, especially India.

The conversation is saved as Goose session 20261013_1; print it with `goose session export --session-id 20261013_1`.
```

To send your own messages, pass one per turn:

```bash
dapr run --app-id goose-quickstart --resources-path ./examples/resources \
    -- cargo run --example quickstart -- "Plan a weekend in Lisbon." "Make it cheaper."
```

### See it survive a crash

Run the quickstart again, press Ctrl-C while Goose is still answering, then run the exact same command once more. The workflow picks up where it stopped: turns that already finished aren't run again, and the one you interrupted is completed.

### Use it in your own app

Add `diagrid-goose` with `cargo add diagrid-goose`, or in `Cargo.toml`:

```toml
[dependencies]
diagrid-goose = "0.1"
dapr = { version = "0.19.0", features = ["workflow"] }
tokio = { version = "1", features = ["full"] }
serde_json = "1"
anyhow = "1"
```

```rust
use std::time::Duration;

use dapr::workflow::{FetchOptions, RuntimeStatus, ScheduleOptions};
use diagrid_goose::{GooseWorkflowInput, GooseWorkflowOutput, WORKFLOW_NAME};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Connect to the sidecar (local Dapr or Catalyst), register the Goose
    // workflow and its per-turn activity, and start serving them.
    let mut client = diagrid_goose::workflow_client().await?;
    diagrid_goose::register(client.registry_mut());
    let worker = client.start_worker().await?;

    let input = GooseWorkflowInput {
        program: "goose".to_string(),
        args: vec!["acp".to_string()],
        // Extra environment for Goose, e.g. provider settings.
        env: vec![],
        // Where Goose works. Its tool calls are approved automatically, so it
        // may change files here.
        cwd: std::env::temp_dir(),
        // One message per turn, all in the same Goose session.
        tasks: vec![
            "Write a haiku about durable execution.".to_string(),
            "Now translate it into French.".to_string(),
        ],
    };
    let instance_id = client
        .schedule_workflow(WORKFLOW_NAME, ScheduleOptions::new().try_with_input(input)?)
        .await?;

    let done = client
        .wait_for_workflow_completion_with_options(
            &instance_id,
            FetchOptions::new().with_fetch_payloads(true),
            Some(Duration::from_secs(600)),
        )
        .await?;
    anyhow::ensure!(
        done.runtime_status == RuntimeStatus::Completed,
        "workflow ended {:?}: {:?}",
        done.runtime_status,
        done.failure_details
    );
    let output: GooseWorkflowOutput =
        serde_json::from_str(done.serialized_output.as_deref().unwrap_or_default())?;
    println!("{}", output.final_response);

    worker.shutdown().await?;
    Ok(())
}
```

Run it next to a Dapr sidecar: `dapr run --app-id my-agent -- cargo run`. The state store `dapr init` sets up already works for Dapr Workflows; pass `--resources-path` to use your own components instead.

### Run it on Diagrid Catalyst

The same app runs against a [Catalyst](https://www.diagrid.io/catalyst) project with no code change: `diagrid dev run --project my-project --id my-agent -- cargo run` hands it the project's endpoint and API token. That is why the example connects with `diagrid_goose::workflow_client()` rather than `WorkflowClient::new()`. The Dapr Rust SDK (`dapr` 0.19.0) dials its sidecar in plaintext and sends no API token, which works for a local sidecar but not for Catalyst, whose endpoint needs TLS and the app's `DAPR_API_TOKEN` on every call. `workflow_client()` reads the same environment as `WorkflowClient::new()`, plus `DAPR_API_TOKEN`, and when the endpoint needs TLS (`https://` or `?tls=true`) or a token is set, it connects through an in-process loopback relay that adds them. Against a plain local sidecar it is exactly `WorkflowClient::new()`. Once the SDK handles TLS and the token itself, the relay goes away and this function keeps working.

### Good to know

- **Goose runs unattended.** Tool permission requests are approved automatically, so point `cwd` at a directory you're comfortable with Goose changing.
- **Provider settings can be per workflow.** `env` is added on top of the worker's own environment for every Goose process the workflow starts, so it can carry `GOOSE_PROVIDER` or `GOOSE_MODEL`. It is part of the workflow's recorded input, which anyone with access to the workflow store can read, so leave API keys in the worker's own environment: Goose inherits that too.
- **Goose's session store has to outlive the worker.** Goose keeps sessions in its own SQLite store (`GOOSE_PATH_ROOT`, by default under `~/.local/share/goose`), and a turn can only resume against the store its session started in — in a container, put it on a persistent volume.

### Examples

| Example | What it shows |
| --- | --- |
| [`quickstart`](https://github.com/diagridio/rust-ai/blob/main/crates/diagrid-goose/examples/quickstart.rs) | A two-turn Goose conversation as a durable workflow, using your configured model provider. |
| [`goose_crash_recovery`](https://github.com/diagridio/rust-ai/blob/main/crates/diagrid-goose/examples/goose_crash_recovery.rs) | Self-checking crash test: the worker is killed in the middle of a turn, and a restart resumes it. Uses a built-in stand-in for the model, so no API key needed; takes two runs (steps in the file). |
| [`crash_recovery`](https://github.com/diagridio/rust-ai/blob/main/crates/diagrid-goose/examples/crash_recovery.rs) | The same kind of crash test for a plain Dapr workflow, without Goose. |

## Usage analytics

`diagrid-goose` reports anonymous usage so we can see which versions and platforms are in use. It sends:

- the crate name (`diagrid-goose`) and its version
- your operating system and CPU architecture
- the Rust compiler version the crate was built with

It sends this at most once per process, when `diagrid_goose::register()` sets up the worker. It never sends anything from inside a workflow.

It never sends prompts, session contents, file paths or hostnames, and the request carries no personal or application data. As with any web request, the receiving service sees the request's source IP address, and Reo uses that address to infer the organisation and rough location the request came from. The data shows which versions and platforms are in use, and which organisations use the crate.

Nothing is sent when any of these is the case:

- `KUBERNETES_SERVICE_HOST` is set.
- A CI environment is detected. `CI` counts unless it is empty or `false`, `0`, `no` or `off`. `GITHUB_ACTIONS`, `GITLAB_CI`, `CIRCLECI`, `TRAVIS` and `TF_BUILD` count when set to `1`, `true`, `yes` or `on`. `BUILDKITE` and `JENKINS_URL` count when set to anything.
- The process is pointed at Diagrid Catalyst: `DAPR_API_TOKEN` is set, or `DAPR_GRPC_ENDPOINT` or `DAPR_HTTP_ENDPOINT` points at a `diagrid.io` host.

The request is a single `GET` to `https://telemetry.diagrid.io/data`, made in the background with a 2-second limit. Failures are ignored. The service is operated for Diagrid by Reo; see the [Reo privacy policy](https://www.reo.dev/privacy-policy).

To turn it off, set any one of these to `1`:

- `DO_NOT_TRACK`
- `SCARF_NO_ANALYTICS`
- `DIAGRID_NO_ANALYTICS`

`true`, `yes` and `on` also work.

## Releasing

1. Bump `version` in `[workspace.package]` in `Cargo.toml` (and refresh `Cargo.lock`), and merge it to `main`.
2. Tag the merge commit `vX.Y.Z`, matching that version exactly, and push the tag.
3. The `Release` workflow checks the tag against the crate version and publishes `diagrid-goose` to crates.io.

The crates.io API token is the repository secret `CARGO_REGISTRY_TOKEN`. CI also runs `cargo publish --dry-run` on every pull request.

## Community

Have questions, hit a bug, or want to share what you're building? Join the [Diagrid Community Discord](https://diagrid.ws/diagrid-community) to connect with the team and other users.

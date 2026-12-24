//! `testcontainers`-backed drivers for third-party clients.
//!
//! # One container per client, reused across the whole matrix
//!
//! Each [`ClientContainer`] is started once for the entire matrix,
//! and then `exec`'d once per scenario. This is because starting a container
//! per scenario would just slow down the matrix.
//!
//! # Reaching the host
//!
//! The scenario server runs on the host and binds `0.0.0.0`. Containers are
//! given a `host.docker.internal` alias pointing at the host gateway (which runs
//! the scenario server).

use std::path::PathBuf;
use std::time::Duration;

use testcontainers::core::{ExecCommand, Host, ImageExt, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage};

use crate::client::{ClientSpec, ImageSpec, Observation, ScenarioArgs};

/// Hostname inside every client container that resolves to the host gateway.
pub const HOST_ALIAS: &str = "host.docker.internal";

/// Marker the driver prints when it is idle and ready for execs.
const READY_MARKER: &str = "interop-driver ready";

/// How long a single scenario may take before it is treated as a failure.
///
/// Generous enough for the 1 MiB and 64 MiB transfers on a loaded CI runner,
/// but bounded so a hung client cannot stall the suite indefinitely.
pub const SCENARIO_TIMEOUT: Duration = Duration::from_secs(180);

/// A running client container that can execute scenarios.
pub struct ClientContainer {
    container: ContainerAsync<GenericImage>,
    spec: &'static ClientSpec,
}

impl ClientContainer {
    /// Starts the container for `spec` and waits until it can run commands.
    pub async fn start(spec: &'static ClientSpec) -> Result<Self, String> {
        let image = match spec.image {
            Some(ImageSpec::Registry { image }) => registry_image(image),
            Some(ImageSpec::Build {
                tag,
                context,
                target,
            }) => build_image(tag, context, target)
                .map_err(|err| format!("{}: failed to build image {tag}: {err}", spec.name))?,
            None => {
                return Err(format!(
                    "{}: no container image configured, so it cannot be started",
                    spec.name
                ))
            }
        };

        // Driver announces readiness and idles when run this way.
        let container = image
            .with_wait_for(WaitFor::message_on_stdout(READY_MARKER))
            .with_cmd(std::iter::empty::<String>())
            .with_host(HOST_ALIAS, Host::HostGateway)
            .with_startup_timeout(Duration::from_secs(120))
            .start()
            .await
            .map_err(|err| format!("{}: failed to start container: {err}", spec.name))?;

        Ok(Self { container, spec })
    }

    /// The client this container represents.
    pub fn spec(&self) -> &'static ClientSpec {
        self.spec
    }

    /// Runs one scenario inside the container and parses its observations.
    pub async fn run(&self, args: &ScenarioArgs) -> Result<Vec<Observation>, String> {
        let entrypoint = self
            .spec
            .entrypoint
            .clone()
            .ok_or_else(|| format!("{}: no driver entrypoint configured", self.spec.name))?;

        let mut cmd: Vec<String> = vec![entrypoint.program.to_owned()];
        cmd.extend(entrypoint.args.iter().map(|arg| (*arg).to_owned()));
        cmd.extend(args.to_argv());

        let mut result =
            tokio::time::timeout(SCENARIO_TIMEOUT, self.container.exec(ExecCommand::new(cmd)))
                .await
                .map_err(|_| {
                    format!(
                        "{}: {} over {} did not finish within {SCENARIO_TIMEOUT:?}",
                        self.spec.name,
                        args.scenario,
                        args.protocol.name()
                    )
                })?
                .map_err(|err| format!("{}: exec failed: {err}", self.spec.name))?;

        let stdout = result
            .stdout_to_vec()
            .await
            .map_err(|err| format!("{}: reading stdout failed: {err}", self.spec.name))?;
        let stderr = result
            .stderr_to_vec()
            .await
            .map_err(|err| format!("{}: reading stderr failed: {err}", self.spec.name))?;

        let stdout = String::from_utf8_lossy(&stdout).to_string();
        let lines: Vec<&str> = stdout
            .lines()
            .filter(|line| line.starts_with("status="))
            .collect();
        if lines.is_empty() {
            return Err(format!(
                "{}: {} over {} printed no observation line\nstdout: {}\nstderr: {}",
                self.spec.name,
                args.scenario,
                args.protocol.name(),
                stdout.trim(),
                String::from_utf8_lossy(&stderr).trim()
            ));
        }

        lines
            .iter()
            .map(|line| {
                Observation::parse(line).map_err(|err| {
                    format!(
                        "{}: {} over {}: {err}",
                        self.spec.name,
                        args.scenario,
                        args.protocol.name()
                    )
                })
            })
            .collect()
    }
}

/// Splits a pinned registry reference into an image and a tag.
fn split_reference(reference: &str) -> (&str, &str) {
    reference.rsplit_once(':').unwrap_or((reference, "latest"))
}

/// Builds an image handle from a pinned registry reference.
fn registry_image(reference: &str) -> GenericImage {
    let (image, tag) = split_reference(reference);
    GenericImage::new(image, tag)
}

/// Builds an image from a checked-in Dockerfile under `interop/clients/`.
fn build_image(tag: &str, context: &str, target: &str) -> Result<GenericImage, String> {
    let context_dir = docker_dir().join(context);
    let dockerfile = docker_dir().join(context).join("Dockerfile");
    if !dockerfile.exists() {
        return Err(format!("missing Dockerfile {}", dockerfile.display()));
    }

    // Use docker directly so to be able to select a named stage
    let output = std::process::Command::new("docker")
        .arg("build")
        .arg("--tag")
        // Tag explicitly, because an empty tag would make the reference invalid.
        .arg(format!("{tag}:latest"))
        .arg("--target")
        .arg(target)
        .arg("--file")
        .arg(&dockerfile)
        .arg(&context_dir)
        .output()
        .map_err(|err| format!("could not run `docker build`: {err}"))?;

    if !output.status.success() {
        return Err(format!(
            "`docker build` failed for {}:\n{}",
            dockerfile.display(),
            String::from_utf8_lossy(&output.stderr)
        ));
    }

    Ok(GenericImage::new(tag, "latest"))
}

/// Locates `interop/clients` relative to this crate's manifest directory.
fn docker_dir() -> PathBuf {
    crate_dir().join("clients")
}

/// Root of this crate, used as the docker build context.
fn crate_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

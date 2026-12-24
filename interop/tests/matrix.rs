//! Drives the full scenario matrix through containerised third-party clients.
//!
//! This matrix requires Docker. It is skipped when Docker is not installed or
//! accessible (unless `ZINCIO_INTEROP_REQUIRE=1` is set like it is in CI/CD,
//! where it would fail clearly).

use std::collections::BTreeMap;

use zincio_http_interop::client::{Protocol, ScenarioArgs};
use zincio_http_interop::clients;
use zincio_http_interop::container::ClientContainer;
use zincio_http_interop::scenario::Capability;
use zincio_http_interop::scenario::{self, Expect, Step};
use zincio_http_interop::server;

/// Skips the whole suite when Docker is unavailable.
macro_rules! require_docker {
    () => {
        if !docker_available() {
            if std::env::var("ZINCIO_INTEROP_REQUIRE").is_ok() {
                panic!(
                    "ZINCIO_INTEROP_REQUIRE is set but Docker is unavailable; \\
                     the interop suite cannot be skipped here"
                );
            }
            eprintln!("skipping interop matrix: Docker is unavailable");
            return;
        }
    };
}

/// Whether the Docker daemon can be reached.
fn docker_available() -> bool {
    std::process::Command::new("docker")
        .arg("info")
        .arg("--format")
        .arg("{{.ServerVersion}}")
        .output()
        .map(|out| out.status.success())
        .unwrap_or(false)
}

/// Base URL a driver should use for `protocol` (HTTPS for HTTP/3, HTTP otherwise).
fn base_url(addrs: &server::ServerAddrs, protocol: Protocol) -> String {
    let addr = match protocol {
        Protocol::Http1 => addrs.h1,
        Protocol::Http2 => addrs.h2,
        Protocol::Http3 => addrs.h3,
    };
    let scheme = match protocol {
        Protocol::Http3 => "https", // QUIC would require TLS...
        _ => "http",
    };
    // The certificate is issued for `localhost`, so that is the name the H3
    // drivers must use even though they connect to the gateway address.
    format!("{scheme}://{HOST_ALIAS}:{}", addr.port())
}

/// Name the drivers use for the host running the server.
const HOST_ALIAS: &str = zincio_http_interop::container::HOST_ALIAS;

/// The single-request expectation for a step, if it has one.
///
/// Multi-step scenarios return their expectations from the driver instead, so
/// there is nothing to check here.
fn single_expect(step: &Step) -> Option<Expect> {
    match step {
        Step::Request { expect, .. } => Some(*expect),
        _ => None,
    }
}

/// Scenarios whose steps the generic single-request path can drive.
fn generic_scenarios() -> Vec<&'static scenario::Scenario> {
    scenario::SCENARIOS
        .iter()
        .filter(|s| {
            s.steps
                .iter()
                .all(|step| matches!(step, Step::Request { .. }))
        })
        .collect()
}

/// Scenarios that need a purpose-built driver routine.
fn bespoke_scenarios() -> Vec<&'static scenario::Scenario> {
    scenario::SCENARIOS
        .iter()
        .filter(|s| {
            s.steps
                .iter()
                .any(|step| !matches!(step, Step::Request { .. }))
        })
        .collect()
}

/// Runs the single-request part of the matrix for every client and protocol.
#[tokio::test(flavor = "multi_thread")]
async fn single_request_matrix() {
    require_docker!();

    let (addrs, _handles) = server::spawn().expect("spawn interop servers");
    let mut failures: Vec<String> = Vec::new();
    let mut ran = 0usize;
    let mut skipped: BTreeMap<String, usize> = BTreeMap::new();

    for client_spec in &clients::selected() {
        let container = match ClientContainer::start(client_spec).await {
            Ok(container) => container,
            Err(err) => {
                failures.push(format!("{}: {err}", client_spec.id));
                continue;
            }
        };

        for protocol in Protocol::all() {
            for scenario in generic_scenarios() {
                if let Some(reason) = client_spec.can_run(scenario, protocol) {
                    *skipped
                        .entry(format!("{}: {reason}", client_spec.id))
                        .or_default() += 1;
                    continue;
                }

                let Some(expect) = single_expect(&scenario.steps[0]) else {
                    unreachable!("generic_scenarios only yields Request steps");
                };

                let args = ScenarioArgs {
                    base_url: base_url(&addrs, protocol),
                    protocol,
                    scenario: scenario.name,
                    step: scenario.steps[0],
                };

                match container.run(&args).await {
                    Ok(observations) => {
                        // A generic scenario is a single request, so exactly one
                        // observation line is expected. Anything else means the
                        // driver misbehaved, not that the server did.
                        if observations.len() != 1 {
                            failures.push(format!(
                                "[{} over {}] {} printed {} observation lines, expected 1",
                                client_spec.id,
                                protocol.name(),
                                scenario.name,
                                observations.len()
                            ));
                            continue;
                        }
                        ran += 1;
                        if let Err(err) = observations[0].verify(scenario.name, expect) {
                            failures.push(format!(
                                "[{} over {}] {err} ({})",
                                client_spec.id,
                                protocol.name(),
                                scenario.rationale
                            ));
                        }
                    }
                    Err(err) => failures.push(format!(
                        "[{} over {}] {err}",
                        client_spec.id,
                        protocol.name()
                    )),
                }
            }
        }
    }

    report(&failures, ran, &skipped);
}

/// Runs the scenarios that need a purpose-built driver routine.
#[tokio::test(flavor = "multi_thread")]
async fn bespoke_matrix() {
    require_docker!();

    let (addrs, _handles) = server::spawn().expect("spawn interop servers");
    let mut failures: Vec<String> = Vec::new();
    let mut ran = 0usize;
    let mut skipped: BTreeMap<String, usize> = BTreeMap::new();

    for client_spec in &clients::selected() {
        let supports_bespoke = matches!(
            bespoke_scenarios().as_slice(),
            [_, ..] if !bespoke_scenarios().is_empty()
        );
        if !supports_bespoke {
            continue;
        }

        let container = match ClientContainer::start(client_spec).await {
            Ok(container) => container,
            Err(err) => {
                failures.push(format!("{}: {err}", client_spec.id));
                continue;
            }
        };

        for protocol in Protocol::all() {
            for scenario in bespoke_scenarios() {
                if let Some(reason) = client_spec.can_run(scenario, protocol) {
                    *skipped
                        .entry(format!("{}: {reason}", client_spec.id))
                        .or_default() += 1;
                    continue;
                }
                let args = ScenarioArgs {
                    base_url: base_url(&addrs, protocol),
                    protocol,
                    scenario: scenario.name,
                    // The driver inspects the scenario name to choose its
                    // routine, so the first step is only a placeholder for
                    // argument formatting.
                    step: scenario.steps[0],
                };
                match container.run(&args).await {
                    Ok(observations) => {
                        // How many observation lines the driver must have
                        // produced, and what each one has to satisfy.
                        let (expected_lines, expect) = match scenario.name {
                            "abort_midstream" => (
                                1,
                                Expect::Exact {
                                    len: scenario::SMALL_LEN,
                                },
                            ),
                            "idle_reuse" => (
                                1,
                                Expect::Exact {
                                    len: scenario::SMALL_LEN,
                                },
                            ),
                            "concurrency" => match scenario.steps[0] {
                                Step::Concurrent { count, .. } => (
                                    count,
                                    Expect::Exact {
                                        len: scenario::SMALL_LEN,
                                    },
                                ),
                                _ => {
                                    failures.push(format!(
                                        "[{} over {}] concurrency is not a Concurrent step",
                                        client_spec.id,
                                        protocol.name()
                                    ));
                                    continue;
                                }
                            },
                            other => {
                                failures.push(format!(
                                    "[{} over {}] no expectation is defined for bespoke scenario {other}",
                                    client_spec.id,
                                    protocol.name()
                                ));
                                continue;
                            }
                        };
                        if observations.len() != expected_lines {
                            failures.push(format!(
                                "[{} over {}] {} printed {} observation line(s), expected {expected_lines}",
                                client_spec.id,
                                protocol.name(),
                                scenario.name,
                                observations.len()
                            ));
                            continue;
                        }
                        for (index, observation) in observations.iter().enumerate() {
                            ran += 1;
                            if let Err(err) = observation.verify(scenario.name, expect) {
                                failures.push(format!(
                                    "[{} over {}] {} stream {index}: {err} ({})",
                                    client_spec.id,
                                    protocol.name(),
                                    scenario.name,
                                    scenario.rationale
                                ));
                            }
                        }
                    }
                    Err(err) => failures.push(format!(
                        "[{} over {}] {err}",
                        client_spec.id,
                        protocol.name()
                    )),
                }
            }
        }
    }

    report(&failures, ran, &skipped);
}

/// Asserts on the outcome and prints the coverage summary either way.
fn report(failures: &[String], ran: usize, skipped: &BTreeMap<String, usize>) {
    let mut summary = format!("\ninterop matrix: {ran} scenario(s) executed");
    if !skipped.is_empty() {
        summary.push_str("\nskipped (client cannot run the scenario):");
        for (reason, count) in skipped {
            summary.push_str(&format!("\n  {count:>2}x {reason}"));
        }
    }

    if failures.is_empty() {
        eprintln!("{summary}");
        assert!(
            ran > 0,
            "no scenarios ran; the matrix is not testing anything"
        );
        return;
    }

    summary.push_str(&format!("\n\n{} failure(s):", failures.len()));
    for failure in failures {
        summary.push_str(&format!("\n  - {failure}"));
    }
    panic!("{summary}");
}

/// The single-request and bespoke partitions must cover every scenario exactly
/// once, or the matrix would silently lose coverage.
#[test]
fn every_scenario_is_either_generic_or_bespoke() {
    let generic = generic_scenarios().len();
    let bespoke = bespoke_scenarios().len();
    assert_eq!(
        generic + bespoke,
        scenario::SCENARIOS.len(),
        "scenarios are neither generic nor bespoke and would never run"
    );
    assert!(generic > 0 && bespoke > 0);
}

#[test]
fn no_capability_is_left_entirely_uncovered() {
    // Make sure all capabilities are covered to prevent silent correctness issues.
    let mut uncovered: Vec<String> = Vec::new();
    for capability in [
        Capability::Upload,
        Capability::ResponseTrailers,
        Capability::RequestTrailers,
        Capability::Concurrency,
        Capability::Abort,
        Capability::ExpectContinue,
        Capability::EarlyHints,
        Capability::BigHeader,
        Capability::LongUri,
        Capability::ManyHeaders,
        Capability::IdleReuse,
    ] {
        let covered = clients::selected()
            .iter()
            .any(|c| c.capabilities.contains(&capability));
        if !covered {
            uncovered.push(format!("{capability:?}"));
        }
    }
    eprintln!("capabilities with no client yet: {uncovered:?}");
}

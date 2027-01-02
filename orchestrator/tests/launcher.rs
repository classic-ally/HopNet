//! RFC-029 S8: the container class end to end, through `hopnet launch`
//! and the `linux-artifact` provider, under the runtime's restart policy
//! as an operator runs it.
//!
//! - `launcher-crossing`: every node stages the next release from a
//!   local feed (a real, version-bumped static build), the mesh seals for
//!   it, each node flips its profile and exits 75, the restart policy
//!   brings it back, and the launcher runs the new bytes into epoch 2;
//!   no version override anywhere.
//! - `launcher-nas-join`: a fresh `releaseImage` container joins a running
//!   mesh from an empty volume, as a NAS would, answers `hopnet health`,
//!   then crosses the same upgrade with it.
//! - `launcher-broken-release`: the same boundary with a release that
//!   dies at boot; three aborts and the launcher refuses it, runs the
//!   previous generation, which parks; a rollback brings the mesh back.
//! - `launcher-seed-held`: one node moves to `releaseImage`, then to the
//!   next release's image; seed-guard holds the newer seed, so the node
//!   stays on the mesh's version and keeps deciding with it.
//!
//! Before running:
//! - the feed: `scripts/build-orch-feed.sh` (served from
//!   `HOPNET_ORCH_FEED_DIR`, default `dist/orch-feed`)
//! - the release images, for `launcher-nas-join` and `launcher-seed-held`:
//!   `podman load -i $(nix build --print-out-paths .#releaseImage-x86_64)`
//!   and the same for `.#releaseImage-x86_64-next`

use anyhow::Result;
use bollard::Docker;
use bollard::models::{ContainerCreateBody, EndpointSettings, HostConfig, NetworkingConfig};
use std::collections::HashMap;
use std::time::{Duration, Instant};

use crate::naming;
use crate::tests::files::upload_file;
use crate::tests::regenesis::{
    attest_and_freeze, decided_height, event_mark, find_container_id, get_json, post_json,
    reauth_node, recreate_node_with_env, regenesis_status, wait_for_convergence,
    wait_for_exit_code,
};
use crate::tests::version_enforcement::container_logs;
use crate::tests::{Check, NodeInfo, TestResult, TestScenario, print_and_add_check};

/// The release the feed serves: `nix/next-version.nix`, which builds it.
pub(crate) const NEXT_VERSION: &str = "2026.12.99";

/// Where `launcher-seed-held` keeps the moved node's layout (see
/// `HOPNET_ORCH_LAUNCH_ROOT` in main.rs).
const RELEASE_LAUNCH_ROOT: &str = "/root/.local/share/hopnet/.launch-release";

pub struct LauncherCrossing;
pub struct LauncherNasJoin;
pub struct LauncherBrokenRelease;
pub struct LauncherSeedHeld;

/// Serve the feed directory on the mesh network as `feed:8080`, from the
/// orchestrator image's busybox. Replaces a feed left by an earlier run.
async fn start_feed(docker: &Docker, mesh_id: u32) -> Result<()> {
    let dir = std::env::var("HOPNET_ORCH_FEED_DIR").unwrap_or_else(|_| "dist/orch-feed".into());
    let dir = std::fs::canonicalize(&dir).map_err(|e| {
        anyhow::anyhow!("feed directory {dir}: {e} (build it with scripts/build-orch-feed.sh)")
    })?;
    let name = naming::feed_container_name(mesh_id);
    let _ = docker
        .remove_container(
            &name,
            Some(
                bollard::query_parameters::RemoveContainerOptionsBuilder::new()
                    .force(true)
                    .build(),
            ),
        )
        .await;

    let mut endpoints = HashMap::new();
    endpoints.insert(
        naming::network_name(mesh_id),
        EndpointSettings {
            aliases: Some(vec!["feed".to_string()]),
            ..Default::default()
        },
    );
    let mut labels = HashMap::new();
    labels.insert("hopnet.mesh_id".to_string(), mesh_id.to_string());
    labels.insert("hopnet.role".to_string(), "feed".to_string());
    labels.insert(
        naming::CHECKOUT_LABEL.to_string(),
        naming::checkout_hash().to_string(),
    );
    let config = ContainerCreateBody {
        image: Some(naming::image_ref()),
        entrypoint: Some(
            ["busybox", "httpd", "-f", "-p", "8080", "-h", "/feed"]
                .map(String::from)
                .to_vec(),
        ),
        labels: Some(labels),
        networking_config: Some(NetworkingConfig {
            endpoints_config: Some(endpoints),
        }),
        host_config: Some(HostConfig {
            binds: Some(vec![format!("{}:/feed:ro", dir.display())]),
            ..Default::default()
        }),
        ..Default::default()
    };
    let options = bollard::query_parameters::CreateContainerOptionsBuilder::default()
        .name(&name)
        .build();
    let id = docker.create_container(Some(options), config).await?.id;
    docker
        .start_container(
            &id,
            None::<bollard::query_parameters::StartContainerOptions>,
        )
        .await?;
    println!("  feed {name} serving {}", dir.display());
    Ok(())
}

/// Ask every node to poll its provider now (the cron's tick, on demand),
/// which auto-stages the feed's release. Returns what each node said.
async fn tick_everywhere(nodes: &[NodeInfo]) -> Result<Vec<String>> {
    let mut reports = Vec::new();
    for node in nodes {
        let (status, body) = post_json(node, "/api/maintenance/upgrade-tick", None).await?;
        reports.push(format!("node {}: {status} {body}", node.node_id));
    }
    Ok(reports)
}

/// After a seal: every node's first exit (the flip's 75), then every node
/// back up under the restart policy, re-authenticated.
async fn exits_and_returns(
    result: &mut TestResult,
    docker: &Docker,
    mesh_id: u32,
    nodes: &[NodeInfo],
    since: &str,
) -> Result<Option<Vec<NodeInfo>>> {
    let mut codes = Vec::new();
    for node in nodes {
        codes.push(
            wait_for_exit_code(
                docker,
                mesh_id,
                node.node_id,
                since,
                Duration::from_secs(300),
            )
            .await?,
        );
    }
    let all_75 = codes.iter().all(|c| *c == Some(75));
    print_and_add_check(
        result,
        Check {
            name: "Every node flips its profile and exits 75 at the seal".to_string(),
            passed: all_75,
            detail: Some(format!("exit codes: {codes:?}")),
        },
    );
    if !all_75 {
        return Ok(None);
    }
    let mut fresh = Vec::new();
    for node in nodes {
        fresh.push(reauth_node(docker, mesh_id, node).await?);
    }
    Ok(Some(fresh))
}

/// Stage the feed's release, whose `hopnet --suites` names `write_floor`, on
/// every node and seal the mesh for it. Nobody in a fresh mesh has classical
/// keys, so a raised floor must not hold the start up.
/// Returns the mark taken before the seal, for the exits that follow,
/// and the tip before it.
async fn stage_and_seal(
    result: &mut TestResult,
    docker: &Docker,
    mesh_id: u32,
    nodes: &[NodeInfo],
    write_floor: u16,
) -> Result<Option<(String, u64)>> {
    start_feed(docker, mesh_id).await?;
    let reports = tick_everywhere(nodes).await?;
    let readiness = get_json(&nodes[0], "/api/views/upgrade-readiness").await?;
    println!("  ticks: {reports:?}");
    println!("  readiness: {readiness}");
    let tip = decided_height(&nodes[0]).await.unwrap_or(0);
    let since = event_mark();
    if attest_and_freeze(result, nodes, Some(NEXT_VERSION))
        .await?
        .is_none()
    {
        return Ok(None);
    }
    let readiness = get_json(&nodes[0], "/api/views/upgrade-readiness").await?;
    let suites: Vec<_> = readiness["mesh"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|node| node["staged_suites"].clone())
        .collect();
    let expected = serde_json::json!({"kem_write_floor": write_floor, "kem_read_floor": 0});
    print_and_add_check(
        result,
        Check {
            name: format!("Every node attested what the release works with ({expected})"),
            passed: suites.len() == nodes.len() && suites.iter().all(|s| *s == expected),
            detail: Some(format!("{suites:?}")),
        },
    );
    Ok(Some((since, tip)))
}

/// Cross into the feed's release with every listed node, and check they all
/// run its real bytes in epoch 2 and keep deciding.
async fn cross_to_next(
    result: &mut TestResult,
    docker: &Docker,
    mesh_id: u32,
    nodes: &[NodeInfo],
) -> Result<()> {
    let Some((since, tip)) = stage_and_seal(result, docker, mesh_id, nodes, 0).await? else {
        return Ok(());
    };
    let Some(fresh) = exits_and_returns(result, docker, mesh_id, nodes, &since).await? else {
        return Ok(());
    };

    // The new bytes, not an override: the version is the binary's own.
    let mut seen = Vec::new();
    for node in &fresh {
        let v = regenesis_status(node).await?;
        seen.push((
            v["epoch"].as_str().unwrap_or("?").to_string(),
            v["running_version"].as_str().unwrap_or("?").to_string(),
        ));
    }
    print_and_add_check(
        result,
        Check {
            name: format!("Every node runs v{NEXT_VERSION} in epoch 2"),
            passed: seen
                .iter()
                .all(|(epoch, version)| epoch == "2" && version == NEXT_VERSION),
            detail: Some(format!("(epoch, running): {seen:?}")),
        },
    );

    let mut launched = true;
    for node in &fresh {
        let logs = container_logs(docker, mesh_id, node.node_id).await?;
        launched &= logs.contains(&format!("hopnet launch: running v{NEXT_VERSION}"));
    }
    print_and_add_check(
        result,
        Check {
            name: "The launcher ran the flipped profile on every node".to_string(),
            passed: launched,
            detail: None,
        },
    );

    upload_file(
        &fresh[0],
        "/",
        "after-the-launcher.txt",
        b"decided by the next release".to_vec(),
    )
    .await?;
    let (progressed, heights) = wait_for_convergence(&fresh, tip, 120).await;
    print_and_add_check(
        result,
        Check {
            name: "The crossed mesh decides past the seal".to_string(),
            passed: progressed,
            detail: Some(format!("heights: {heights:?}, tip before the seal: {tip}")),
        },
    );
    Ok(())
}

impl TestScenario for LauncherCrossing {
    fn name(&self) -> &'static str {
        "launcher-crossing"
    }

    fn description(&self) -> &'static str {
        "Stage a real next release from a feed, seal, flip + exit 75, restart policy, cross (RFC-029)"
    }

    async fn run(&self, mesh_id: u32, nodes: &[NodeInfo], _flags: &[String]) -> Result<TestResult> {
        let mut result = TestResult::new();
        anyhow::ensure!(nodes.len() == 3, "launcher-crossing expects a 3-node mesh");
        let docker = crate::sys::connect()?;
        println!("\nRunning launcher-crossing checks:");

        cross_to_next(&mut result, &docker, mesh_id, nodes).await?;
        Ok(result)
    }
}

/// Run a command in the container without a shell (`releaseImage` has
/// none), returning (exit code, output).
async fn exec_plain(docker: &Docker, container: &str, cmd: &[&str]) -> Result<(i64, String)> {
    use bollard::exec::{CreateExecOptions, StartExecResults};
    use tokio_stream::StreamExt;
    let exec = docker
        .create_exec(
            container,
            CreateExecOptions {
                attach_stdout: Some(true),
                attach_stderr: Some(true),
                cmd: Some(cmd.iter().map(|c| c.to_string()).collect::<Vec<_>>()),
                ..Default::default()
            },
        )
        .await?;
    let mut collected = String::new();
    if let StartExecResults::Attached { mut output, .. } = docker.start_exec(&exec.id, None).await?
    {
        while let Some(chunk) = output.next().await {
            collected.push_str(&chunk?.to_string());
        }
    }
    let inspect = docker.inspect_exec(&exec.id).await?;
    Ok((inspect.exit_code.unwrap_or(-1), collected))
}

impl TestScenario for LauncherNasJoin {
    fn name(&self) -> &'static str {
        "launcher-nas-join"
    }

    fn description(&self) -> &'static str {
        "A fresh releaseImage container joins a mesh as a NAS would, then crosses an upgrade with it (RFC-029)"
    }

    async fn run(&self, mesh_id: u32, nodes: &[NodeInfo], _flags: &[String]) -> Result<TestResult> {
        let mut result = TestResult::new();
        anyhow::ensure!(nodes.len() == 3, "launcher-nas-join expects a 3-node mesh");
        let docker = crate::sys::connect()?;
        println!("\nRunning launcher-nas-join checks:");
        let current = env!("CARGO_PKG_VERSION");

        // The join ceremony, on the operator image: an empty volume, the
        // mesh code, registration. The binding is dropped straight after,
        // since the feed container needs dockerImage's busybox.
        let runtime = crate::sys::detect_runtime(&docker).await?;
        let previous = std::env::var("HOPNET_ORCH_IMAGE").ok();
        unsafe { std::env::set_var("HOPNET_ORCH_IMAGE", format!("hopnet:{current}")) };
        let added = crate::add_nodes_to_mesh(&docker, mesh_id, 1, runtime).await;
        match previous {
            Some(image) => unsafe { std::env::set_var("HOPNET_ORCH_IMAGE", image) },
            None => unsafe { std::env::remove_var("HOPNET_ORCH_IMAGE") },
        }
        added?;
        let nas = reauth_node(
            &docker,
            mesh_id,
            &NodeInfo {
                node_id: nodes.len() as u32,
                ip_address: String::new(),
                port: 0,
                jwt_token: String::new(),
            },
        )
        .await?;
        let nas_id = nas.node_id;
        let container = find_container_id(&docker, mesh_id, nas_id).await?;

        let (health, said) = exec_plain(&docker, &container, &["/bin/hopnet", "health"]).await?;
        let logs = container_logs(&docker, mesh_id, nas_id).await?;
        let launched = logs.contains(&format!("hopnet launch: running v{current}"));
        print_and_add_check(
            &mut result,
            Check {
                name: "The image seeds its volume, runs the node, and is healthy".to_string(),
                passed: launched && health == 0,
                detail: Some(format!(
                    "launched: {launched}, health exit {health}: {}",
                    said.trim()
                )),
            },
        );

        let mut all = nodes.to_vec();
        all.push(nas);
        let tip = decided_height(&all[0]).await.unwrap_or(0);
        upload_file(
            &all[0],
            "/",
            "after-the-join.txt",
            b"seen by the NAS".to_vec(),
        )
        .await?;
        let (synced, heights) = wait_for_convergence(&all, tip, 120).await;
        print_and_add_check(
            &mut result,
            Check {
                name: "The joined node follows the mesh".to_string(),
                passed: synced,
                detail: Some(format!("heights: {heights:?}")),
            },
        );
        if !synced {
            return Ok(result);
        }

        cross_to_next(&mut result, &docker, mesh_id, &all).await?;
        Ok(result)
    }
}

impl TestScenario for LauncherBrokenRelease {
    fn name(&self) -> &'static str {
        "launcher-broken-release"
    }

    fn description(&self) -> &'static str {
        "A release that dies at boot: 3 aborts, refused, parked on the old bytes, rolled back (RFC-029)"
    }

    async fn run(&self, mesh_id: u32, nodes: &[NodeInfo], _flags: &[String]) -> Result<TestResult> {
        let mut result = TestResult::new();
        anyhow::ensure!(
            nodes.len() == 3,
            "launcher-broken-release expects a 3-node mesh"
        );
        let docker = crate::sys::connect()?;
        println!("\nRunning launcher-broken-release checks:");

        let Some((since, tip)) = stage_and_seal(&mut result, &docker, mesh_id, nodes, 2).await?
        else {
            return Ok(result);
        };
        // The flip's 75, then the release's three deaths: the node comes
        // back answering only once the launcher refuses the release and
        // runs the previous generation.
        let Some(parked) = exits_and_returns(&mut result, &docker, mesh_id, nodes, &since).await?
        else {
            return Ok(result);
        };

        let deadline = Instant::now() + Duration::from_secs(120);
        let mut views = Vec::new();
        loop {
            views.clear();
            for node in &parked {
                let v = regenesis_status(node).await?;
                views.push((
                    v["awaiting_upgrade"].as_bool().unwrap_or(false),
                    v["running_version"].as_str().unwrap_or("?").to_string(),
                    v["boundary_error"].as_str().unwrap_or("").to_string(),
                ));
            }
            let settled = views.iter().all(|(awaiting, running, error)| {
                *awaiting
                    && running == env!("CARGO_PKG_VERSION")
                    && error.contains("activation-refused")
            });
            if settled || Instant::now() > deadline {
                break;
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        let all_parked = views.iter().all(|(awaiting, running, error)| {
            *awaiting
                && running == env!("CARGO_PKG_VERSION")
                && error.contains("activation-refused")
        });
        print_and_add_check(
            &mut result,
            Check {
                name: "Refused after three aborts: parked on the old bytes, naming the refusal"
                    .to_string(),
                passed: all_parked,
                detail: Some(format!("(awaiting, running, boundary_error): {views:?}")),
            },
        );

        let mut refused = true;
        for node in &parked {
            let logs = container_logs(&docker, mesh_id, node.node_id).await?;
            refused &= logs.matches(&format!("v{NEXT_VERSION} exited 101")).count() == 3
                && logs.contains(&format!("v{NEXT_VERSION} died 3 times"));
        }
        print_and_add_check(
            &mut result,
            Check {
                name: "The launcher counted exactly three aborts before refusing".to_string(),
                passed: refused,
                detail: None,
            },
        );
        if !all_parked {
            return Ok(result);
        }

        // The operator's way out of a release that failed mesh-wide.
        let mut back = Vec::new();
        for node in &parked {
            let since = event_mark();
            let (status, body) = post_json(node, "/api/consensus/regenesis/rollback", None).await?;
            anyhow::ensure!(status == 202, "rollback refused: {status} {body}");
            let code = wait_for_exit_code(
                &docker,
                mesh_id,
                node.node_id,
                &since,
                Duration::from_secs(180),
            )
            .await?;
            anyhow::ensure!(code == Some(75), "rollback did not restart: {code:?}");
            back.push(reauth_node(&docker, mesh_id, node).await?);
        }
        let mut restored = Vec::new();
        for node in &back {
            let v = regenesis_status(node).await?;
            restored.push((
                v["epoch"].as_str().unwrap_or("?").to_string(),
                v["phase"].as_str().unwrap_or("?").to_string(),
                v["running_version"].as_str().unwrap_or("?").to_string(),
            ));
        }
        upload_file(
            &back[0],
            "/",
            "after-the-rollback.txt",
            b"decided by the old epoch".to_vec(),
        )
        .await?;
        let (progressed, heights) = wait_for_convergence(&back, tip, 120).await;
        print_and_add_check(
            &mut result,
            Check {
                name: "Rolled back: epoch 1, normal, the old version, deciding again".to_string(),
                passed: progressed
                    && restored.iter().all(|(epoch, phase, running)| {
                        epoch == "1" && phase == "normal" && running == env!("CARGO_PKG_VERSION")
                    }),
                detail: Some(format!(
                    "(epoch, phase, running): {restored:?}, heights: {heights:?}"
                )),
            },
        );
        Ok(result)
    }
}

impl TestScenario for LauncherSeedHeld {
    fn name(&self) -> &'static str {
        "launcher-seed-held"
    }

    fn description(&self) -> &'static str {
        "A re-pulled newer image: seed-guard holds its seed, the node stays on the mesh's version (RFC-029)"
    }

    async fn run(&self, mesh_id: u32, nodes: &[NodeInfo], _flags: &[String]) -> Result<TestResult> {
        let mut result = TestResult::new();
        anyhow::ensure!(nodes.len() == 3, "launcher-seed-held expects a 3-node mesh");
        let docker = crate::sys::connect()?;
        println!("\nRunning launcher-seed-held checks:");
        let current = env!("CARGO_PKG_VERSION");
        let moved = &nodes[2];

        // First onto this release's operator image, with a layout of its
        // own: the launcher seeds the static binary there.
        let release_image = format!("hopnet:{current}");
        let next_image = format!("hopnet:{NEXT_VERSION}");
        let env = [("HOPNET_ORCH_LAUNCH_ROOT", RELEASE_LAUNCH_ROOT)];
        recreate_node_with_env(&docker, mesh_id, moved.node_id, Some(&release_image), &env).await?;
        let on_release = reauth_node(&docker, mesh_id, moved).await?;
        let v = regenesis_status(&on_release).await?;
        print_and_add_check(
            &mut result,
            Check {
                name: format!("On {release_image}, the node runs v{current}"),
                passed: v["running_version"].as_str() == Some(current),
                detail: Some(format!("running {:?}", v["running_version"])),
            },
        );

        // Then the re-pull: a newer image, whose seed the mesh hasn't
        // agreed to.
        recreate_node_with_env(&docker, mesh_id, moved.node_id, Some(&next_image), &env).await?;
        let held = reauth_node(&docker, mesh_id, moved).await?;
        let v = regenesis_status(&held).await?;
        let logs = container_logs(&docker, mesh_id, moved.node_id).await?;
        let held_logged = logs.contains(&format!("seed v{NEXT_VERSION} held by seed-guard"));
        print_and_add_check(
            &mut result,
            Check {
                name: format!(
                    "On {next_image}, seed-guard holds the seed; the node runs v{current}"
                ),
                passed: held_logged && v["running_version"].as_str() == Some(current),
                detail: Some(format!(
                    "running {:?}, held logged: {held_logged}",
                    v["running_version"]
                )),
            },
        );

        let mut all = nodes[..2].to_vec();
        all.push(held);
        let tip = decided_height(&all[0]).await.unwrap_or(0);
        upload_file(
            &all[0],
            "/",
            "with-the-held-node.txt",
            b"still one mesh".to_vec(),
        )
        .await?;
        let (progressed, heights) = wait_for_convergence(&all, tip, 120).await;
        print_and_add_check(
            &mut result,
            Check {
                name: "The held node decides with the mesh".to_string(),
                passed: progressed,
                detail: Some(format!("heights: {heights:?}")),
            },
        );
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::NEXT_VERSION;

    // Impact: the feed serves what nix builds; a stale constant here would
    // wait for a version no node can stage.
    // Should: name the version nix/next-version.nix builds.
    #[test]
    fn next_version_matches_the_nix_build() {
        let nix = include_str!("../../nix/next-version.nix");
        assert!(
            nix.lines()
                .any(|l| l.trim() == format!("\"{NEXT_VERSION}\"")),
            "nix/next-version.nix does not build {NEXT_VERSION}"
        );
    }
}

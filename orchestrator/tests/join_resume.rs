//! A first join that is cut short (regenesis.md S7): the joiner keeps
//! trying, carries on after a restart, and a node whose JoinInfo is gone
//! can be added again under the identity the mesh already gave it.
//!
//! The cut is made by moving the boundary snapshot aside on every serving
//! node: once the epoch has decided past its genesis nobody can rebuild it,
//! so a joiner is refused for as long as the test wants.

use anyhow::Result;
use bollard::Docker;
use reqwest::StatusCode;
use std::time::{Duration, Instant};

use crate::tests::files::upload_file;

use crate::tests::persistence::{start_node, stop_node};
use crate::tests::regenesis::{
    PREVIOUS_RELEASE, coherence, cross_boundary, decided_height, exec_sh, find_container_id,
    get_json, level_snapshots, post_json, reauth_node, recreate_node_with_env, regenesis_status,
    release_crossing_target, wait_for_convergence, wait_for_epoch, wait_sealed_everywhere,
};
use crate::tests::version_enforcement::container_logs;
use crate::tests::{Check, NodeInfo, TestResult, TestScenario, print_and_add_check};

const DATA: &str = "/root/.local/share/hopnet";

pub struct JoinResume;

/// Take the snapshot away from the serving nodes, or give it back.
async fn serve_snapshot(docker: &Docker, mesh_id: u32, nodes: &[NodeInfo], on: bool) -> Result<()> {
    let (from, to) = if on { (".aside", "") } else { ("", ".aside") };
    for node in nodes {
        let id = find_container_id(docker, mesh_id, node.node_id).await?;
        let (code, out) = exec_sh(
            docker,
            &id,
            &format!(
                "f=$(find {DATA} -name 'regenesis-snapshot.bin{from}') && [ -n \"$f\" ] && \
                 mv \"$f\" \"${{f%{from}}}{to}\""
            ),
        )
        .await?;
        anyhow::ensure!(
            code == 0,
            "node {}: moving the snapshot: {out}",
            node.node_id
        );
    }
    Ok(())
}

async fn wait_for_log(docker: &Docker, mesh_id: u32, node_id: u32, needle: &str) -> Result<bool> {
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(90) {
        if container_logs(docker, mesh_id, node_id)
            .await?
            .contains(needle)
        {
            return Ok(true);
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    Ok(false)
}

/// (node id, pubkey) of every node the mesh knows.
async fn registered(node: &NodeInfo) -> Result<Vec<(i64, String)>> {
    let doc = get_json(node, "/api/nodes").await?;
    let mut rows: Vec<(i64, String)> = doc
        .as_array()
        .into_iter()
        .flatten()
        .map(|n| (n["node_id"].as_i64().unwrap_or(-1), n["pubkey"].to_string()))
        .collect();
    rows.sort();
    Ok(rows)
}

/// GET a public route of a node nobody can log in to yet.
async fn public_get(
    docker: &Docker,
    mesh_id: u32,
    node_id: u32,
    path: &str,
) -> Result<reqwest::Response> {
    let runtime = crate::sys::detect_runtime(docker).await?;
    let start = Instant::now();
    loop {
        let address = crate::get_external_addresses(docker, mesh_id, runtime)
            .await?
            .into_iter()
            .find(|(id, _, _)| *id == node_id);
        if let Some((_, host, port)) = address
            && let Ok(resp) = crate::insecure_client()
                .get(format!("https://{host}:{port}{path}"))
                .timeout(Duration::from_secs(3))
                .send()
                .await
        {
            return Ok(resp);
        }
        anyhow::ensure!(
            start.elapsed() < Duration::from_secs(60),
            "node {node_id} never answered {path}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// `GET /api/setup`: the status (404 while the node can still be set up)
/// and its key.
async fn setup_state(docker: &Docker, mesh_id: u32, node_id: u32) -> Result<(StatusCode, String)> {
    let resp = public_get(docker, mesh_id, node_id, "/api/setup").await?;
    Ok((resp.status(), resp.text().await?.trim().to_string()))
}

/// What the node's page shows of its first join; null when there is none.
async fn joining(docker: &Docker, mesh_id: u32, node_id: u32) -> Result<serde_json::Value> {
    let resp = public_get(docker, mesh_id, node_id, "/api/health").await?;
    Ok(resp.json::<serde_json::Value>().await?["joining"].take())
}

/// Wait for the page of a node whose attempts fail to say so.
async fn shows_retrying(docker: &Docker, mesh_id: u32, node_id: u32) -> Result<bool> {
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(60) {
        if joining(docker, mesh_id, node_id).await?["stage"] == "retrying" {
            return Ok(true);
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Ok(false)
}

fn joiner(node_id: u32) -> NodeInfo {
    NodeInfo {
        node_id,
        ip_address: String::new(),
        port: 0,
        jwt_token: String::new(),
    }
}

/// Once epoch `H` decides past its genesis, nobody can rebuild the
/// snapshot: moving the file aside really does cut a joiner off.
async fn decide_past(node: &NodeInfo, h: u64) -> Result<()> {
    upload_file(node, "/", "after.txt", b"after".to_vec()).await?;
    let start = Instant::now();
    while decided_height(node).await.unwrap_or(0) <= h {
        anyhow::ensure!(
            start.elapsed() < Duration::from_secs(60),
            "the epoch is idle"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    Ok(())
}

/// `node_id` has booted with its identity but no JoinInfo: enter the mesh
/// code, add it from the mesh, and expect the node it was before.
async fn add_again(
    result: &mut TestResult,
    docker: &Docker,
    mesh_id: u32,
    mesh: &[NodeInfo],
    node_id: u32,
    key_before: &str,
    epoch: &str,
) -> Result<NodeInfo> {
    let runtime = crate::sys::detect_runtime(docker).await?;
    let asks = wait_for_log(docker, mesh_id, node_id, "must be added again").await?;
    let (status, key) = setup_state(docker, mesh_id, node_id).await?;
    // Spelled as each release does: a suite tag came with 2026.12.3.
    let bytes = |key: &str| crate::node_key_bytes(key.trim_matches('"'));
    let same_key = bytes(&key)? == bytes(key_before)?;
    print_and_add_check(
        result,
        Check {
            name: "Without its JoinInfo it offers setup again, under the same key".to_string(),
            passed: asks && status == StatusCode::NOT_FOUND && same_key,
            detail: Some(format!(
                "asks: {asks}, setup: {status}, same key: {}",
                same_key
            )),
        },
    );

    let before = registered(&mesh[0]).await?;
    let code = crate::get_mesh_code(docker, mesh_id, runtime)
        .await?
        .ok_or_else(|| anyhow::anyhow!("no mesh code"))?;
    crate::submit_join_code(docker, mesh_id, node_id, runtime, &code).await?;
    let answer =
        crate::register_node_with_node_0(docker, mesh_id, node_id, "again", runtime).await?;
    let node = reauth_node(docker, mesh_id, &joiner(node_id)).await?;
    let joined = wait_for_epoch(&node, epoch, Duration::from_secs(120)).await?;
    let after = registered(&mesh[0]).await?;
    print_and_add_check(
        result,
        Check {
            name: "Added again, it joins as the node it already was".to_string(),
            passed: answer == StatusCode::OK && joined && before == after,
            detail: Some(format!(
                "answer: {answer}, joined: {joined}, nodes before/after: {}/{}, unchanged: {}",
                before.len(),
                after.len(),
                before == after
            )),
        },
    );
    Ok(node)
}

async fn check_identical(result: &mut TestResult, mesh: &[NodeInfo]) -> Result<()> {
    let tip = decided_height(&mesh[0]).await?;
    let (converged, heights) = wait_for_convergence(mesh, tip, 120).await;
    let (coherent, detail) = coherence(&level_snapshots(mesh).await?);
    print_and_add_check(
        result,
        Check {
            name: "Every node holds identical state".to_string(),
            passed: converged && coherent,
            detail: Some(format!("heights: {heights:?}, {detail}")),
        },
    );
    Ok(())
}

impl TestScenario for JoinResume {
    fn name(&self) -> &'static str {
        "join-resume"
    }

    fn description(&self) -> &'static str {
        "A first join that fails keeps trying, survives a restart, and can be started over as the same node (RFC-019 S7)"
    }

    async fn run(&self, mesh_id: u32, nodes: &[NodeInfo], _flags: &[String]) -> Result<TestResult> {
        let mut result = TestResult::new();
        let docker = crate::sys::connect()?;
        let runtime = crate::sys::detect_runtime(&docker).await?;

        println!("\nRunning join-resume checks:");
        upload_file(&nodes[0], "/", "before.txt", b"before".to_vec()).await?;
        let Some((h, mut mesh)) = cross_boundary(&mut result, &docker, mesh_id, nodes, "2").await?
        else {
            return Ok(result);
        };
        decide_past(&mesh[0], h).await?;
        serve_snapshot(&docker, mesh_id, &mesh, false).await?;

        // 1. A join that can't finish keeps trying, across a restart.
        let first = nodes.len() as u32;
        crate::add_nodes_to_mesh(&docker, mesh_id, 1, runtime).await?;
        let retrying = wait_for_log(&docker, mesh_id, first, "attempt failed").await?;
        let shown = shows_retrying(&docker, mesh_id, first).await?;
        let (_, key) = setup_state(&docker, mesh_id, first).await?;
        stop_node(&docker, mesh_id, first).await?;
        start_node(&docker, mesh_id, first).await?;
        let resumed = wait_for_log(&docker, mesh_id, first, "has not finished joining").await?;
        let shown_again = shows_retrying(&docker, mesh_id, first).await?;
        let (status, key_after) = setup_state(&docker, mesh_id, first).await?;
        print_and_add_check(
            &mut result,
            Check {
                name: "A join cut short retries, and a restart carries on with the same key"
                    .to_string(),
                passed: retrying && resumed && status == StatusCode::OK && key == key_after,
                detail: Some(format!(
                    "retrying: {retrying}, resumed: {resumed}, setup: {status}, same key: {}",
                    key == key_after
                )),
            },
        );

        print_and_add_check(
            &mut result,
            Check {
                name: "Its page says it is still trying, before and after the restart".to_string(),
                passed: shown && shown_again,
                detail: Some(format!("before: {shown}, after: {shown_again}")),
            },
        );

        serve_snapshot(&docker, mesh_id, &mesh, true).await?;
        let node = reauth_node(&docker, mesh_id, &joiner(first)).await?;
        let joined = wait_for_epoch(&node, "2", Duration::from_secs(120)).await?;
        print_and_add_check(
            &mut result,
            Check {
                name: "It joins by itself once the snapshot is served".to_string(),
                passed: joined,
                detail: None,
            },
        );
        // Logged in by `reauth_node` above, so the join has let people in.
        let left = joining(&docker, mesh_id, first).await?;
        print_and_add_check(
            &mut result,
            Check {
                name: "Its page is back to an ordinary login".to_string(),
                passed: left.is_null(),
                detail: Some(left.to_string()),
            },
        );
        mesh.push(node);

        // 2. A node whose JoinInfo is gone is added again as itself.
        serve_snapshot(&docker, mesh_id, &mesh[..nodes.len()], false).await?;
        let second = first + 1;
        crate::add_nodes_to_mesh(&docker, mesh_id, 1, runtime).await?;
        let failed = wait_for_log(&docker, mesh_id, second, "attempt failed").await?;
        anyhow::ensure!(failed, "node {second} joined with nothing to join from");
        let (_, key) = setup_state(&docker, mesh_id, second).await?;
        let id = find_container_id(&docker, mesh_id, second).await?;
        let (code, out) = exec_sh(
            &docker,
            &id,
            &format!("f=$(find {DATA} -name join-pending.bin) && rm \"$f\""),
        )
        .await?;
        anyhow::ensure!(code == 0, "removing the pending join: {out}");
        stop_node(&docker, mesh_id, second).await?;
        start_node(&docker, mesh_id, second).await?;
        serve_snapshot(&docker, mesh_id, &mesh[..nodes.len()], true).await?;
        let node = add_again(&mut result, &docker, mesh_id, &mesh, second, &key, "2").await?;
        mesh.push(node);

        // 3. A working member is not talked into joining again.
        let refused = crate::insecure_client()
            .post(crate::node_url(&mesh[0], "/api/nodes"))
            .bearer_auth(&mesh[0].jwt_token)
            .json(&serde_json::json!({
                "name": "again",
                "owner": 0,
                "pubkey": key.trim_matches('"'),
            }))
            .timeout(Duration::from_secs(60))
            .send()
            .await?
            .status();
        print_and_add_check(
            &mut result,
            Check {
                name: "Adding a working member again is refused".to_string(),
                passed: refused == StatusCode::CONFLICT,
                detail: Some(refused.to_string()),
            },
        );

        check_identical(&mut result, &mesh).await?;
        Ok(result)
    }
}

/// The last release on which a failed first join was final.
pub(crate) const JOIN_FAILS_FOR_GOOD_ON: &str = "2026.12.1";

/// The production case (consensus-bugs.md 24): the join fails on
/// [`JOIN_FAILS_FOR_GOOD_ON`], which saves no JoinInfo; the mesh upgrades to this
/// build without that node; then the node is started on this build over the
/// volume the failed join left, and added again.
pub struct JoinRescue;

impl TestScenario for JoinRescue {
    fn name(&self) -> &'static str {
        "join-rescue"
    }

    fn description(&self) -> &'static str {
        "A join that failed for good on 2026.12.1 finishes on this one, as the same node"
    }

    async fn run(&self, mesh_id: u32, nodes: &[NodeInfo], _flags: &[String]) -> Result<TestResult> {
        let mut result = TestResult::new();
        let target = release_crossing_target();
        anyhow::ensure!(
            target == env!("CARGO_PKG_VERSION"),
            "join-rescue needs this build's version bumped past {PREVIOUS_RELEASE}: \
             the launcher only moves a volume to a newer release"
        );
        let docker = crate::sys::connect()?;
        let runtime = crate::sys::detect_runtime(&docker).await?;
        let new_image = format!("hopnet:{}", crate::naming::checkout_hash());

        println!("\nRunning join-rescue checks:");
        let born_on = regenesis_status(&nodes[0]).await?["running_version"].clone();
        anyhow::ensure!(born_on == JOIN_FAILS_FOR_GOOD_ON, "mesh born on {born_on}");
        let Some((h, mesh)) = cross_boundary(&mut result, &docker, mesh_id, nodes, "2").await?
        else {
            return Ok(result);
        };
        decide_past(&mesh[0], h).await?;
        serve_snapshot(&docker, mesh_id, &mesh, false).await?;
        let failed_id = nodes.len() as u32;
        crate::add_nodes_to_mesh(&docker, mesh_id, 1, runtime).await?;
        let failed = wait_for_log(
            &docker,
            mesh_id,
            failed_id,
            "Join bootstrap failed for node",
        )
        .await?;
        let (_, key) = setup_state(&docker, mesh_id, failed_id).await?;
        print_and_add_check(
            &mut result,
            Check {
                name: format!("The join fails on {JOIN_FAILS_FOR_GOOD_ON}"),
                passed: failed,
                detail: None,
            },
        );
        serve_snapshot(&docker, mesh_id, &mesh, true).await?;

        // The mesh crosses to this build; the failed node has no say.
        let (status, body) = post_json(
            &mesh[0],
            "/api/consensus/regenesis/start",
            Some(serde_json::json!({ "target_version": target })),
        )
        .await?;
        anyhow::ensure!(status == 200, "regenesis start: {status}: {body}");
        let sealed = wait_sealed_everywhere(&mesh).await?;
        let mut crossed = Vec::new();
        for node in &mesh {
            recreate_node_with_env(&docker, mesh_id, node.node_id, Some(&new_image), &[]).await?;
            crossed.push(reauth_node(&docker, mesh_id, node).await?);
        }
        let mut on_target = sealed.is_some();
        for node in &crossed {
            on_target &= wait_for_epoch(node, "3", Duration::from_secs(120)).await?
                && regenesis_status(node).await?["running_version"] == target;
        }
        print_and_add_check(
            &mut result,
            Check {
                name: format!("The mesh upgrades to {target} without it"),
                passed: on_target,
                detail: Some(format!("sealed at {sealed:?}")),
            },
        );

        recreate_node_with_env(&docker, mesh_id, failed_id, Some(&new_image), &[]).await?;
        let node = add_again(
            &mut result,
            &docker,
            mesh_id,
            &crossed,
            failed_id,
            &key,
            "3",
        )
        .await?;
        crossed.push(node);
        check_identical(&mut result, &crossed).await?;
        Ok(result)
    }
}

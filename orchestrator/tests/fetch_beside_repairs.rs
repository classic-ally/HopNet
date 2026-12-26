use anyhow::{Context, Result};
use std::collections::HashSet;
use std::time::{Duration, Instant};

use crate::NodeInfo;
use crate::tests::files::{
    download_file_with_timeout, get_fragment_distribution, trigger_fragment_inventory_sync,
    trigger_fragment_inventory_sync_all, upload_files_multi, wait_for_fragment_distribution,
};
use crate::tests::persistence::stop_node;
use crate::tests::reencode::trigger_metrics;
use crate::tests::regenesis::{exec_sh, find_container_id, reauth_node};
use crate::tests::{Check, TestResult, TestScenario, print_and_add_check};

const BATCHES: usize = 15;
const PER_BATCH: usize = 20;

/// FETCH-PROGRESS and REPAIR-PROGRESS on a real mesh
/// (`hopnet-storage/spec/engine_lanes.qnt`). On 2026-12-25 a new, nearly
/// empty node found thousands of chunks to repair, because other nodes were
/// offline, and stopped fetching: one loop did both, repairs first.
///
/// Two of five nodes stop while the storage view still counts them, which
/// leaves a few hundred files below the watermark, then an empty node
/// joins. Its share is part pieces the others still hold (to fetch) and
/// part pieces only the stopped nodes held (to rebuild). Told apart by hash
/// in its fragment store, both must arrive, fetching must go on after the
/// repairs came due, and the repairs must finish.
///
/// Repairs are quick here (nothing is slow on one machine), so this cannot
/// show one lane outlasting the other's endless queue: the engine tests
/// `fetches_progress_while_the_repair_queue_never_empties` and its converse
/// do.
pub struct FetchBesideRepairs;

/// One node's policy tick, which returns its report.
async fn tick(client: &reqwest::Client, node: &NodeInfo) -> Option<serde_json::Value> {
    client
        .post(format!(
            "https://{}:{}/api/maintenance/policy-tick",
            node.ip_address, node.port
        ))
        .header("Authorization", format!("Bearer {}", node.jwt_token))
        .timeout(Duration::from_secs(60))
        .send()
        .await
        .ok()?
        .json()
        .await
        .ok()
}

/// The fragments on a node's disk.
async fn on_disk(docker: &bollard::Docker, container: &str) -> Result<HashSet<String>> {
    let (_, out) = exec_sh(
        docker,
        container,
        "find /root/.local/share/hopnet/fragments -type f",
    )
    .await?;
    Ok(out
        .lines()
        .filter_map(|l| l.trim().rsplit('/').next())
        .map(str::to_lowercase)
        .collect())
}

impl TestScenario for FetchBesideRepairs {
    fn name(&self) -> &'static str {
        "fetch-beside-repairs"
    }

    fn description(&self) -> &'static str {
        "A new node with repairs due still fills up, and finishes both"
    }

    async fn run(&self, mesh_id: u32, nodes: &[NodeInfo], _flags: &[String]) -> Result<TestResult> {
        let start = Instant::now();
        let mut result = TestResult::new();
        anyhow::ensure!(nodes.len() == 5, "fetch-beside-repairs expects 5 nodes");
        let client = crate::insecure_client();
        let docker = crate::sys::connect().context("docker connect")?;
        println!("\nRunning fetch-beside-repairs checks:");

        // 1. A few hundred one-chunk files, spread over the five nodes.
        // Uploaded on one that stops: an uploader keeps a full copy for a
        // while, so on any other node nothing would be lost.
        let mut paths = Vec::new();
        for batch in 0..BATCHES {
            let files: Vec<(String, Vec<u8>)> = (0..PER_BATCH)
                .map(|n| {
                    let name = format!("fbr-{batch}-{n}.txt");
                    // Lengths differ within a batch: they name the parts.
                    let body = format!("file {batch}/{n} ").repeat(400 + n).into_bytes();
                    (name, body)
                })
                .collect();
            paths.extend(files.iter().map(|(name, _)| format!("/{name}")));
            upload_files_multi(&nodes[4], "/", files).await?;
        }
        let mut placed = 0;
        for path in &paths {
            if wait_for_fragment_distribution(&nodes[0], path, Duration::from_secs(120))
                .await
                .is_ok()
            {
                placed += 1;
            }
        }
        trigger_metrics(&client, &nodes[0]).await;
        let _ = trigger_fragment_inventory_sync_all(nodes).await;
        print_and_add_check(
            &mut result,
            Check {
                name: format!("{} files spread over five nodes", paths.len()),
                passed: placed == paths.len(),
                detail: Some(format!("{placed} placed")),
            },
        );

        // 2. Nodes 3 and 4 stop. What only they hold has to be rebuilt.
        let survivors = &nodes[..3];
        for stopped in &nodes[3..] {
            stop_node(&docker, mesh_id, stopped.node_id).await?;
        }
        let mut held = HashSet::new();
        for node in survivors {
            let id = find_container_id(&docker, mesh_id, node.node_id).await?;
            held.extend(on_disk(&docker, &id).await?);
        }

        // 3. An empty node joins.
        crate::add_nodes_to_mesh(
            &docker,
            mesh_id,
            1,
            crate::sys::detect_runtime(&docker).await?,
        )
        .await?;
        // Its address and login are looked up from its id.
        let newcomer = NodeInfo {
            node_id: 5,
            ip_address: String::new(),
            port: 0,
            jwt_token: String::new(),
        };
        // It sheds requests while catching up keeps its database busy.
        let deadline = Instant::now() + Duration::from_secs(180);
        let newcomer = loop {
            match reauth_node(&docker, mesh_id, &newcomer).await {
                Ok(node) => break node,
                Err(e) if Instant::now() > deadline => {
                    return Err(e.context("log in to the new node"));
                }
                Err(_) => tokio::time::sleep(Duration::from_secs(2)).await,
            }
        };
        let new_id = find_container_id(&docker, mesh_id, 5).await?;

        // 4. Watch it: fetched (the survivors hold it) and rebuilt (only the
        // stopped nodes did), against its own count of queued repairs. A
        // round of metrics waits out the stopped nodes' timeouts, so those
        // run beside the watching.
        let metrics = {
            let (client, node) = (client.clone(), nodes[0].clone());
            tokio::spawn(async move {
                loop {
                    trigger_metrics(&client, &node).await;
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            })
        };
        let mut watermark = 0;
        let (mut fetched, mut rebuilt) = (0usize, 0usize);
        let (mut fetched_after, mut most_pending) = (0usize, 0u64);
        let (mut pending, mut last_change) = (0u64, Instant::now());
        let mut next_tick = Instant::now();
        let watch = Instant::now();
        while watch.elapsed() < Duration::from_secs(480) {
            // Only a self-check tells the network what was rebuilt; a tick
            // before it would queue the same chunks again, for nothing.
            if Instant::now() >= next_tick {
                let _ = trigger_fragment_inventory_sync(&newcomer).await;
                tokio::time::sleep(Duration::from_secs(3)).await;
                if let Some(report) = tick(&client, &newcomer).await {
                    pending = report["urgent_reencodes_pending"].as_u64().unwrap_or(0);
                    watermark = report["watermark"].as_u64().unwrap_or(watermark);
                }
                next_tick = Instant::now() + Duration::from_secs(10);
            }
            let disk = on_disk(&docker, &new_id).await?;
            let now_fetched = disk.intersection(&held).count();
            let now_rebuilt = disk.len() - now_fetched;
            if most_pending > 0 {
                fetched_after += now_fetched.saturating_sub(fetched);
            }
            if (now_fetched, now_rebuilt) != (fetched, rebuilt) {
                last_change = Instant::now();
            }
            (fetched, rebuilt) = (now_fetched, now_rebuilt);
            most_pending = most_pending.max(pending);
            println!(
                "    {:>3}s: fetched {fetched}, rebuilt {rebuilt}, repairs queued {pending}",
                watch.elapsed().as_secs()
            );
            let settled = fetched_after > 0 && rebuilt > 0 && pending == 0;
            if settled && last_change.elapsed() > Duration::from_secs(20) {
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        print_and_add_check(
            &mut result,
            Check {
                name: "The new node had a queue of repairs".to_string(),
                passed: most_pending > 0,
                detail: Some(format!("at most {most_pending} at once")),
            },
        );
        print_and_add_check(
            &mut result,
            Check {
                name: "It went on fetching after repairs came due".to_string(),
                passed: fetched_after > 0,
                detail: Some(format!("{fetched_after} of {fetched} pieces")),
            },
        );
        print_and_add_check(
            &mut result,
            Check {
                name: "Its repairs finished too".to_string(),
                passed: rebuilt > 0 && pending == 0,
                detail: Some(format!(
                    "{rebuilt} pieces in {:.0}s",
                    watch.elapsed().as_secs_f64()
                )),
            },
        );

        // 5. Every file is back at the watermark on live nodes. The pieces
        // above it wait for the stopped nodes, which are still members.
        let live = [&nodes[0], &nodes[1], &nodes[2], &newcomer];
        let mut fewest = 0;
        let deadline = Instant::now() + Duration::from_secs(180);
        while Instant::now() < deadline && (watermark == 0 || fewest < watermark) {
            let mut on_live = HashSet::new();
            for node in live {
                tick(&client, node).await;
                let id = find_container_id(&docker, mesh_id, node.node_id).await?;
                on_live.extend(on_disk(&docker, &id).await?);
            }
            fewest = u64::MAX;
            for path in &paths {
                let dist = get_fragment_distribution(&nodes[0], path).await?;
                let pieces = dist
                    .fragments
                    .iter()
                    .filter(|f| on_live.contains(&f.fragment_hash.to_lowercase()))
                    .count();
                fewest = fewest.min(pieces as u64);
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        metrics.abort();
        print_and_add_check(
            &mut result,
            Check {
                name: "Every file is back at the watermark on live nodes".to_string(),
                passed: watermark > 0 && fewest >= watermark,
                detail: Some(format!("at least {fewest} pieces, watermark {watermark}")),
            },
        );
        let read = download_file_with_timeout(&newcomer, &paths[0], Duration::from_secs(30)).await;
        print_and_add_check(
            &mut result,
            Check {
                name: "A file reads through the new node".to_string(),
                passed: read.is_ok_and(|d| d.starts_with(b"file 0/0 ")),
                detail: None,
            },
        );

        result.duration = start.elapsed();
        Ok(result)
    }
}

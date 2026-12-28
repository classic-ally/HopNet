use anyhow::{Context, Result};
use bollard::Docker;
use reqwest::Client;
use std::time::{Duration, Instant};

use crate::tests::crossing_data::expect_file;
use crate::tests::files::upload_file;
use crate::tests::{Check, NodeInfo, TestResult, TestScenario, get_max_view, print_and_add_check};

/// Mesh growth by mesh-initiated seating (RFC-CONSENSUS-002 S5) — the
/// parity math as visible behavior.
///
/// Adding ONE node to a majority 3-mesh is a lateral seating (3→4:
/// quorum(3)=2, quorum(4)=3, ΔH=0) — REFUSED by the posture rule, so the
/// new node stays a bright, synced POOL candidate. Adding a SECOND makes a
/// gaining batch (3→5: ΔH=2) — both seat together in ONE transition. The
/// single-lateral refusal and the atomic batch seat are the whole point of
/// the seating policy.
pub struct MeshGrowth;

pub(crate) async fn rebuild_nodes(docker: &Docker, mesh_id: u32) -> Result<Vec<NodeInfo>> {
    let addresses =
        crate::get_external_addresses(docker, mesh_id, crate::sys::detect_runtime(docker).await?)
            .await?;
    let mut nodes = Vec::new();
    for (node_id, ip_address, port) in addresses {
        let jwt_token = crate::get_jwt_token(
            docker,
            mesh_id,
            node_id,
            crate::sys::detect_runtime(docker).await?,
        )
        .await?;
        nodes.push(NodeInfo {
            node_id,
            ip_address,
            port: port as u32,
            jwt_token,
        });
    }
    nodes.sort_by_key(|n| n.node_id);
    Ok(nodes)
}

async fn seated_count(client: &Client, node: &NodeInfo, height: i64) -> usize {
    let url = format!(
        "https://{}:{}/api/consensus/view",
        node.ip_address, node.port
    );
    let Ok(resp) = client
        .post(&url)
        .header("Authorization", format!("Bearer {}", node.jwt_token))
        .json(&height)
        .timeout(Duration::from_secs(10))
        .send()
        .await
    else {
        return 0;
    };
    resp.json::<serde_json::Value>()
        .await
        .ok()
        .and_then(|doc| doc["validators_at_height"].as_array().map(|a| a.len()))
        .unwrap_or(0)
}

impl TestScenario for MeshGrowth {
    fn name(&self) -> &'static str {
        "mesh-growth"
    }

    fn description(&self) -> &'static str {
        "Single lateral join stays pooled; a second join batch-seats both (majority parity)"
    }

    async fn run(&self, mesh_id: u32, nodes: &[NodeInfo], _flags: &[String]) -> Result<TestResult> {
        let mut result = TestResult::new();
        let client = crate::insecure_client();
        anyhow::ensure!(nodes.len() == 3, "mesh-growth expects a 3-node mesh");
        let docker = crate::sys::connect()?;

        println!("\nRunning mesh-growth checks:");

        // 1. Baseline: 3 seated (majority default).
        let tip = get_max_view(nodes).await.unwrap_or(0);
        let base = seated_count(&client, &nodes[0], tip as i64 + 1).await;
        print_and_add_check(
            &mut result,
            Check {
                name: "Baseline: 3 validators".to_string(),
                passed: base == 3,
                detail: Some(format!("seated={base}")),
            },
        );

        // 2. The join ceremony, wrong code first (RFC-025 S5): create
        // the container by hand, feed it a nibble-flipped mesh code, and
        // assert the registration fails VISIBLY (the coordinator's ping
        // probe cannot complete TLS against the wrong magic — the 504
        // window runs out). Recovery is the documented one: restart the
        // container (the adopted code is transient in-memory state),
        // enter the right code, register.
        let runtime = crate::sys::detect_runtime(&docker).await?;
        let new_id: u32 = 3;
        let container_name = crate::naming::container_name(mesh_id, new_id);
        let network_name = crate::naming::network_name(mesh_id);
        crate::create_hopnet_container(
            &docker,
            mesh_id,
            new_id,
            &container_name,
            &network_name,
            runtime,
        )
        .await?;
        tokio::time::sleep(Duration::from_secs(3)).await;

        let mesh_code = crate::get_mesh_code(&docker, mesh_id, runtime)
            .await?
            .ok_or_else(|| anyhow::anyhow!("mesh has no join-code channel (pre-RFC-025 image?)"))?;
        let wrong_code: String = {
            // Flip the first nibble, keeping the shape valid.
            let mut chars: Vec<char> = mesh_code.chars().collect();
            chars[0] = if chars[0] == 'F' { '0' } else { 'F' };
            chars.into_iter().collect()
        };
        crate::submit_join_code(&docker, mesh_id, new_id, runtime, &wrong_code).await?;
        let wrong_refused =
            crate::register_node_with_node_0(&docker, mesh_id, new_id, &container_name, runtime)
                .await
                .is_err();
        print_and_add_check(
            &mut result,
            Check {
                name: "Wrong mesh code: registration times out visibly".to_string(),
                passed: wrong_refused,
                detail: Some(format!("wrong code {wrong_code} vs {mesh_code}")),
            },
        );

        // Restart clears the adopted code; enter the right one.
        crate::tests::persistence::stop_node(&docker, mesh_id, new_id).await?;
        crate::tests::persistence::start_node(&docker, mesh_id, new_id).await?;
        tokio::time::sleep(Duration::from_secs(3)).await;
        crate::submit_join_code(&docker, mesh_id, new_id, runtime, &mesh_code).await?;
        let joined =
            crate::register_node_with_node_0(&docker, mesh_id, new_id, &container_name, runtime)
                .await;
        print_and_add_check(
            &mut result,
            Check {
                name: "Correct code after restart: node joins".to_string(),
                passed: joined.is_ok(),
                detail: joined.err().map(|e| e.to_string()),
            },
        );

        let after1 = rebuild_nodes(&docker, mesh_id).await?;
        let newcomer = after1.last().cloned().unwrap();

        // RFC-025 agreed-version: joining a mesh sets the agreement (the
        // fresh-join pathway of the seeding clamp). Poll briefly — the
        // stamp lands when the join bootstrap completes in background.
        let mut join_stamped = false;
        let stamp_deadline = Instant::now() + Duration::from_secs(30);
        while Instant::now() < stamp_deadline {
            let view = crate::call_node_api(&newcomer, "/api/views/regenesis-status", true)
                .await?
                .json::<serde_json::Value>()
                .await
                .unwrap_or_default();
            if view["agreed_version"].as_str() == Some(env!("CARGO_PKG_VERSION")) {
                join_stamped = true;
                break;
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        print_and_add_check(
            &mut result,
            Check {
                name: "Joining sets the agreed version".to_string(),
                passed: join_stamped,
                detail: None,
            },
        );

        // 3. It syncs and stays UNSEATED well past s_full (the lateral is
        // refused on posture, not span). Watch a window comfortably past
        // s_full=6 + the scan cadence: 25s, asserting it never seats.
        let mut stayed_pooled = true;
        let mut ever_synced = false;
        let deadline = Instant::now() + Duration::from_secs(25);
        while Instant::now() < deadline {
            let t = get_max_view(&after1).await.unwrap_or(0);
            let seated = seated_count(&client, &nodes[0], t as i64 + 1).await;
            if seated != 3 {
                stayed_pooled = false;
                break;
            }
            // Newcomer following the chain (its own reported height advances).
            if get_max_view(std::slice::from_ref(&newcomer))
                .await
                .unwrap_or(0)
                > 0
            {
                ever_synced = true;
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
        print_and_add_check(
            &mut result,
            Check {
                name: "Single lateral join stays pooled (v stays 3, node synced)".to_string(),
                passed: stayed_pooled && ever_synced,
                detail: None,
            },
        );

        // 4. Add a second node — now a gaining batch of 2 (3->5).
        crate::add_nodes_to_mesh(
            &docker,
            mesh_id,
            1,
            crate::sys::detect_runtime(&docker).await?,
        )
        .await?;
        let after2 = rebuild_nodes(&docker, mesh_id).await?;

        // 5. MONEY: v reaches 5, and no height ever reports exactly 4 —
        // both new nodes seat in ONE transition (batch atomicity).
        let mut reached5 = false;
        let mut ever_saw_4 = false;
        let deadline = Instant::now() + Duration::from_secs(60);
        while Instant::now() < deadline {
            let t = get_max_view(&after2).await.unwrap_or(0);
            let seated = seated_count(&client, &nodes[0], t as i64 + 1).await;
            if seated == 4 {
                ever_saw_4 = true;
            }
            if seated == 5 {
                reached5 = true;
                break;
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        print_and_add_check(
            &mut result,
            Check {
                name: "Batch seats both new nodes: v -> 5 in one transition (never 4)".to_string(),
                passed: reached5 && !ever_saw_4,
                detail: None,
            },
        );

        // 6. Full-mesh participation at v=5. The new nodes may still be
        // catching up, so each gets time to apply the upload.
        let content = b"mesh-growth: five and serving".to_vec();
        let served = async {
            upload_file(&after2[0], "/", "growth_test.txt", content.clone()).await?;
            for node in &after2 {
                expect_file(node, "/growth_test.txt", &content)
                    .await
                    .with_context(|| format!("node {}", node.node_id))?;
            }
            anyhow::Ok(())
        }
        .await;
        print_and_add_check(
            &mut result,
            Check {
                name: "All 5 nodes serve the upload".to_string(),
                passed: served.is_ok(),
                detail: served.err().map(|e| format!("{e:#}")),
            },
        );

        Ok(result)
    }
}

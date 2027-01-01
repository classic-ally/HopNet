//! Key rotation across a mesh (RFC-028 §Re-Key): a user's passphrase change
//! (`key-rotation`), and the group key of a shared library, replaced whenever
//! someone who knew it leaves (`library-rotation`).
//!
//! What the server refuses is checked here; that an old key opens nothing new
//! is checked where the keys are at hand, in `src/rekey/`.

use anyhow::{Context, Result};
use reqwest::{Client, StatusCode};
use std::time::{Duration, Instant};

use crate::NodeInfo;
use crate::tests::crossing_data::{
    accept_pending, expect_file, expect_photo, share_with, wait_committed, wait_pending_share,
};
use crate::tests::device_tokens::{
    poll_until_token_accepted, poll_until_token_rejected, register_device,
};
use crate::tests::files::{list_files, modify_file, upload_file};
use crate::tests::multi_user::{create_user, fetch_state_snapshots, login_user, node_with_token};
use crate::tests::photos_shared_library::{
    create_library, get_user_id, ingest_into_library, login_with_retry, post_member_action, record,
    wait_for_library_absent, wait_for_library_entry, wait_for_resource_status,
};
use crate::tests::sharing::extract_inode_id;
use crate::tests::{TestResult, TestScenario};
use hopnet::dev_seed;

const WAIT: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_secs(2);
/// A generation retires a minute after it is empty, seen on a 30 s tick.
const RETIRES_WITHIN: Duration = Duration::from_secs(240);

// ============================================================================
// Passphrase change
// ============================================================================

async fn post_passphrase(
    client: &Client,
    user: &NodeInfo,
    path: &str,
    passphrase: &str,
) -> Result<(StatusCode, serde_json::Value)> {
    let response = client
        .post(crate::node_url(user, path))
        .bearer_auth(&user.jwt_token)
        .json(&serde_json::json!({ "passphrase": passphrase }))
        .timeout(WAIT)
        .send()
        .await?;
    let status = response.status();
    let text = response.text().await?;
    let body = serde_json::from_str(&text).unwrap_or(serde_json::Value::String(text));
    Ok((status, body))
}

/// Change `user`'s passphrase on their node, as the settings page does.
/// Returns the new one, and `user` with the token that replaces theirs.
pub(crate) async fn change_passphrase(
    client: &Client,
    user: &NodeInfo,
    current: &str,
) -> Result<(String, NodeInfo)> {
    let (status, body) = post_passphrase(client, user, "/api/rekey/passphrase", current).await?;
    anyhow::ensure!(status.is_success(), "change passphrase: {status} {body}");
    let new = body["passphrase"]
        .as_str()
        .context("no new passphrase")?
        .to_string();
    let (status, body) =
        post_passphrase(client, user, "/api/rekey/passphrase/confirm", &new).await?;
    anyhow::ensure!(status.is_success(), "confirm passphrase: {status} {body}");
    let token = body["token"].as_str().context("no new token")?;
    Ok((new, node_with_token(user, token)))
}

async fn rekey_status(client: &Client, user: &NodeInfo) -> Result<serde_json::Value> {
    let response = client
        .get(crate::node_url(user, "/api/rekey/status"))
        .bearer_auth(&user.jwt_token)
        .send()
        .await?
        .error_for_status()?;
    Ok(response.json().await?)
}

/// Poll until nothing is sealed to an older generation and all are retired.
pub(crate) async fn wait_retired(client: &Client, user: &NodeInfo, generation: u64) -> Result<()> {
    let deadline = Instant::now() + RETIRES_WITHIN;
    loop {
        let status = rekey_status(client, user).await?;
        if status["generation"] == generation && status["older"] == serde_json::json!([]) {
            return Ok(());
        }
        anyhow::ensure!(Instant::now() < deadline, "still {status}");
        tokio::time::sleep(POLL).await;
    }
}

/// Poll until `user`'s token is refused: their node applied the change.
async fn wait_signed_out(client: &Client, user: &NodeInfo) -> Result<()> {
    let deadline = Instant::now() + WAIT;
    loop {
        let status = client
            .get(crate::node_url(user, "/api/users/me"))
            .bearer_auth(&user.jwt_token)
            .send()
            .await?
            .status();
        if status == StatusCode::UNAUTHORIZED {
            return Ok(());
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "node {} still answers an old token with {status}",
            user.node_id
        );
        tokio::time::sleep(POLL).await;
    }
}

async fn needs_repairing(client: &Client, user: &NodeInfo, device_id: &str) -> Result<bool> {
    let devices: Vec<serde_json::Value> = client
        .get(crate::node_url(user, "/api/devices"))
        .bearer_auth(&user.jwt_token)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    devices
        .iter()
        .find(|d| d["id"] == device_id)
        .and_then(|d| d["needs_repairing"].as_bool())
        .with_context(|| format!("device {device_id} not in {devices:?}"))
}

// ============================================================================
// Library keys
// ============================================================================

/// The keys a photo client is told to seal to for `library_id`.
async fn library_recipients(
    client: &Client,
    node: &NodeInfo,
    api_key: &str,
    library_id: &str,
) -> Result<Vec<serde_json::Value>> {
    let body: serde_json::Value = client
        .get(crate::node_url(node, "/api/photos/client/membership"))
        .query(&[("library_id", library_id)])
        .bearer_auth(api_key)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    body["recipients"]
        .as_array()
        .cloned()
        .with_context(|| format!("no recipients in {body}"))
}

/// Poll until every node names one library key, the same one, and not `old`.
/// A library without a current key names its members instead: several keys here.
async fn wait_library_key(
    client: &Client,
    nodes: &[NodeInfo],
    api_key: &str,
    library_id: &str,
    old: &[serde_json::Value],
) -> Result<serde_json::Value> {
    let deadline = Instant::now() + WAIT * 2;
    loop {
        let mut seen = Vec::new();
        for node in nodes {
            seen.push(library_recipients(client, node, api_key, library_id).await?);
        }
        if let [first, rest @ ..] = seen.as_slice()
            && let [key] = first.as_slice()
            && rest.iter().all(|keys| keys == first)
            && !old.contains(key)
        {
            return Ok(key.clone());
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "library key not replaced: {seen:?}, before {old:?}"
        );
        tokio::time::sleep(POLL).await;
    }
}

async fn expect_coherent(mesh_id: u32, nodes: &[NodeInfo]) -> Result<()> {
    let report =
        crate::divergence::build_divergence_report(mesh_id, fetch_state_snapshots(nodes).await?)?;
    let divergent: Vec<_> = report
        .divergent_tables()
        .iter()
        .map(|t| t.table_name.clone())
        .collect();
    anyhow::ensure!(divergent.is_empty(), "divergent tables: {divergent:?}");
    Ok(())
}

/// Record a step; one that fails ends the scenario.
macro_rules! step {
    ($result:ident, $start:ident, $name:expr, $work:expr) => {
        match record(&mut $result, $name, $work, |_| None) {
            Some(value) => value,
            None => {
                $result.duration = $start.elapsed();
                return Ok($result);
            }
        }
    };
}

/// A passphrase change on one node, felt on all of them.
pub struct KeyRotation;

impl TestScenario for KeyRotation {
    fn name(&self) -> &'static str {
        "key-rotation"
    }

    fn description(&self) -> &'static str {
        "Change a passphrase on one node: old passphrase, sessions and devices are refused everywhere, all data still opens, sharing goes on, and the old generation retires"
    }

    async fn run(&self, mesh_id: u32, nodes: &[NodeInfo], _flags: &[String]) -> Result<TestResult> {
        let start = Instant::now();
        let mut result = TestResult::new();
        anyhow::ensure!(nodes.len() >= 3, "key-rotation expects 3 nodes");
        let client = crate::insecure_client();
        let devices = super::device_client();

        println!("\nRunning key-rotation checks:");

        let setup = async {
            let old = create_user(&nodes[0], "alice").await?;
            let bob_passphrase = create_user(&nodes[0], "bob").await?;
            let alice = login_with_retry(&nodes[0], "alice", &old).await?;
            let elsewhere = login_with_retry(&nodes[1], "alice", &old).await?;
            let bob = login_with_retry(&nodes[1], "bob", &bob_passphrase).await?;
            anyhow::Ok((old, alice, elsewhere, bob))
        }
        .await;
        let (old, alice, elsewhere, bob) =
            step!(result, start, "Alice and Bob are signed in", setup);

        // One of everything that is sealed to alice.
        let photo = dev_seed::generate_photo(31, 0, 3);
        let library_photo = dev_seed::generate_photo(31, 1, 3);
        let seeded = async {
            upload_file(&alice, "/", "own.txt", b"alice's own".to_vec()).await?;
            share_with(&alice, "bob", "from-alice.txt", b"alice to bob").await?;
            accept_pending(&bob, "from-alice.txt").await?;
            share_with(&bob, "alice", "pending é.txt", b"bob to alice").await?;
            wait_pending_share(&alice).await?;

            let alice_id = get_user_id(&client, &alice).await?;
            for user in [&alice, &elsewhere, &bob] {
                dev_seed::enable_sidecar(&client, &crate::node_url(user, ""), &user.jwt_token)
                    .await?;
            }
            let photo_id = dev_seed::post_photo(
                &client,
                &crate::node_url(&alice, ""),
                &alice.jwt_token,
                &photo,
            )
            .await?
            .photo_id;
            let library_id = create_library(&client, &bob, "Before the change").await?;
            let library_photo_id =
                ingest_into_library(&client, &bob, &library_photo, &library_id).await?;
            post_member_action(&client, &bob, &library_id, "invite", Some(alice_id)).await?;
            wait_for_library_entry(&client, &alice, &library_id, WAIT).await?;
            post_member_action(&client, &alice, &library_id, "accept", None).await?;
            expect_photo(&client, &alice, &photo_id, &photo).await?;
            expect_photo(&client, &alice, &library_photo_id, &library_photo).await?;
            anyhow::Ok((photo_id, library_photo_id))
        }
        .await;
        let (photo_id, library_photo_id) = step!(
            result,
            start,
            "Alice has files, shares, photos and a library",
            seeded
        );

        let device = step!(
            result,
            start,
            "Alice pairs a device",
            async {
                let device = register_device(&devices, &alice, "old-phone").await?;
                let accepted =
                    poll_until_token_accepted(&devices, nodes, &device.api_key, WAIT, POLL).await;
                anyhow::ensure!(accepted, "not accepted on every node");
                Ok(device)
            }
            .await
        );

        step!(
            result,
            start,
            "The change is refused without the current passphrase, and leaves the session alone",
            async {
                let (status, body) =
                    post_passphrase(&client, &alice, "/api/rekey/passphrase", "not it").await?;
                anyhow::ensure!(status == StatusCode::FORBIDDEN, "{status} {body}");
                get_user_id(&client, &alice).await
            }
            .await
        );
        let (new, alice) = step!(
            result,
            start,
            "Alice changes her passphrase and stays signed in",
            async {
                let (new, alice) = change_passphrase(&client, &alice, &old).await?;
                get_user_id(&client, &alice).await?;
                Ok((new, alice))
            }
            .await
        );

        // Before anyone asks the other node: the gallery still running there
        // must not write off what it cannot open.
        let later_photo = dev_seed::generate_photo(31, 2, 3);
        let later_photo_id = step!(
            result,
            start,
            "She adds a photo",
            async {
                let url = crate::node_url(&alice, "");
                let added =
                    dev_seed::post_photo(&client, &url, &alice.jwt_token, &later_photo).await?;
                Ok(added.photo_id)
            }
            .await
        );
        step!(
            result,
            start,
            "Her session on another node ends",
            wait_signed_out(&client, &elsewhere).await
        );
        let sessions = step!(
            result,
            start,
            "Every node takes the new passphrase and refuses the old one",
            async {
                let mut sessions = Vec::new();
                for node in nodes {
                    // First the new one: it is there once the node has applied
                    // the change.
                    sessions.push(login_with_retry(node, "alice", &new).await?);
                    anyhow::ensure!(
                        login_user(node, "alice", &old).await.is_err(),
                        "node {} takes the old passphrase",
                        node.node_id
                    );
                }
                Ok(sessions)
            }
            .await
        );
        step!(
            result,
            start,
            "The old device is refused everywhere, and listed as needing to be paired again",
            async {
                let refused =
                    poll_until_token_rejected(&devices, nodes, &device.api_key, WAIT, POLL).await;
                anyhow::ensure!(refused, "still accepted somewhere");
                for session in &sessions {
                    anyhow::ensure!(
                        needs_repairing(&client, session, &device.device_id).await?,
                        "not marked on node {}",
                        session.node_id
                    );
                }
                Ok(())
            }
            .await
        );
        step!(
            result,
            start,
            "Paired again, a device is accepted everywhere",
            async {
                let device = register_device(&devices, &alice, "new-phone").await?;
                let accepted =
                    poll_until_token_accepted(&devices, nodes, &device.api_key, WAIT, POLL).await;
                anyhow::ensure!(accepted, "not accepted on every node");
                anyhow::ensure!(!needs_repairing(&client, &alice, &device.device_id).await?);
                Ok(())
            }
            .await
        );

        step!(
            result,
            start,
            "Everybody's post-quantum keys are committed to, on every node",
            wait_committed(&client, nodes, WAIT * 2).await
        );
        // Asked twice: while the worker is moving the grants, and once the old
        // generation is gone.
        let check_reads = async || {
            for session in &sessions {
                dev_seed::enable_sidecar(
                    &client,
                    &crate::node_url(session, ""),
                    &session.jwt_token,
                )
                .await?;
                expect_file(session, "/own.txt", b"alice's own").await?;
                expect_photo(&client, session, &photo_id, &photo).await?;
                expect_photo(&client, session, &later_photo_id, &later_photo).await?;
                expect_photo(&client, session, &library_photo_id, &library_photo).await?;
            }
            anyhow::Ok(())
        };
        step!(
            result,
            start,
            "What she had opens on every node",
            check_reads().await
        );
        step!(
            result,
            start,
            "She accepts a share sealed to her old key",
            accept_pending(&sessions[2], "pending é.txt").await
        );
        step!(
            result,
            start,
            "Sharing goes on in both directions",
            async {
                share_with(&bob, "alice", "after.txt", b"to the new key").await?;
                accept_pending(&sessions[1], "after.txt").await?;
                expect_file(&sessions[2], "/after.txt", b"to the new key").await?;

                let inode = extract_inode_id(&list_files(&alice, "/").await?, "from-alice.txt")
                    .context("from-alice.txt not listed")?;
                modify_file(&alice, &inode, b"edited since".to_vec()).await?;
                expect_file(&bob, "/from-alice.txt", b"edited since").await
            }
            .await
        );

        step!(
            result,
            start,
            "The old generation empties and retires",
            async {
                for session in &sessions {
                    wait_retired(&client, session, 2).await?;
                }
                Ok(())
            }
            .await
        );
        step!(
            result,
            start,
            "Everything still opens without it",
            async {
                check_reads().await?;
                for session in &sessions {
                    expect_file(session, "/pending é.txt", b"bob to alice").await?;
                }
                expect_file(&bob, "/from-alice.txt", b"edited since").await
            }
            .await
        );
        step!(
            result,
            start,
            "A second change works like the first",
            async {
                let (newer, alice) = change_passphrase(&client, &alice, &new).await?;
                let elsewhere = login_with_retry(&nodes[1], "alice", &newer).await?;
                expect_file(&alice, "/own.txt", b"alice's own").await?;
                expect_file(&elsewhere, "/pending é.txt", b"bob to alice").await
            }
            .await
        );
        step!(
            result,
            start,
            "Zero divergence",
            expect_coherent(mesh_id, nodes).await
        );

        result.duration = start.elapsed();
        result.details = format!("Passphrase changed twice across {} nodes", nodes.len());
        Ok(result)
    }
}

/// A library's key, replaced each time someone who knew it leaves.
pub struct LibraryRotation;

impl TestScenario for LibraryRotation {
    fn name(&self) -> &'static str {
        "library-rotation"
    }

    fn description(&self) -> &'static str {
        "A shared library's key is replaced when a member is removed or leaves and when an invite is withdrawn or declined; the others read on, old and new"
    }

    async fn run(&self, mesh_id: u32, nodes: &[NodeInfo], _flags: &[String]) -> Result<TestResult> {
        let start = Instant::now();
        let mut result = TestResult::new();
        anyhow::ensure!(nodes.len() >= 3, "library-rotation expects 3 nodes");
        let client = crate::insecure_client();
        let devices = super::device_client();

        println!("\nRunning library-rotation checks:");

        let setup = async {
            let mut users = Vec::new();
            for (name, node) in ["alice", "bob", "carol"].into_iter().zip(nodes) {
                let passphrase = create_user(&nodes[0], name).await?;
                let user = login_with_retry(node, name, &passphrase).await?;
                dev_seed::enable_sidecar(&client, &crate::node_url(&user, ""), &user.jwt_token)
                    .await?;
                users.push((get_user_id(&client, &user).await?, user));
            }
            let device = register_device(&devices, &users[0].1, "alices-mac").await?;
            let accepted =
                poll_until_token_accepted(&devices, nodes, &device.api_key, WAIT, POLL).await;
            anyhow::ensure!(accepted, "alice's device not accepted on every node");
            anyhow::Ok((users, device.api_key))
        }
        .await;
        let (users, api_key) = step!(result, start, "Three users are signed in", setup);
        let [(_, alice), (bob_id, bob), (carol_id, carol)] = users.as_slice() else {
            anyhow::bail!("three users expected");
        };

        let photos: Vec<_> = (0..3).map(|i| dev_seed::generate_photo(32, i, 3)).collect();
        let join = async |user: &NodeInfo, user_id: i32, library_id: &str| {
            post_member_action(&client, alice, library_id, "invite", Some(user_id)).await?;
            wait_for_library_entry(&client, user, library_id, WAIT).await?;
            post_member_action(&client, user, library_id, "accept", None).await
        };

        let created = async {
            let library_id = create_library(&client, alice, "Rotating").await?;
            let first = ingest_into_library(&client, alice, &photos[0], &library_id).await?;
            join(bob, *bob_id, &library_id).await?;
            join(carol, *carol_id, &library_id).await?;
            for user in [bob, carol] {
                expect_photo(&client, user, &first, &photos[0]).await?;
            }
            let key = wait_library_key(&devices, nodes, &api_key, &library_id, &[]).await?;
            anyhow::Ok((library_id, first, key))
        }
        .await;
        let (library_id, first, key) = step!(
            result,
            start,
            "Three members read a library that has one key",
            created
        );
        let mut keys = vec![key];

        // Someone else is removed: whoever does it brings the next key along.
        step!(
            result,
            start,
            "Carol removes Bob, and the key is replaced",
            async {
                post_member_action(&client, carol, &library_id, "leave", Some(*bob_id)).await?;
                keys.push(wait_library_key(&devices, nodes, &api_key, &library_id, &keys).await?);
                Ok(())
            }
            .await
        );
        let second = step!(
            result,
            start,
            "The others read what was there and what comes after; Bob neither",
            async {
                let second = ingest_into_library(&client, carol, &photos[1], &library_id).await?;
                for user in [alice, carol] {
                    expect_photo(&client, user, &first, &photos[0]).await?;
                    expect_photo(&client, user, &second, &photos[1]).await?;
                }
                for id in [&first, &second] {
                    wait_for_resource_status(&client, bob, id, "original", 403, WAIT).await?;
                }
                wait_for_library_absent(&client, bob, &library_id, WAIT).await?;
                Ok(second)
            }
            .await
        );

        // An invitee holds the key before answering.
        step!(
            result,
            start,
            "An invite is withdrawn, and the key is replaced",
            async {
                post_member_action(&client, alice, &library_id, "invite", Some(*bob_id)).await?;
                wait_for_library_entry(&client, bob, &library_id, WAIT).await?;
                post_member_action(&client, alice, &library_id, "decline", Some(*bob_id)).await?;
                wait_for_library_absent(&client, bob, &library_id, WAIT).await?;
                keys.push(wait_library_key(&devices, nodes, &api_key, &library_id, &keys).await?);
                Ok(())
            }
            .await
        );
        // Nobody can name the next key for those they leave behind: a remaining
        // member's worker does.
        step!(
            result,
            start,
            "Bob declines an invite, and a member's worker replaces the key",
            async {
                post_member_action(&client, alice, &library_id, "invite", Some(*bob_id)).await?;
                wait_for_library_entry(&client, bob, &library_id, WAIT).await?;
                post_member_action(&client, bob, &library_id, "decline", None).await?;
                keys.push(wait_library_key(&devices, nodes, &api_key, &library_id, &keys).await?);
                Ok(())
            }
            .await
        );
        step!(
            result,
            start,
            "Bob joins again and reads everything",
            async {
                join(bob, *bob_id, &library_id).await?;
                expect_photo(&client, bob, &first, &photos[0]).await?;
                expect_photo(&client, bob, &second, &photos[1]).await
            }
            .await
        );
        step!(
            result,
            start,
            "Carol leaves, and a remaining member's worker replaces the key",
            async {
                post_member_action(&client, carol, &library_id, "leave", None).await?;
                wait_for_library_absent(&client, carol, &library_id, WAIT).await?;
                keys.push(wait_library_key(&devices, nodes, &api_key, &library_id, &keys).await?);
                Ok(())
            }
            .await
        );
        step!(
            result,
            start,
            "Those who stay read old and new; Carol neither",
            async {
                let third = ingest_into_library(&client, bob, &photos[2], &library_id).await?;
                for user in [alice, bob] {
                    for (id, photo) in [&first, &second, &third].into_iter().zip(&photos) {
                        expect_photo(&client, user, id, photo).await?;
                    }
                }
                for id in [&second, &third] {
                    wait_for_resource_status(&client, carol, id, "original", 403, WAIT).await?;
                }
                Ok(())
            }
            .await
        );
        step!(
            result,
            start,
            "Zero divergence",
            expect_coherent(mesh_id, nodes).await
        );

        result.duration = start.elapsed();
        result.details = format!("The library had {} keys in turn", keys.len());
        Ok(result)
    }
}

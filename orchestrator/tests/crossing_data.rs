//! What a release crossing must carry: data sealed to several users on the
//! previous release, read back and acted on by this build.
//!
//! An empty mesh crosses even when a migration garbles every key wrap, so
//! `release-crossing` seeds one row of each kind that holds a wrap: an
//! accepted share, a pending one (whose file name is sealed too), a
//! shared photo library with members, a pending library invite, a photo of a
//! user's own, and a paired device. On this build it then changes a passphrase
//! and removes a library member. Everybody commits to their post-quantum keys as
//! they are, and again once all the others have changed their passphrase too (RFC-028
//! Phase 4b), and the next crossing carries the result.

use anyhow::{Context, Result};
use bollard::Docker;
use reqwest::Client;
use std::time::Duration;

use crate::NodeInfo;
use crate::tests::TestResult;
use crate::tests::device_tokens::{
    poll_until_token_accepted, poll_until_token_rejected, register_device,
};
use crate::tests::files::{download_file, list_files, modify_file, upload_file};
use crate::tests::key_rotation::{change_passphrase, wait_retired};
use crate::tests::multi_user::create_user;
use crate::tests::photos_shared_library::{
    base_url, create_library, fetch_matching_resource, get_user_id, ingest_into_library,
    login_with_retry, post_member_action, record, wait_for_gallery, wait_for_library_absent,
    wait_for_library_entry, wait_for_resource_status,
};
use crate::tests::sharing::{accept_share, extract_inode_id, get_incoming_shares, share_file};
use hopnet::dev_seed::{self, GeneratedPhoto};

const ACCEPTED: &str = "shared-before-upgrade.txt";
const ACCEPTED_BYTES: &[u8] = b"shared and accepted on the previous release";
const PENDING: &str = "pending across upgrade é.txt";
const PENDING_BYTES: &[u8] = b"shared on the previous release, accepted on this one";
/// What `check_continues` turns the accepted share's file into.
const EDITED_BYTES: &[u8] = b"edited on this build";
const LIBRARY: &str = "Library before upgrade";
const WAIT: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_secs(2);
/// A node commits once it is up, a user when their worker looks, every 30 s.
const COMMITS_WITHIN: Duration = Duration::from_secs(300);

/// How far the seeded data has come when it is read back.
#[derive(Clone, Copy)]
pub(crate) enum Stage {
    /// As the previous release left it.
    Seeded,
    /// After `check_continues` and `check_commits`: file edited, share and
    /// invite accepted, every passphrase changed, dave removed from the library.
    Continued,
}

/// Everything needed to read the seeded data back after the crossing.
pub(crate) struct SeededData {
    bob_passphrase: String,
    carol_passphrase: String,
    dave_passphrase: String,
    bob_device: String,
    library_id: String,
    library_photo_id: String,
    library_photo: GeneratedPhoto,
    /// Added to the library once dave is out of it.
    later_photo: Option<(String, GeneratedPhoto)>,
    bob_photo_id: String,
    bob_photo: GeneratedPhoto,
}

/// The one pending share `user` should see.
pub(crate) async fn wait_pending_share(user: &NodeInfo) -> Result<serde_json::Value> {
    let deadline = std::time::Instant::now() + WAIT;
    loop {
        let mut shares = get_incoming_shares(user).await?;
        if shares.len() == 1 {
            return Ok(shares.remove(0));
        }
        anyhow::ensure!(
            std::time::Instant::now() < deadline,
            "expected one pending share, found {}",
            shares.len()
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Download until the content matches: a node may still be applying the
/// decision that changed it.
pub(crate) async fn expect_file(user: &NodeInfo, path: &str, expected: &[u8]) -> Result<()> {
    let deadline = std::time::Instant::now() + WAIT;
    loop {
        let outcome = download_file(user, path).await;
        if matches!(&outcome, Ok(bytes) if bytes == expected) {
            return Ok(());
        }
        if std::time::Instant::now() > deadline {
            let bytes = outcome.with_context(|| format!("download {path}"))?;
            anyhow::bail!("{path}: wrong content ({} bytes)", bytes.len());
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Upload `name` as `owner` and offer it to `recipient`.
pub(crate) async fn share_with(
    owner: &NodeInfo,
    recipient: &str,
    name: &str,
    contents: &[u8],
) -> Result<()> {
    upload_file(owner, "/", name, contents.to_vec()).await?;
    let inode = extract_inode_id(&list_files(owner, "/").await?, name)
        .with_context(|| format!("{name} not listed"))?;
    let status = share_file(owner, &inode, recipient).await?;
    anyhow::ensure!(status == 200, "share {name}: {status}");
    Ok(())
}

pub(crate) async fn accept_pending(user: &NodeInfo, name: &str) -> Result<()> {
    let share = wait_pending_share(user).await?;
    let listed = share["display_name"].as_str().unwrap_or("");
    anyhow::ensure!(listed == name, "share is named {listed:?}, not {name:?}");
    let id = share["id"].as_str().context("share id missing")?;
    let status = accept_share(user, id, &format!("/{name}")).await?;
    anyhow::ensure!(status == 200, "accept {name}: {status}");
    Ok(())
}

pub(crate) async fn expect_photo(
    client: &Client,
    user: &NodeInfo,
    photo_id: &str,
    photo: &GeneratedPhoto,
) -> Result<()> {
    wait_for_gallery(client, user, &[photo_id], &[], WAIT).await?;
    let (kind, bytes) = photo.resources.first().context("photo has no resources")?;
    fetch_matching_resource(client, user, photo_id, kind.as_str(), bytes, WAIT).await?;
    Ok(())
}

/// Seed the data on the previous release. `nodes[0]` carries the owner's
/// session; every node must be up.
pub(crate) async fn seed(nodes: &[NodeInfo]) -> Result<SeededData> {
    let client = crate::insecure_client();
    let owner = &nodes[0];

    let bob_passphrase = create_user(owner, "bob").await?;
    let carol_passphrase = create_user(owner, "carol").await?;
    let dave_passphrase = create_user(owner, "dave").await?;
    let bob = login_with_retry(&nodes[1], "bob", &bob_passphrase).await?;
    let carol = login_with_retry(&nodes[1], "carol", &carol_passphrase).await?;
    // A generation this release made is classical too, and has to stay readable.
    let (carol_passphrase, carol) = change_passphrase(&client, &carol, &carol_passphrase).await?;
    let dave = login_with_retry(&nodes[1], "dave", &dave_passphrase).await?;
    let bob_id = get_user_id(&client, &bob).await?;
    let carol_id = get_user_id(&client, &carol).await?;
    let dave_id = get_user_id(&client, &dave).await?;
    let bob_device = register_device(&client, &bob, "bobs-phone").await?.api_key;

    share_with(owner, "bob", ACCEPTED, ACCEPTED_BYTES).await?;
    accept_pending(&bob, ACCEPTED).await?;
    expect_file(&bob, &format!("/{ACCEPTED}"), ACCEPTED_BYTES).await?;
    share_with(owner, "bob", PENDING, PENDING_BYTES).await?;
    wait_pending_share(&bob).await?;

    dev_seed::enable_sidecar(&client, &base_url(owner), &owner.jwt_token).await?;
    dev_seed::enable_sidecar(&client, &base_url(&bob), &bob.jwt_token).await?;
    let library_id = create_library(&client, owner, LIBRARY).await?;
    let library_photo = dev_seed::generate_photo(28, 0, 3);
    let library_photo_id = ingest_into_library(&client, owner, &library_photo, &library_id).await?;
    post_member_action(&client, owner, &library_id, "invite", Some(bob_id)).await?;
    wait_for_library_entry(&client, &bob, &library_id, WAIT).await?;
    post_member_action(&client, &bob, &library_id, "accept", None).await?;
    expect_photo(&client, &bob, &library_photo_id, &library_photo).await?;
    post_member_action(&client, owner, &library_id, "invite", Some(dave_id)).await?;
    wait_for_library_entry(&client, &dave, &library_id, WAIT).await?;
    post_member_action(&client, &dave, &library_id, "accept", None).await?;
    post_member_action(&client, owner, &library_id, "invite", Some(carol_id)).await?;
    wait_for_library_entry(&client, &carol, &library_id, WAIT).await?;

    let bob_photo = dev_seed::generate_photo(28, 1, 3);
    let bob_photo_id = dev_seed::post_photo(&client, &base_url(&bob), &bob.jwt_token, &bob_photo)
        .await?
        .photo_id;
    expect_photo(&client, &bob, &bob_photo_id, &bob_photo).await?;

    Ok(SeededData {
        bob_passphrase,
        carol_passphrase,
        dave_passphrase,
        bob_device,
        library_id,
        library_photo_id,
        library_photo,
        later_photo: None,
        bob_photo_id,
        bob_photo,
    })
}

impl SeededData {
    /// Read everything back on one crossed node, as each user. Changes
    /// nothing, so every node can be asked in turn. `owner` carries the
    /// owner's session on that node.
    pub(crate) async fn check_reads(
        &self,
        result: &mut TestResult,
        owner: &NodeInfo,
        stage: Stage,
    ) {
        let (shared_bytes, carol_status) = match stage {
            Stage::Seeded => (ACCEPTED_BYTES, "invited"),
            Stage::Continued => (EDITED_BYTES, "member"),
        };
        let client = crate::insecure_client();
        let n = owner.node_id;
        let logins = async {
            let bob = login_with_retry(owner, "bob", &self.bob_passphrase).await?;
            let carol = login_with_retry(owner, "carol", &self.carol_passphrase).await?;
            dev_seed::enable_sidecar(&client, &base_url(owner), &owner.jwt_token).await?;
            dev_seed::enable_sidecar(&client, &base_url(&bob), &bob.jwt_token).await?;
            anyhow::Ok((bob, carol))
        }
        .await;
        let Some((bob, carol)) = record(
            result,
            format!("Node {n}: users from the previous release log in"),
            logins,
            |_| None,
        ) else {
            return;
        };

        let files = async {
            expect_file(owner, &format!("/{ACCEPTED}"), shared_bytes).await?;
            expect_file(owner, &format!("/{PENDING}"), PENDING_BYTES).await?;
            expect_file(&bob, &format!("/{ACCEPTED}"), shared_bytes).await
        }
        .await;
        record(
            result,
            format!("Node {n}: owner and recipient open files shared before the upgrade"),
            files,
            |_| None,
        );

        match stage {
            Stage::Seeded => {
                let pending = async {
                    let share = wait_pending_share(&bob).await?;
                    let name = share["display_name"].as_str().unwrap_or("").to_string();
                    anyhow::ensure!(name == PENDING, "share is named {name:?}");
                    Ok(name)
                }
                .await;
                record(
                    result,
                    format!("Node {n}: the pending share still shows its name"),
                    pending,
                    |name| Some(name.clone()),
                );
            }
            Stage::Continued => {
                let opened = async {
                    expect_file(&bob, &format!("/{PENDING}"), PENDING_BYTES).await?;
                    dev_seed::enable_sidecar(&client, &base_url(&carol), &carol.jwt_token).await?;
                    expect_photo(&client, &carol, &self.library_photo_id, &self.library_photo).await
                }
                .await;
                record(
                    result,
                    format!("Node {n}: the share and invite accepted since still open"),
                    opened,
                    |_| None,
                );
            }
        }
        let devices = crate::tests::device_client();
        let here = std::slice::from_ref(owner);
        match stage {
            Stage::Seeded => {
                let accepted =
                    poll_until_token_accepted(&devices, here, &self.bob_device, WAIT, POLL).await;
                record(
                    result,
                    format!("Node {n}: a device paired before the upgrade signs in"),
                    accepted.then_some(()).context("refused"),
                    |_| None,
                );
            }
            Stage::Continued => {
                let ended = async {
                    let refused =
                        poll_until_token_rejected(&devices, here, &self.bob_device, WAIT, POLL)
                            .await;
                    anyhow::ensure!(refused, "bob's old device still signs in");
                    let dave = login_with_retry(owner, "dave", &self.dave_passphrase).await?;
                    wait_for_library_absent(&client, &dave, &self.library_id, WAIT).await?;
                    let (later, photo) = self.later_photo.as_ref().context("no later photo")?;
                    for id in [&self.library_photo_id, later] {
                        wait_for_resource_status(&client, &dave, id, "original", 403, WAIT).await?;
                    }
                    for user in [owner, &bob, &carol] {
                        expect_photo(&client, user, later, photo).await?;
                    }
                    Ok(())
                }
                .await;
                record(
                    result,
                    format!(
                        "Node {n}: the old device and the removed member stay out, the members \
                         open what was added since"
                    ),
                    ended,
                    |_| None,
                );
            }
        }
        let libraries = async {
            for (user, status) in [(owner, "member"), (&bob, "member"), (&carol, carol_status)] {
                let entry = wait_for_library_entry(&client, user, &self.library_id, WAIT).await?;
                anyhow::ensure!(
                    entry["name"] == LIBRARY && entry["status"] == status,
                    "library entry {entry}, expected {LIBRARY:?} as {status}"
                );
            }
            Ok(())
        }
        .await;
        record(
            result,
            format!("Node {n}: members and the invitee read the library's name"),
            libraries,
            |_| None,
        );

        let photos = async {
            expect_photo(&client, owner, &self.library_photo_id, &self.library_photo).await?;
            expect_photo(&client, &bob, &self.library_photo_id, &self.library_photo).await?;
            expect_photo(&client, &bob, &self.bob_photo_id, &self.bob_photo).await
        }
        .await;
        record(
            result,
            format!("Node {n}: library and personal photos open byte-identical"),
            photos,
            |_| None,
        );
    }

    /// Finish on this build what the previous release left open. Runs once,
    /// after every node's `Stage::Seeded` read. `nodes` carry the owner's session.
    pub(crate) async fn check_continues(&mut self, result: &mut TestResult, nodes: &[NodeInfo]) {
        let client = crate::insecure_client();
        let owner = &nodes[0];

        let accepted = async {
            let bob = login_with_retry(&nodes[1], "bob", &self.bob_passphrase).await?;
            accept_pending(&bob, PENDING).await?;
            expect_file(&bob, &format!("/{PENDING}"), PENDING_BYTES).await
        }
        .await;
        record(
            result,
            "A share pending from the previous release is accepted and opens",
            accepted,
            |_| None,
        );

        let edited = async {
            let inode = extract_inode_id(&list_files(owner, "/").await?, ACCEPTED)
                .context("shared file not listed")?;
            modify_file(owner, &inode, EDITED_BYTES.to_vec()).await?;
            for node in nodes {
                let bob = login_with_retry(node, "bob", &self.bob_passphrase).await?;
                expect_file(&bob, &format!("/{ACCEPTED}"), EDITED_BYTES).await?;
            }
            Ok(())
        }
        .await;
        record(
            result,
            "An edit to a file shared before the upgrade reaches its recipient on every node",
            edited,
            |_| None,
        );

        let joined = async {
            let carol = login_with_retry(&nodes[1], "carol", &self.carol_passphrase).await?;
            dev_seed::enable_sidecar(&client, &base_url(&carol), &carol.jwt_token).await?;
            post_member_action(&client, &carol, &self.library_id, "accept", None).await?;
            expect_photo(&client, &carol, &self.library_photo_id, &self.library_photo).await
        }
        .await;
        record(
            result,
            "A library invite from the previous release is accepted and its photo opens",
            joined,
            |_| None,
        );

        // Keys the previous release made, replaced by this one.
        let removed = async {
            let bob = login_with_retry(&nodes[1], "bob", &self.bob_passphrase).await?;
            let dave = login_with_retry(&nodes[1], "dave", &self.dave_passphrase).await?;
            let dave_id = get_user_id(&client, &dave).await?;
            post_member_action(&client, &bob, &self.library_id, "leave", Some(dave_id)).await?;
            wait_for_library_absent(&client, &dave, &self.library_id, WAIT).await?;
            let photo = dev_seed::generate_photo(28, 2, 3);
            let id = ingest_into_library(&client, &bob, &photo, &self.library_id).await?;
            expect_photo(&client, owner, &id, &photo).await?;
            anyhow::Ok((id, photo))
        }
        .await;
        self.later_photo = record(
            result,
            "A member from the previous release is removed, and the library goes on without them",
            removed,
            |_| None,
        );

        let changed = async {
            let bob = login_with_retry(&nodes[1], "bob", &self.bob_passphrase).await?;
            let (passphrase, bob) = change_passphrase(&client, &bob, &self.bob_passphrase).await?;
            expect_file(&bob, &format!("/{ACCEPTED}"), EDITED_BYTES).await?;
            expect_photo(&client, &bob, &self.bob_photo_id, &self.bob_photo).await?;
            Ok(passphrase)
        }
        .await;
        if let Some(passphrase) = record(
            result,
            "A user from the previous release changes their passphrase",
            changed,
            |_| None,
        ) {
            self.bob_passphrase = passphrase;
        }
    }

    /// Users born post-quantum on the previous release commit to their keys as
    /// they are, and again once everyone has changed their passphrase. Runs
    /// once, after `check_continues`. `nodes` carry the owner's session, and
    /// get the one that replaces it.
    pub(crate) async fn check_commits(
        &mut self,
        result: &mut TestResult,
        docker: &Docker,
        mesh_id: u32,
        nodes: &mut [NodeInfo],
    ) {
        let client = crate::insecure_client();

        let committed = async {
            let suites = suites(&client, &nodes[0]).await?;
            anyhow::ensure!(
                is_post_quantum(&suites),
                "born on a post-quantum release, yet classical: {suites}"
            );
            wait_committed(&client, nodes, COMMITS_WITHIN).await
        }
        .await;
        record(
            result,
            "Users from the previous release and every node commit to their keys, with no passphrase changed",
            committed,
            |_| None,
        );

        let joined = async {
            let passphrase = create_user(&nodes[0], "erin").await?;
            let erin = login_with_retry(&nodes[1], "erin", &passphrase).await?;
            dev_seed::enable_sidecar(&client, &base_url(&erin), &erin.jwt_token).await?;
            let erin_id = get_user_id(&client, &erin).await?;
            post_member_action(
                &client,
                &nodes[0],
                &self.library_id,
                "invite",
                Some(erin_id),
            )
            .await?;
            wait_for_library_entry(&client, &erin, &self.library_id, WAIT).await?;
            post_member_action(&client, &erin, &self.library_id, "accept", None).await?;
            expect_photo(&client, &erin, &self.library_photo_id, &self.library_photo).await?;
            Ok(erin)
        }
        .await;
        let Some(erin) = record(result, "A new user joins the library", joined, |_| None) else {
            return;
        };

        let changed = async {
            for (name, passphrase) in [
                ("carol", &mut self.carol_passphrase),
                ("dave", &mut self.dave_passphrase),
            ] {
                let user = login_with_retry(&nodes[1], name, passphrase).await?;
                *passphrase = change_passphrase(&client, &user, passphrase).await?.0;
            }
            let old = crate::load_mesh_passphrase(docker, mesh_id).await?;
            let (new, _) = change_passphrase(&client, &nodes[0], &old).await?;
            crate::store_mesh_passphrase(docker, mesh_id, &new).await?;
            for node in nodes.iter_mut() {
                *node = crate::tests::regenesis::reauth_node(docker, mesh_id, node).await?;
            }
            Ok(())
        }
        .await;
        if record(
            result,
            "Everyone else from the previous release changes their passphrase",
            changed,
            |_| None,
        )
        .is_none()
        {
            return;
        }

        let started = std::time::Instant::now();
        let moved = async {
            // Born with generation 1, so this is their second.
            for node in nodes.iter() {
                wait_retired(&client, node, 2).await?;
                let suites = suites(&client, node).await?;
                anyhow::ensure!(is_post_quantum(&suites), "classical again: {suites}");
            }
            // A session from before those changes goes on.
            expect_photo(&client, &erin, &self.library_photo_id, &self.library_photo).await
        }
        .await;
        record(
            result,
            "What was sealed to the owner's old keys moves to the new ones on every node",
            moved,
            |_| Some(format!("{:.0?}", started.elapsed())),
        );
        record(
            result,
            "Every user commits again, to their new keys",
            wait_committed(&client, nodes, COMMITS_WITHIN).await,
            |_| None,
        );
    }
}

/// Poll until every node knows a commitment to the post-quantum keys of every
/// user and node. Everybody needs to have been signed in since their last
/// passphrase change, and every node up.
pub(crate) async fn wait_committed(
    client: &Client,
    nodes: &[NodeInfo],
    within: Duration,
) -> Result<()> {
    let started = std::time::Instant::now();
    for node in nodes {
        loop {
            let suites = suites(client, node).await?;
            let none = serde_json::json!([]);
            if suites["uncommitted_users"] == none && suites["uncommitted_nodes"] == none {
                break;
            }
            anyhow::ensure!(
                started.elapsed() < within,
                "node {} still misses commitments: {suites}",
                node.node_id
            );
            tokio::time::sleep(POLL).await;
        }
    }
    Ok(())
}

/// What is still sealed classically, as the owner is told.
async fn suites(client: &Client, owner: &NodeInfo) -> Result<serde_json::Value> {
    let response = client
        .get(crate::node_url(owner, "/api/debug/suites"))
        .bearer_auth(&owner.jwt_token)
        .send()
        .await?
        .error_for_status()?;
    Ok(response.json().await?)
}

fn is_post_quantum(suites: &serde_json::Value) -> bool {
    let grants_moved = suites["grants"].as_object().is_some_and(|holders| {
        !holders.is_empty() && holders.values().all(|held| held["classical"] == 0)
    });
    grants_moved
        && suites["classical_users"] == serde_json::json!([])
        && suites["classical_groups"] == 0
}

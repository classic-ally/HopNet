//! What a release crossing must carry: data sealed to several users on the
//! previous release, read back and acted on by this build.
//!
//! An empty mesh crosses even when a migration garbles every key wrap, so
//! `release-crossing` seeds one row of each kind that holds a wrap: an
//! accepted share, a pending one (whose file name is sealed too), a
//! shared photo library with a member, a pending library invite, and a
//! photo of a user's own.

use anyhow::{Context, Result};
use reqwest::Client;
use std::time::Duration;

use crate::NodeInfo;
use crate::tests::TestResult;
use crate::tests::files::{download_file, list_files, modify_file, upload_file};
use crate::tests::multi_user::create_user;
use crate::tests::photos_shared_library::{
    base_url, create_library, fetch_matching_resource, get_user_id, ingest_into_library,
    login_with_retry, post_member_action, record, wait_for_gallery, wait_for_library_entry,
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

/// How far the seeded data has come when it is read back.
#[derive(Clone, Copy)]
pub(crate) enum Stage {
    /// As the previous release left it.
    Seeded,
    /// After `check_continues`: file edited, share and invite accepted.
    Continued,
}

/// Everything needed to read the seeded data back after the crossing.
pub(crate) struct SeededData {
    bob_passphrase: String,
    carol_passphrase: String,
    library_id: String,
    library_photo_id: String,
    library_photo: GeneratedPhoto,
    bob_photo_id: String,
    bob_photo: GeneratedPhoto,
}

/// The one pending share `user` should see.
async fn pending_share(user: &NodeInfo) -> Result<serde_json::Value> {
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
async fn expect_file(user: &NodeInfo, path: &str, expected: &[u8]) -> Result<()> {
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

async fn share_with_bob(owner: &NodeInfo, name: &str, contents: &[u8]) -> Result<()> {
    upload_file(owner, "/", name, contents.to_vec()).await?;
    let inode = extract_inode_id(&list_files(owner, "/").await?, name)
        .with_context(|| format!("{name} not listed"))?;
    let status = share_file(owner, &inode, "bob").await?;
    anyhow::ensure!(status == 200, "share {name}: {status}");
    Ok(())
}

async fn accept_pending(user: &NodeInfo, name: &str) -> Result<()> {
    let share = pending_share(user).await?;
    let listed = share["display_name"].as_str().unwrap_or("");
    anyhow::ensure!(listed == name, "share is named {listed:?}, not {name:?}");
    let id = share["id"].as_str().context("share id missing")?;
    let status = accept_share(user, id, &format!("/{name}")).await?;
    anyhow::ensure!(status == 200, "accept {name}: {status}");
    Ok(())
}

async fn expect_photo(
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
    let bob = login_with_retry(&nodes[1], "bob", &bob_passphrase).await?;
    let carol = login_with_retry(&nodes[1], "carol", &carol_passphrase).await?;
    let bob_id = get_user_id(&client, &bob).await?;
    let carol_id = get_user_id(&client, &carol).await?;

    share_with_bob(owner, ACCEPTED, ACCEPTED_BYTES).await?;
    accept_pending(&bob, ACCEPTED).await?;
    expect_file(&bob, &format!("/{ACCEPTED}"), ACCEPTED_BYTES).await?;
    share_with_bob(owner, PENDING, PENDING_BYTES).await?;
    pending_share(&bob).await?;

    dev_seed::enable_sidecar(&client, &base_url(owner), &owner.jwt_token).await?;
    dev_seed::enable_sidecar(&client, &base_url(&bob), &bob.jwt_token).await?;
    let library_id = create_library(&client, owner, LIBRARY).await?;
    let library_photo = dev_seed::generate_photo(28, 0, 3);
    let library_photo_id = ingest_into_library(&client, owner, &library_photo, &library_id).await?;
    post_member_action(&client, owner, &library_id, "invite", Some(bob_id)).await?;
    wait_for_library_entry(&client, &bob, &library_id, WAIT).await?;
    post_member_action(&client, &bob, &library_id, "accept", None).await?;
    expect_photo(&client, &bob, &library_photo_id, &library_photo).await?;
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
        library_id,
        library_photo_id,
        library_photo,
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
                    let share = pending_share(&bob).await?;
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
    pub(crate) async fn check_continues(&self, result: &mut TestResult, nodes: &[NodeInfo]) {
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
    }
}

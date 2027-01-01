//! Stack contract tests (RFC-018 S3): HttpTransport against a real node.
//!
//! Spawns `target/debug/hopnet` (ephemeral DB, test mode, random port) —
//! run `cargo build` first so the binary exists. Not run in CI (workspace
//! CI is `--lib --bins`); dev-run like tests/fileprovider_integration.rs.
//! The `#[ignore]` smoke test additionally performs a real FUSE mount.

#![cfg(target_os = "linux")]

use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use hopnet_mount::http_transport::HttpTransport;
use hopnet_mount::transport::{Health, Item, ItemId, ItemKind, NodeTransport, TransportError};

struct NodeGuard {
    child: Child,
    port: u16,
}

impl NodeGuard {
    fn base(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }
    fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for NodeGuard {
    fn drop(&mut self) {
        self.kill();
    }
}

fn hopnet_binary() -> PathBuf {
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    manifest.join("../target/debug/hopnet")
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

async fn boot_node() -> NodeGuard {
    let binary = hopnet_binary();
    assert!(
        binary.exists(),
        "target/debug/hopnet missing — run `cargo build` before this test"
    );
    let port = free_port();
    let child = Command::new(&binary)
        .env("HOPNET_EPHEMERAL_DB", "1")
        .env("HOPNET_HTTP_PORT", port.to_string())
        .env("HOPNET_TEST_MODE", "1")
        // Resilience numbers are TTL-cached node-side (issue #68). The stack
        // tests assert what a scan produces, not what the cache remembers,
        // so they read through to the DB every time.
        .env("HOPNET_RESILIENCE_TTL_SECS", "0")
        // Loopback-only harness: skip the TLS listener (RFC-022), which
        // would otherwise fail-fast when concurrent test nodes — or a
        // real node on this machine — already hold 0.0.0.0:34632.
        .env("HOPNET_DISABLE_TLS", "1")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn hopnet");
    let guard = NodeGuard { child, port };

    let health_url = format!("{}/api/integrations/mount/health", guard.base());
    for _ in 0..75 {
        if reqwest::get(&health_url).await.is_ok() {
            return guard;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("node did not come up on port {port}");
}

/// Raw reqwest client carrying this build's version header (RFC-023 S3):
/// DeviceToken surfaces 426 header-less requests, so every harness-side
/// raw call rides the same identity the transport sends by default.
fn versioned_client() -> reqwest::Client {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        hopnet_common::compat::CLIENT_VERSION_HEADER,
        reqwest::header::HeaderValue::from(hopnet_mount::version_code()),
    );
    reqwest::Client::builder()
        .default_headers(headers)
        .build()
        .unwrap()
}

/// Runs /setup, mints a device token via the test route, and returns
/// (api_key, jwt) for transport auth and JWT seeding respectively.
async fn provision(node: &NodeGuard) -> (String, String) {
    let client = versioned_client();

    let setup: serde_json::Value = client
        .post(format!("{}/api/setup", node.base()))
        .json(&serde_json::json!({"username": "stack-test", "node_name": "stack-node"}))
        .send()
        .await
        .expect("setup request")
        .json()
        .await
        .expect("setup json");
    let passphrase = setup["passphrase"]
        .as_str()
        .expect("passphrase")
        .to_string();

    // The test route registers a device via consensus; retry until decided.
    let mut api_key = None;
    for _ in 0..50 {
        let response = client
            .get(format!(
                "{}/api/integrations/fileprovider/test",
                node.base()
            ))
            .send()
            .await
            .expect("test route");
        if response.status().is_success() {
            let body: serde_json::Value = response.json().await.expect("test json");
            if let Some(key) = body["api_key"].as_str() {
                api_key = Some(key.to_string());
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let api_key = api_key.expect("device token mint");

    let login: serde_json::Value = client
        .post(format!("{}/api/login", node.base()))
        .json(&serde_json::json!({"username": "stack-test", "passphrase": passphrase}))
        .send()
        .await
        .expect("login request")
        .json()
        .await
        .expect("login json");
    let jwt = login["token"].as_str().expect("jwt").to_string();

    (api_key, jwt)
}

/// Upload `contents` as `name` under plaintext `parent_plain` (folders are
/// created implicitly), then wait until the transport observes the file by
/// resolving the parent chain component-by-component (consensus decides
/// asynchronously).
async fn seed_file(
    node: &NodeGuard,
    jwt: &str,
    transport: &HttpTransport,
    parent_plain: &str,
    name: &str,
    contents: &[u8],
) -> Item {
    let part = reqwest::multipart::Part::bytes(contents.to_vec()).file_name(name.to_string());
    let form = reqwest::multipart::Form::new()
        .text("path", parent_plain.to_string())
        .part(format!("file_{}", contents.len()), part);
    let status = reqwest::Client::new()
        .post(format!("{}/api/files", node.base()))
        .bearer_auth(jwt)
        .multipart(form)
        .send()
        .await
        .expect("upload")
        .status();
    assert!(status.is_success(), "upload failed: {status}");

    'poll: for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let mut parent = ItemId::Root;
        for segment in parent_plain.split('/').filter(|s| !s.is_empty()) {
            match transport
                .lookup(parent.clone(), segment.to_string())
                .await
                .expect("segment lookup during seed")
            {
                Some(folder) => parent = folder.id,
                None => continue 'poll,
            }
        }
        if let Some(item) = transport
            .lookup(parent, name.to_string())
            .await
            .expect("file lookup during seed")
        {
            return item;
        }
    }
    panic!("seeded file {name} never appeared");
}

// Should: complete the full read contract against a live node — health,
// synthesized root, empty enumerate, seeded folder + file visible through
// lookup/enumerate with correct kind/size/blob, URL-encoding-hostile
// names resolving, misses as Ok(None), bad credentials as Unauthorized,
// and a killed node as Unavailable rather than a hang.
// Impact: this is the S2/S3 wire-contract seam — the mock can't catch
// serialization or encoding mismatches; only this test does.
#[tokio::test]
async fn http_transport_full_read_contract() {
    let mut node = boot_node().await;
    let (api_key, jwt) = provision(&node).await;
    let transport = HttpTransport::new(&node.base(), &api_key).unwrap();

    let report = transport.health().await.unwrap();
    assert_eq!(report.status, Health::Ready);
    // RFC-023 S4: the probe carries the node's identity for min_node.
    assert!(hopnet_common::version::code_is_valid(report.node_version));

    let root = transport.item(ItemId::Root).await.unwrap().unwrap();
    assert_eq!(root.id, ItemId::Root);
    assert_eq!(root.kind, ItemKind::Folder);

    let empty = transport.enumerate(ItemId::Root, None).await.unwrap();
    assert!(empty.items.is_empty());
    assert!(empty.next.is_none());

    // Name chosen to break naive query building: space, ampersand, percent.
    let hostile_name = "report & notes 100%.txt";
    seed_file(
        &node,
        &jwt,
        &transport,
        "/Documents",
        hostile_name,
        b"stack contract content",
    )
    .await;
    let docs = transport
        .lookup(ItemId::Root, "Documents".to_string())
        .await
        .unwrap()
        .expect("Documents folder");
    assert_eq!(docs.kind, ItemKind::Folder);
    let file = transport
        .lookup(docs.id.clone(), hostile_name.to_string())
        .await
        .unwrap()
        .expect("hostile-name file resolves through URL encoding");
    assert_eq!(
        file.kind,
        ItemKind::File {
            size: b"stack contract content".len() as u64
        }
    );
    assert!(file.blob.is_some(), "non-empty file must carry its blob id");
    assert_eq!(file.parent, docs.id);

    let listing = transport.enumerate(docs.id.clone(), None).await.unwrap();
    let names: Vec<&str> = listing.items.iter().map(|i| i.name.as_str()).collect();
    assert_eq!(names, vec![hostile_name]);

    assert!(
        transport
            .lookup(ItemId::Root, "ghost.txt".to_string())
            .await
            .unwrap()
            .is_none(),
        "miss is Ok(None), not an error"
    );

    // S5: ranged blob reads through the transport (exercises the S2
    // Range header path end to end — real RS reconstruction under it).
    let blob = file.blob.clone().expect("seeded file has a blob");
    let full = transport
        .read_blob(blob.clone(), 0, b"stack contract content".len() as u64)
        .await
        .unwrap();
    assert_eq!(full, b"stack contract content");
    let slice = transport.read_blob(blob.clone(), 6, 8).await.unwrap();
    assert_eq!(slice, b"contract");
    let past_eof = transport.read_blob(blob, 500, 8).await.unwrap();
    assert!(past_eof.is_empty(), "past-EOF range read must be empty");

    // Well-formed token (uuid.secret_hex) for a device that doesn't exist —
    // a malformed one is rejected as 400 before auth even runs.
    let unknown_device = format!(
        "{}.{}",
        hopnet_common::CustomUUID::new(None),
        "00".repeat(32)
    );
    let bad = HttpTransport::new(&node.base(), &unknown_device).unwrap();
    match bad.item(ItemId::Root).await {
        Err(TransportError::Unauthorized) => {}
        other => panic!("expected Unauthorized, got {other:?}"),
    }

    node.kill();
    match transport.item(ItemId::Root).await {
        Err(TransportError::Unavailable(_)) => {}
        other => panic!("expected Unavailable after node death, got {other:?}"),
    }
}

// Should: deliver a poke over a live /watch connection when a mutation
// commits, interleaved with server heartbeats, and expose the mutation
// through changes(anchor).
// Impact: proves HostNotifier's platform-neutral broadcast arm actually
// fires on Linux — the poke path's reason to exist.
#[tokio::test]
async fn watch_pokes_flow_end_to_end() {
    use hopnet_mount::transport::WatchEvent;
    use tokio_stream::StreamExt;

    let node = boot_node().await;
    let (api_key, jwt) = provision(&node).await;
    let transport = HttpTransport::new(&node.base(), &api_key).unwrap();

    let anchor = transport
        .changes(hopnet_mount::watch::ANCHOR_INIT)
        .await
        .expect("anchor init")
        .height;

    let mut stream = transport.watch().await.expect("watch connect");

    // Consume events in the background; record what arrives.
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen_writer = seen.clone();
    let consumer = tokio::spawn(async move {
        while let Some(event) = stream.next().await {
            seen_writer.lock().unwrap().push(event);
        }
    });

    seed_file(&node, &jwt, &transport, "/Watched", "ping.txt", b"poke me").await;

    let deadline = std::time::Instant::now() + Duration::from_secs(25);
    let mut got_poke = false;
    let mut got_heartbeat = false;
    while std::time::Instant::now() < deadline && !(got_poke && got_heartbeat) {
        {
            let seen = seen.lock().unwrap();
            got_poke = seen.contains(&WatchEvent::Poke);
            got_heartbeat = seen.contains(&WatchEvent::Heartbeat);
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert!(got_poke, "no poke observed after committed mutation");
    assert!(got_heartbeat, "no heartbeat within 25s (keepalive is 15s)");
    consumer.abort();

    let delta = transport.changes(anchor).await.expect("delta");
    let names: Vec<&str> = delta.items.iter().map(|i| i.name.as_str()).collect();
    assert!(
        names.contains(&"ping.txt") && names.contains(&"Watched"),
        "changes since pre-mutation anchor must include the new file+folder, got {names:?}"
    );
    assert!(delta.height > anchor);
}

// Should: return from every mount mutation only after the transaction is
// applied on this node — an IMMEDIATE follow-up read (no sleeps, no
// polling) observes the effect. Create folder, create file with content,
// rename, replace-rename, delete — the full mkdir && cd contract over
// real consensus.
// Impact: S6's reason to exist; before it, 2xx preceded local apply.
#[tokio::test]
async fn mutations_are_strict_read_your_writes() {
    let node = boot_node().await;
    let (api_key, _jwt) = provision(&node).await;
    let transport = HttpTransport::new(&node.base(), &api_key).unwrap();
    let client = versioned_client();
    let base = format!("{}/api/integrations/mount", node.base());

    // Create folder — strict.
    let form = reqwest::multipart::Form::new().text("folder_name", "StrictDir");
    let response: serde_json::Value = client
        .post(format!("{base}/create"))
        .bearer_auth(&api_key)
        .multipart(form)
        .send()
        .await
        .expect("create folder")
        .json()
        .await
        .expect("create response json");
    let folder_id = response["item"]["id"]
        .as_str()
        .expect("folder id")
        .to_string();
    let create_height = response["height"].as_i64().expect("height");
    assert!(create_height > 0);

    // IMMEDIATELY visible — no sleeps.
    let found = transport
        .lookup(ItemId::Root, "StrictDir".to_string())
        .await
        .unwrap()
        .expect("folder visible in the same breath as the 201");
    let ItemId::Inode(found_uuid) = &found.id else {
        panic!("folder resolved to root");
    };
    assert_eq!(found_uuid.to_string(), folder_id);

    // Create file with content under it — strict; content immediately
    // readable through real RS reconstruction.
    let content = b"strict content";
    let part = reqwest::multipart::Part::bytes(content.to_vec()).file_name("s6.txt");
    let form = reqwest::multipart::Form::new()
        .text("parent_id", folder_id.clone())
        .part(format!("file_{}", content.len()), part);
    let response: serde_json::Value = client
        .post(format!("{base}/create"))
        .bearer_auth(&api_key)
        .multipart(form)
        .send()
        .await
        .expect("create file")
        .json()
        .await
        .expect("file response json");
    let blob_id: hopnet_common::CustomUUID = response["item"]["blob_id"]
        .as_str()
        .expect("blob id")
        .parse()
        .unwrap();
    let bytes = transport
        .read_blob(blob_id, 0, content.len() as u64)
        .await
        .expect("immediate content read");
    assert_eq!(bytes, content);

    let file_id = response["item"]["id"].as_str().unwrap().to_string();

    // Rename — strict.
    let response = client
        .patch(format!("{base}/modify"))
        .bearer_auth(&api_key)
        .json(&serde_json::json!({ "id": file_id, "new_name": "renamed.txt" }))
        .send()
        .await
        .expect("modify");
    assert!(response.status().is_success());
    let folder_item_id = found.id.clone();
    assert!(
        transport
            .lookup(folder_item_id.clone(), "renamed.txt".to_string())
            .await
            .unwrap()
            .is_some(),
        "new name immediately resolvable"
    );
    assert!(
        transport
            .lookup(folder_item_id.clone(), "s6.txt".to_string())
            .await
            .unwrap()
            .is_none(),
        "old name immediately gone"
    );

    // Replace-rename (issue #62) — strict, over real consensus: a second
    // file renamed over the survivor with replace, one inode left.
    let form = reqwest::multipart::Form::new()
        .text("parent_id", folder_id.clone())
        .part(
            "file_8",
            reqwest::multipart::Part::bytes(b"REPLACER".to_vec()).file_name("shadow.txt"),
        );
    let response: serde_json::Value = client
        .post(format!("{base}/create"))
        .bearer_auth(&api_key)
        .multipart(form)
        .send()
        .await
        .expect("create shadow file")
        .json()
        .await
        .expect("shadow response json");
    let shadow_id = response["item"]["id"]
        .as_str()
        .expect("shadow id")
        .to_string();

    let response = client
        .patch(format!("{base}/modify"))
        .bearer_auth(&api_key)
        .json(&serde_json::json!({
            "id": shadow_id, "new_name": "renamed.txt", "replace": true,
        }))
        .send()
        .await
        .expect("replace modify");
    assert!(
        response.status().is_success(),
        "replace-rename must succeed over consensus, got {}",
        response.status()
    );
    let survivor = transport
        .lookup(folder_item_id.clone(), "renamed.txt".to_string())
        .await
        .unwrap()
        .expect("destination resolvable");
    assert_eq!(
        survivor.id,
        ItemId::Inode(shadow_id.parse().unwrap()),
        "the surviving inode must be the replace source, immediately"
    );
    assert!(
        transport
            .lookup(folder_item_id.clone(), "shadow.txt".to_string())
            .await
            .unwrap()
            .is_none(),
        "the source name is vacated, immediately"
    );

    // Delete recursively — strict.
    let response = client
        .delete(format!("{base}/delete"))
        .bearer_auth(&api_key)
        .json(&serde_json::json!({ "id": folder_id, "recursive": true }))
        .send()
        .await
        .expect("delete");
    assert!(response.status().is_success());
    assert!(
        transport
            .lookup(ItemId::Root, "StrictDir".to_string())
            .await
            .unwrap()
            .is_none(),
        "deleted folder immediately gone"
    );
}

// Should: round-trip the transport write methods against a live node —
// streamed file creation, content replacement (new blob), and delete,
// each strictly visible on return.
#[tokio::test]
async fn transport_write_methods_roundtrip() {
    let node = boot_node().await;
    let (api_key, _jwt) = provision(&node).await;
    let transport = HttpTransport::new(&node.base(), &api_key).unwrap();

    let folder = transport
        .create_folder(ItemId::Root, "Writes".to_string())
        .await
        .expect("create folder")
        .item
        .unwrap();

    let content = b"streamed up".to_vec();
    let source: hopnet_mount::transport::ByteSource =
        Box::pin(tokio_stream::once(Ok(bytes::Bytes::from(content.clone()))));
    let created = transport
        .create_file(
            folder.id.clone(),
            "s7.txt".to_string(),
            content.len() as u64,
            source,
        )
        .await
        .expect("create file")
        .item
        .unwrap();
    let blob_v1 = created.blob.clone().expect("blob");
    assert_eq!(
        transport
            .read_blob(blob_v1.clone(), 0, content.len() as u64)
            .await
            .unwrap(),
        content
    );

    let v2 = b"replaced content entirely".to_vec();
    let source: hopnet_mount::transport::ByteSource =
        Box::pin(tokio_stream::once(Ok(bytes::Bytes::from(v2.clone()))));
    let ItemId::Inode(inode_uuid) = created.id.clone() else {
        panic!()
    };
    let updated = transport
        .update_content(inode_uuid.clone(), v2.len() as u64, source)
        .await
        .expect("update content")
        .item
        .unwrap();
    let blob_v2 = updated.blob.clone().unwrap();
    assert_ne!(blob_v2, blob_v1, "content update mints a new blob");
    assert_eq!(
        transport
            .read_blob(blob_v2, 0, v2.len() as u64)
            .await
            .unwrap(),
        v2
    );

    transport.delete(inode_uuid, false).await.expect("delete");
    assert!(
        transport
            .lookup(folder.id, "s7.txt".to_string())
            .await
            .unwrap()
            .is_none(),
        "deleted immediately"
    );
}

// Impact: the node parses /create's multipart as a stream, so `parent_id`
// must reach it before the part that names the new item. Every other
// folder-creating test builds its tree one level deep, leaving
// create_folder's non-root-parent arm — the only place that ordering can
// go wrong — unexecuted. Anything that walks a tree (rsync, a file
// manager, tar -x) hits it on the first subdirectory.
// Should: create a folder under a non-root parent and resolve it there.
// Should not: leave the nested folder at the root.
#[tokio::test]
async fn create_folder_nests_under_a_non_root_parent() {
    let node = boot_node().await;
    let (api_key, _jwt) = provision(&node).await;
    let transport = HttpTransport::new(&node.base(), &api_key).unwrap();

    let parent = transport
        .create_folder(ItemId::Root, "Parent".to_string())
        .await
        .expect("create parent folder")
        .item
        .unwrap();

    let child = transport
        .create_folder(parent.id.clone(), "Child".to_string())
        .await
        .expect("create folder under a non-root parent")
        .item
        .unwrap();

    assert_eq!(child.parent, parent.id, "nested folder carries its parent");
    assert!(
        transport
            .lookup(parent.id.clone(), "Child".to_string())
            .await
            .unwrap()
            .is_some(),
        "nested folder resolvable under its parent"
    );
    assert!(
        transport
            .lookup(ItemId::Root, "Child".to_string())
            .await
            .unwrap()
            .is_none(),
        "nested folder must not land at the root"
    );
}

// Should: expose a live node's tree through a real kernel mount — ls and
// stat via std::fs observe the seeded namespaces with sane metadata — and
// reflect a REMOTE content modification in stat within seconds (the
// inval_inode path busting the kernel's 60s attr cache), not after TTL.
// (Closes S1's smoke-test gap; #[ignore] because it needs /dev/fuse.)
// Multi-thread flavor matches the production daemon runtime — kernel
// notify writes and FUSE replies must be able to progress concurrently.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires /dev/fuse and a built hopnet binary"]
async fn fuse_mount_smoke_against_live_node() {
    use hopnet_mount::attrs::DEFAULT_TTL;
    use hopnet_mount::fuse::HopFs;
    use hopnet_mount::vfs::MountCore;
    use std::sync::Arc;

    let node = boot_node().await;
    let (api_key, jwt) = provision(&node).await;
    let transport = Arc::new(HttpTransport::new(&node.base(), &api_key).unwrap());

    seed_file(
        &node,
        &jwt,
        &transport,
        "/Docs",
        "hello.txt",
        b"mount smoke",
    )
    .await;

    let cache_dir = tempfile::tempdir().unwrap();
    let cache = Arc::new(
        hopnet_mount::cache::CacheManager::new(
            hopnet_mount::cache::CacheConfig {
                root: cache_dir.path().join("content"),
                segment_size: hopnet_mount::cache::DEFAULT_SEGMENT_SIZE,
                policy: hopnet_mount::cache::EvictionPolicy::MaxBytes { bytes: 1 << 30 },
                max_open_files: hopnet_mount::cache::DEFAULT_MAX_OPEN_FILES,
                max_blobs: hopnet_mount::cache::DEFAULT_MAX_BLOBS,
            },
            transport.clone() as Arc<dyn NodeTransport>,
        )
        .unwrap(),
    );
    let staging =
        Arc::new(hopnet_mount::staging::Staging::new(cache_dir.path().join("staging")).unwrap());
    let core = Arc::new(
        MountCore::new(transport.clone(), DEFAULT_TTL)
            .with_cache(cache)
            .with_staging(staging),
    );
    // Passthrough allowed: unprivileged runs exercise the EPERM-disarm
    // fallback implicitly; the privileged smoke proves the fast path.
    let fs = HopFs::new(core.clone(), tokio::runtime::Handle::current(), true);
    let mountpoint = tempfile::tempdir().unwrap();
    let mut config = fuser::Config::default();
    config.mount_options = vec![fuser::MountOption::FSName("hopnet-test".to_string())];
    let session = fuser::spawn_mount(fs, mountpoint.path(), &config).unwrap();

    // S4: watch loop with the real kernel invalidator.
    let invalidator = Arc::new(hopnet_mount::fuse::FuserInvalidator(session.notifier()));
    let watcher = tokio::spawn(
        hopnet_mount::watch::Watcher::new(
            core,
            transport.clone() as Arc<dyn NodeTransport>,
            invalidator,
        )
        .run(),
    );

    // std::fs is blocking; keep it off the runtime threads the FUSE
    // callbacks need.
    let dir = mountpoint.path().to_path_buf();
    let observed = tokio::task::spawn_blocking({
        let dir = dir.clone();
        move || {
            let names: Vec<String> = std::fs::read_dir(&dir)
                .unwrap()
                .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                .collect();
            let meta = std::fs::metadata(dir.join("Docs/hello.txt")).unwrap();
            (names, meta.len(), meta.is_file())
        }
    })
    .await
    .unwrap();

    assert_eq!(observed.0, vec!["Docs".to_string()]);
    assert_eq!(observed.1, 11);
    assert!(observed.2);

    // The stat above put hello.txt's attrs in the KERNEL cache (60s TTL).
    // Modify content remotely; the poke → inval_inode path must make stat
    // reflect the new size within seconds, not after the TTL.
    let docs = transport
        .lookup(ItemId::Root, "Docs".to_string())
        .await
        .unwrap()
        .unwrap();
    let file = transport
        .lookup(docs.id.clone(), "hello.txt".to_string())
        .await
        .unwrap()
        .unwrap();
    let ItemId::Inode(inode_uuid) = &file.id else {
        panic!("file id")
    };
    let new_content = b"mount smoke, now considerably longer".to_vec();
    let part = reqwest::multipart::Part::bytes(new_content.clone()).file_name("hello.txt");
    let form = reqwest::multipart::Form::new()
        .text("inode_id", inode_uuid.to_string())
        .part(format!("file_{}", new_content.len()), part);
    let status = reqwest::Client::new()
        .patch(format!("{}/api/files", node.base()))
        .bearer_auth(&jwt)
        .multipart(form)
        .send()
        .await
        .expect("patch")
        .status();
    assert!(status.is_success(), "content patch failed: {status}");

    let target = new_content.len() as u64;
    let fresh = tokio::task::spawn_blocking(move || {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let len = std::fs::metadata(dir.join("Docs/hello.txt")).unwrap().len();
            if len == target {
                return true;
            }
            if std::time::Instant::now() > deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(250));
        }
    })
    .await
    .unwrap();
    assert!(
        fresh,
        "stat must reflect remote modify within 10s (kernel TTL is 60s) — inval_inode failed"
    );

    // S5: content reads through the kernel — whole file and a mid-file
    // slice must match what the node stores (real RS reconstruction).
    let file_path = mountpoint.path().join("Docs/hello.txt");
    let (whole, slice, held_content) = tokio::task::spawn_blocking({
        let file_path = file_path.clone();
        let expected = new_content.clone();
        move || {
            use std::io::{Read, Seek, SeekFrom};
            let whole = std::fs::read(&file_path).unwrap();

            let mut f = std::fs::File::open(&file_path).unwrap();
            f.seek(SeekFrom::Start(6)).unwrap();
            let mut slice = vec![0u8; 5];
            f.read_exact(&mut slice).unwrap();

            // Snapshot-at-open proof: hold this fd across a remote
            // replace; it must keep serving the CURRENT (second) version.
            let mut held = std::fs::File::open(&file_path).unwrap();
            // Touch it so the open definitely reached the daemon.
            let mut first = [0u8; 1];
            held.read_exact(&mut first).unwrap();
            assert_eq!(first[0], expected[0]);
            (whole, slice, held)
        }
    })
    .await
    .unwrap();
    assert_eq!(whole, new_content);
    assert_eq!(slice, &new_content[6..11]);

    // Remote replace with a third version.
    let third = b"THIRD VERSION".to_vec();
    let part = reqwest::multipart::Part::bytes(third.clone()).file_name("hello.txt");
    let form = reqwest::multipart::Form::new()
        .text("inode_id", inode_uuid.to_string())
        .part(format!("file_{}", third.len()), part);
    assert!(reqwest::Client::new()
        .patch(format!("{}/api/files", node.base()))
        .bearer_auth(&jwt)
        .multipart(form)
        .send()
        .await
        .unwrap()
        .status()
        .is_success());

    let expected_second = new_content.clone();
    let third_clone = third.clone();
    let snapshot_ok = tokio::task::spawn_blocking(move || {
        use std::io::{Read, Seek, SeekFrom};
        let mut held = held_content;
        // Wait for the fresh-open path to see the third version.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let fresh = std::fs::read(&file_path).unwrap();
            if fresh == third_clone {
                break;
            }
            if std::time::Instant::now() > deadline {
                return Err(format!("fresh open never saw third version, got {fresh:?}"));
            }
            std::thread::sleep(Duration::from_millis(250));
        }
        // The held fd must read a CONSISTENT version — either its
        // daemon-layer snapshot (second) or, via the shared per-inode
        // page cache, the third; never a torn mix. (Per-fd isolation is
        // deliberately not promised — see OpenFile's scope note.)
        held.seek(SeekFrom::Start(0)).unwrap();
        let mut observed = Vec::new();
        held.read_to_end(&mut observed).unwrap();
        if observed != expected_second && observed != third_clone {
            return Err(format!("held fd tore across versions: {observed:?}"));
        }
        Ok(())
    })
    .await
    .unwrap();
    snapshot_ok.expect("held fd version consistency");

    eprintln!("SMOKE: S7 section start");
    // ---- S7: kernel-level writes ----
    let root = mountpoint.path().to_path_buf();

    // mkdir + write + close (write-back tier).
    tokio::task::spawn_blocking({
        let root = root.clone();
        move || {
            std::fs::create_dir(root.join("Kernel")).unwrap();
            std::fs::write(root.join("Kernel/note.txt"), b"written through the kernel").unwrap();
        }
    })
    .await
    .unwrap();

    eprintln!("SMOKE: write+close done");
    // Prove the background upload landed by reading back through the
    // TRANSPORT (the page cache would satisfy a mount read trivially).
    let kernel_dir = transport
        .lookup(ItemId::Root, "Kernel".to_string())
        .await
        .unwrap()
        .expect("mkdir strict");
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let uploaded = loop {
        if let Some(item) = transport
            .lookup(kernel_dir.id.clone(), "note.txt".to_string())
            .await
            .unwrap()
        {
            if let Some(blob) = item.blob.clone() {
                let bytes = transport.read_blob(blob, 0, 64).await.unwrap();
                if bytes == b"written through the kernel" {
                    break true;
                }
            }
        }
        if std::time::Instant::now() > deadline {
            break false;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    assert!(uploaded, "close-tier upload must land on the node");

    eprintln!("SMOKE: close-tier upload verified");
    // fsync tier: sync_all returns only after decided upload.
    tokio::task::spawn_blocking({
        let root = root.clone();
        move || {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .write(true)
                .open(root.join("Kernel/note.txt"))
                .unwrap();
            f.write_all(b"FSYNCED DATA").unwrap();
            f.sync_all().unwrap();
        }
    })
    .await
    .unwrap();
    eprintln!("SMOKE: fsync returned");
    // Immediately (no polling) visible via the transport — the strict tier.
    let item = transport
        .lookup(kernel_dir.id.clone(), "note.txt".to_string())
        .await
        .unwrap()
        .unwrap();
    let bytes = transport
        .read_blob(item.blob.clone().unwrap(), 0, 64)
        .await
        .unwrap();
    assert_eq!(
        bytes, b"FSYNCED DATAugh the kernel",
        "fsync must have uploaded the copy-up-merged content strictly"
    );

    eprintln!("SMOKE: fsync verified");
    // rename + rm, strict through the kernel.
    tokio::task::spawn_blocking({
        let root = root.clone();
        move || {
            eprintln!("SMOKE: renaming");
            std::fs::rename(
                root.join("Kernel/note.txt"),
                root.join("Kernel/renamed.txt"),
            )
            .unwrap();
            eprintln!("SMOKE: rename done");
            assert!(root.join("Kernel/renamed.txt").exists());
            assert!(!root.join("Kernel/note.txt").exists());

            // POSIX replace (issue #62): rename over an occupied name —
            // the exact write-temp-then-rename shape git and every
            // atomic-save editor use. fsync first so the content is
            // strictly uploaded before the read-back.
            {
                use std::io::Write;
                let mut f = std::fs::File::create(root.join("Kernel/replacer.txt")).unwrap();
                f.write_all(b"REPLACER").unwrap();
                f.sync_all().unwrap();
            }
            std::fs::rename(
                root.join("Kernel/replacer.txt"),
                root.join("Kernel/renamed.txt"),
            )
            .expect("rename must replace an occupied destination");
            eprintln!("SMOKE: replace-rename done");
            assert_eq!(
                std::fs::read(root.join("Kernel/renamed.txt")).unwrap(),
                b"REPLACER",
                "the destination must carry the source's bytes"
            );
            assert!(!root.join("Kernel/replacer.txt").exists());

            // RENAME_NOREPLACE must still refuse with EEXIST.
            std::fs::write(root.join("Kernel/noreplace.txt"), b"NR").unwrap();
            let src = std::ffi::CString::new(
                root.join("Kernel/noreplace.txt")
                    .into_os_string()
                    .into_encoded_bytes(),
            )
            .unwrap();
            let dst = std::ffi::CString::new(
                root.join("Kernel/renamed.txt")
                    .into_os_string()
                    .into_encoded_bytes(),
            )
            .unwrap();
            let rc = unsafe {
                libc::renameat2(
                    libc::AT_FDCWD,
                    src.as_ptr(),
                    libc::AT_FDCWD,
                    dst.as_ptr(),
                    libc::RENAME_NOREPLACE,
                )
            };
            assert_eq!(rc, -1, "NOREPLACE onto an occupied name must fail");
            assert_eq!(
                std::io::Error::last_os_error().raw_os_error(),
                Some(libc::EEXIST),
                "and the errno must be EEXIST"
            );
            eprintln!("SMOKE: NOREPLACE verified");
            std::fs::remove_file(root.join("Kernel/noreplace.txt")).unwrap();

            std::fs::remove_file(root.join("Kernel/renamed.txt")).unwrap();
            eprintln!("SMOKE: unlink done");
            std::fs::remove_dir(root.join("Kernel")).unwrap();
            eprintln!("SMOKE: rmdir done");
            assert!(!root.join("Kernel").exists());
        }
    })
    .await
    .unwrap();
    assert!(
        transport
            .lookup(ItemId::Root, "Kernel".to_string())
            .await
            .unwrap()
            .is_none(),
        "rmdir strict on the node too"
    );

    // The field failure from issue #62, verbatim: git on the mount. Every
    // `git config` write after the first renames config.lock over config;
    // before the fix this left a 36-byte config, no HEAD, and "not a git
    // repository".
    eprintln!("SMOKE: git init");
    tokio::task::spawn_blocking({
        let root = root.clone();
        move || {
            let repo = root.join("Repo");
            std::fs::create_dir(&repo).unwrap();
            // cwd stays OFF the mount: watch-driven entry invalidation
            // drops kernel dentries, and a process whose cwd dentry is
            // dropped gets getcwd() = ENOENT (FUSE has no export
            // support to reconnect it). Absolute GIT_DIR/GIT_WORK_TREE
            // keep every git write — config.lock renamed over config —
            // on the mount, which is what this smoke is for.
            let git = |args: &[&str]| {
                std::process::Command::new("git")
                    .current_dir("/")
                    .env("GIT_DIR", repo.join(".git"))
                    .env("GIT_WORK_TREE", &repo)
                    .args(args)
                    .output()
                    .expect("spawn git")
            };
            let out = git(&["init"]);
            assert!(
                out.status.success(),
                "git init: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let head = std::fs::read_to_string(repo.join(".git/HEAD")).unwrap();
            assert!(
                head.starts_with("ref:"),
                "HEAD must be a symref, got {head:?}"
            );
            // Two writes: the second renames config.lock over config —
            // the deterministic-EEXIST path this fix exists for.
            let out = git(&["config", "user.name", "hopnet-smoke"]);
            assert!(
                out.status.success(),
                "git config write: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let out = git(&["config", "user.email", "smoke@hopnet.test"]);
            assert!(
                out.status.success(),
                "second git config write (rename over existing): {}",
                String::from_utf8_lossy(&out.stderr)
            );
            // Round-trip with a short grace window for the close-tier
            // upload to land.
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            loop {
                let out = git(&["config", "user.name"]);
                if out.status.success()
                    && String::from_utf8_lossy(&out.stdout).trim() == "hopnet-smoke"
                {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "config must round-trip, last: {:?}",
                    String::from_utf8_lossy(&out.stdout)
                );
                std::thread::sleep(Duration::from_millis(250));
            }
            let out = git(&["status", "--porcelain"]);
            assert!(
                out.status.success(),
                "git status must recognize the repository: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
    })
    .await
    .unwrap();
    eprintln!("SMOKE: git verified");

    watcher.abort();
    drop(session);
}

// Impact: statfs is the surface `df` and every file manager reads; the
// numbers must come from the mesh capacity definitions and the route
// must be closed to the unauthenticated and to unversioned clients.
// Should: return capacity numbers through the transport with a valid
// device token.
// Should: account placed user bytes into `used` once a file is durable,
// rather than reporting the empty-mesh zero forever.
// Should not: answer statfs without a client version header (426, the
// RFC-023 gate, before auth) or without a device token (401, after the
// gate passes).
#[tokio::test]
async fn statfs_route_is_authed_and_shaped() {
    let node = boot_node().await;
    let (api_key, jwt) = provision(&node).await;

    let transport = HttpTransport::new(&node.base(), &api_key).unwrap();
    let info = transport.statfs().await.expect("statfs over transport");
    assert_eq!(info.used_bytes, 0, "fresh node has no placed user data");

    // `used` must track real placement, not stay at the empty-mesh zero.
    // Zero is also what a failed capacity computation degrades to
    // (`unwrap_or_default` on the curve), so a test that only ever sees an
    // empty mesh cannot tell a working statfs from a broken one.
    const SEEDED: &[u8] = b"statfs accounts placed bytes";
    seed_file(&node, &jwt, &transport, "/Statfs", "statfs.txt", SEEDED).await;

    let mut used = 0;
    for _ in 0..50 {
        used = transport
            .statfs()
            .await
            .expect("statfs after seed")
            .used_bytes;
        if used > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(
        used,
        SEEDED.len() as u64,
        "placed block must land in `used` at tolerance >= 0"
    );

    // `total` stays zero here and that is correct, not a gap: it is
    // `capacity_at_tolerance(curve, STATFS_MIN_TOLERANCE)` with a floor of
    // 2, and a one-node mesh tolerates zero failures — so the curve's x=0
    // point is already below the floor. A non-zero total needs >= 3 nodes,
    // which this single-process harness cannot boot; that assertion belongs
    // to an orchestrator mesh test.
    let after = transport.statfs().await.expect("statfs after seed");
    assert_eq!(
        after.total_bytes, 0,
        "one-node mesh is below the tolerance floor, so capacity is zero"
    );

    let statfs_url = format!("{}/api/integrations/mount/statfs", node.base());
    let unversioned = reqwest::Client::new()
        .get(&statfs_url)
        .send()
        .await
        .expect("unversioned statfs request");
    assert_eq!(
        unversioned.status().as_u16(),
        426,
        "statfs must version-gate before anything else"
    );
    let body: serde_json::Value = unversioned.json().await.expect("426 body is JSON");
    assert_eq!(body["surface"], "/api/integrations/mount/statfs");
    assert!(body["min_client"].as_u64().is_some());
    assert!(body["node_version"].as_u64().is_some());

    let unauthed = reqwest::Client::new()
        .get(&statfs_url)
        .header(
            hopnet_common::compat::CLIENT_VERSION_HEADER,
            hopnet_mount::version_code(),
        )
        .send()
        .await
        .expect("versioned but unauthenticated statfs request");
    assert_eq!(
        unauthed.status(),
        reqwest::StatusCode::UNAUTHORIZED,
        "statfs must still sit behind device-token auth"
    );
}

// Impact: the only proof the S9 fast path is real — kernel-served reads
// with the daemon silent. Everything below the kernel boundary is
// covered by the unit layer; this is the boundary.
// Should: serve identical bytes through a passthrough reopen with ZERO
// daemon read calls (privileged runs).
// Should: fall back to daemon-mediated reads with correct bytes when
// unprivileged (EPERM disarm), rather than erroring.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires /dev/fuse and a built hopnet binary; passthrough proof additionally needs CAP_SYS_ADMIN (sudo -E)"]
async fn passthrough_smoke_against_live_node() {
    use hopnet_mount::attrs::DEFAULT_TTL;
    use hopnet_mount::fuse::HopFs;
    use hopnet_mount::vfs::MountCore;
    use std::io::Read;
    use std::sync::Arc;

    let privileged = std::process::Command::new("id")
        .arg("-u")
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim() == "0")
        .unwrap_or(false);

    let node = boot_node().await;
    let (api_key, jwt) = provision(&node).await;
    let transport = Arc::new(HttpTransport::new(&node.base(), &api_key).unwrap());

    // 12 MB across three 4 MB cache segments — multi-segment
    // completeness without a 40 MB+ upload. (Cache segment size is a
    // daemon-side choice, independent of the node's chunking.)
    const SEGMENT: u64 = 4 * 1024 * 1024;
    let content: Vec<u8> = (0..3 * SEGMENT).map(|i| (i % 251) as u8).collect();
    let item = seed_file(&node, &jwt, &transport, "/Big", "movie.bin", &content).await;
    assert!(matches!(item.kind, ItemKind::File { size } if size == content.len() as u64));

    let cache_dir = tempfile::tempdir().unwrap();
    let cache = Arc::new(
        hopnet_mount::cache::CacheManager::new(
            hopnet_mount::cache::CacheConfig {
                root: cache_dir.path().join("content"),
                segment_size: SEGMENT,
                policy: hopnet_mount::cache::EvictionPolicy::MaxBytes { bytes: 1 << 30 },
                max_open_files: hopnet_mount::cache::DEFAULT_MAX_OPEN_FILES,
                max_blobs: hopnet_mount::cache::DEFAULT_MAX_BLOBS,
            },
            transport.clone() as Arc<dyn NodeTransport>,
        )
        .unwrap(),
    );
    let staging =
        Arc::new(hopnet_mount::staging::Staging::new(cache_dir.path().join("staging")).unwrap());
    let core = Arc::new(
        MountCore::new(transport.clone(), DEFAULT_TTL)
            .with_cache(cache)
            .with_staging(staging),
    );
    let fs = HopFs::new(core.clone(), tokio::runtime::Handle::current(), true);
    let mountpoint = tempfile::tempdir().unwrap();
    let mut config = fuser::Config::default();
    config.mount_options = vec![fuser::MountOption::FSName("hopnet-test".to_string())];
    let session = fuser::spawn_mount(fs, mountpoint.path(), &config).unwrap();

    let file_path = mountpoint.path().join("Big").join("movie.bin");

    // Pass A — cold: daemon-mediated hydration (fills all segments).
    let expected = content.clone();
    let path = file_path.clone();
    tokio::task::spawn_blocking(move || {
        let bytes = std::fs::read(&path).expect("cold read");
        assert_eq!(bytes, expected, "cold pass must serve exact bytes");
    })
    .await
    .unwrap();
    let daemon_reads_after_hydrate = core.read_calls();
    assert!(daemon_reads_after_hydrate > 0, "cold pass is daemon-served");

    // Pass B — reopen read-only: passthrough if privileged.
    let expected = content.clone();
    let path = file_path.clone();
    let (bytes_ok, secs) = tokio::task::spawn_blocking(move || {
        let start = std::time::Instant::now();
        let mut file = std::fs::File::open(&path).expect("reopen");
        let mut bytes = Vec::with_capacity(expected.len());
        file.read_to_end(&mut bytes).expect("reread");
        (bytes == expected, start.elapsed().as_secs_f64())
    })
    .await
    .unwrap();
    assert!(bytes_ok, "warm pass must serve exact bytes");
    let mb = content.len() as f64 / (1024.0 * 1024.0);
    eprintln!(
        "PASS B (reopen, passthrough if privileged): {:.0} MB/s",
        mb / secs
    );

    // Pass C — reopen read-write: never passthrough, daemon path on a
    // warm cache. The fair baseline for the pass-B number.
    let before_c = core.read_calls();
    let expected = content.clone();
    let path = file_path.clone();
    let (bytes_ok, secs) = tokio::task::spawn_blocking(move || {
        let start = std::time::Instant::now();
        let mut file = std::fs::File::options()
            .read(true)
            .write(true)
            .open(&path)
            .expect("rw reopen");
        let mut bytes = Vec::with_capacity(expected.len());
        file.read_to_end(&mut bytes).expect("rw read");
        (bytes == expected, start.elapsed().as_secs_f64())
    })
    .await
    .unwrap();
    assert!(bytes_ok, "rw pass must serve exact bytes");
    assert!(
        core.read_calls() > before_c,
        "rw open must stay daemon-mediated"
    );
    eprintln!(
        "PASS C (daemon-mediated, warm cache): {:.0} MB/s",
        mb / secs
    );

    if privileged {
        // The proof: pass B never woke the daemon.
        assert_eq!(
            daemon_reads_after_hydrate, before_c,
            "privileged reopen must be kernel-served (zero daemon reads)"
        );
        eprintln!("PASSTHROUGH PROVEN: 0 daemon reads on the read-only reopen");
    } else {
        assert!(
            before_c > daemon_reads_after_hydrate,
            "unprivileged fallback should read via the daemon"
        );
        eprintln!("SKIP passthrough proof: not root (run with sudo -E for CAP_SYS_ADMIN)");
    }

    drop(session);
}

/// Poll until `name` under the root holds exactly `expected` on the node.
/// On timeout, the error names the last state seen (absent, size, wrong
/// bytes) so a failure says whether content is missing, stale or short.
async fn wait_for_root_content(
    transport: &HttpTransport,
    name: &str,
    expected: &[u8],
    timeout: Duration,
) -> Result<(), String> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut last = String::from("never looked");
    while tokio::time::Instant::now() < deadline {
        match transport.lookup(ItemId::Root, name.to_string()).await {
            Ok(Some(item)) => {
                let ItemKind::File { size } = item.kind else {
                    return Err(format!("{name} is not a file"));
                };
                match item.blob {
                    Some(blob) if size == expected.len() as u64 => {
                        let bytes = transport
                            .read_blob(blob, 0, size)
                            .await
                            .map_err(|e| format!("read {name}: {e}"))?;
                        if bytes == expected {
                            return Ok(());
                        }
                        last = format!("{size} bytes, wrong content");
                    }
                    blob => last = format!("{size} bytes, blob present: {}", blob.is_some()),
                }
            }
            Ok(None) => last = "absent".to_string(),
            Err(e) => last = format!("lookup error: {e}"),
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    Err(format!(
        "{name}: expected {} bytes, last saw {last}",
        expected.len()
    ))
}

// Impact: atomic save (write a temp file, close, rename it into place) is
// how editors, rsync and package managers replace files. close() returns
// before the background upload lands, so the rename races an upload that
// addresses the inode by id; pjdfstest's phase 0 run (issue #75) logged
// uploads giving up with "not found" around renames.
// Should: leave a file renamed straight after close holding the bytes
// written before close.
// Should: leave the destination of a replacing rename (an atomic save over
// an existing file) holding the new bytes, not the old ones or nothing.
// Should: upload a file renamed while still open to its new name once it
// is closed.
// Should not: count any of these renames as a write conflict.
#[tokio::test(flavor = "multi_thread")]
async fn rename_after_close_keeps_the_pending_upload() {
    let node = boot_node().await;
    let (api_key, _jwt) = provision(&node).await;
    let transport = std::sync::Arc::new(HttpTransport::new(&node.base(), &api_key).unwrap());
    let dir = tempfile::tempdir().expect("tempdir");
    let staging = std::sync::Arc::new(
        hopnet_mount::staging::Staging::new(dir.path().join("staging")).expect("staging"),
    );
    let core = std::sync::Arc::new(
        hopnet_mount::vfs::MountCore::new(transport.clone(), Duration::from_secs(1))
            .with_staging(staging),
    );
    let root = hopnet_mount::idmap::ROOT_INO;

    // Large enough that the upload is still in flight when the rename
    // lands; the assertions hold whichever of the two finishes first.
    const CHUNK: usize = 1024 * 1024;
    let payload: Vec<u8> = (0..8 * CHUNK).map(|i| (i % 251) as u8).collect();

    // Plain rename straight after close.
    let (_, fh) = core
        .create(root, "plain.tmp")
        .await
        .expect("create plain.tmp");
    for (i, chunk) in payload.chunks(CHUNK).enumerate() {
        core.write(fh, (i * CHUNK) as u64, chunk)
            .await
            .expect("write plain.tmp");
    }
    core.release(fh);
    core.rename(root, "plain.tmp", root, "plain.txt", true)
        .await
        .expect("rename plain.tmp -> plain.txt");

    // Atomic save over an existing, durable file.
    let (_, fh) = core
        .create(root, "target.txt")
        .await
        .expect("create target.txt");
    core.write(fh, 0, b"old contents")
        .await
        .expect("write target.txt");
    core.fsync(fh).await.expect("fsync target.txt");
    core.release(fh);
    let (_, fh) = core
        .create(root, "target.tmp")
        .await
        .expect("create target.tmp");
    for (i, chunk) in payload.chunks(CHUNK).enumerate() {
        core.write(fh, (i * CHUNK) as u64, chunk)
            .await
            .expect("write target.tmp");
    }
    core.release(fh);
    core.rename(root, "target.tmp", root, "target.txt", true)
        .await
        .expect("rename target.tmp -> target.txt");

    // Rename while still open: the upload can only start after the rename,
    // the ordering the two cases above leave to timing.
    let (_, fh) = core
        .create(root, "open.tmp")
        .await
        .expect("create open.tmp");
    for (i, chunk) in payload.chunks(CHUNK).enumerate() {
        core.write(fh, (i * CHUNK) as u64, chunk)
            .await
            .expect("write open.tmp");
    }
    core.rename(root, "open.tmp", root, "open.txt", true)
        .await
        .expect("rename open.tmp -> open.txt");
    core.release(fh);

    let timeout = Duration::from_secs(60);
    let plain = wait_for_root_content(&transport, "plain.txt", &payload, timeout).await;
    let atomic = wait_for_root_content(&transport, "target.txt", &payload, timeout).await;
    let open = wait_for_root_content(&transport, "open.txt", &payload, timeout).await;
    assert!(
        plain.is_ok() && atomic.is_ok() && open.is_ok(),
        "pending upload lost across rename: plain={plain:?} atomic-save={atomic:?} \
         renamed-while-open={open:?}"
    );
    // A rename bumps the item's height but not its content: whichever
    // ordering ran, no upload may count it as another writer's.
    assert_eq!(core.conflicts(), 0, "a rename is not a content conflict");
}

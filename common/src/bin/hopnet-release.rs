//! Writes and checks a release's core manifest and envelopes (RFC-029
//! §The Release Manifest) with the same types and verifier every node
//! uses. `scripts/publish-release-linux.sh` is its caller.
//!
//!   hopnet-release assemble --version V --rev R --nar-hash H --out DIR [ASSET...]
//!     writes DIR/hopnet-release-vV.json and its .sig, then a .sig beside
//!     each ASSET (static binaries of version V, copied into DIR if they
//!     aren't there already)
//!   hopnet-release verify --version V DIR
//!     verifies DIR the way a node staging V would: the core manifest,
//!     then every static binary present, each with its envelope

use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use hopnet_common::release_feed::manifest::{
    core_manifest_name, envelope_name, static_asset_name, static_asset_target,
    verify_asset_envelope, verify_core, AssetCheck, AssetEnvelope, CoreEnvelope, CoreManifest,
    SigPolicy, STATIC_TARGETS,
};
use sha2::{Digest, Sha256};

type Result<T> = std::result::Result<T, String>;

const USAGE: &str = "usage:
  hopnet-release assemble --version V --rev R --nar-hash H --out DIR [ASSET...]
  hopnet-release verify --version V DIR";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        Some("assemble") => assemble(&args[1..]),
        Some("verify") => verify(&args[1..]),
        _ => Err(USAGE.to_string()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("hopnet-release: {e}");
            ExitCode::FAILURE
        }
    }
}

/// `--flag value` pairs plus positionals, every flag required once.
struct Args {
    flags: Vec<(String, String)>,
    positional: Vec<String>,
}

impl Args {
    fn parse(args: &[String], known: &[&str]) -> Result<Self> {
        let mut flags = Vec::new();
        let mut positional = Vec::new();
        let mut it = args.iter();
        while let Some(arg) = it.next() {
            if let Some(name) = arg.strip_prefix("--") {
                if !known.contains(&name) {
                    return Err(format!("unknown flag --{name}\n{USAGE}"));
                }
                let value = it.next().ok_or(format!("--{name} needs a value"))?;
                flags.push((name.to_string(), value.clone()));
            } else {
                positional.push(arg.clone());
            }
        }
        Ok(Args { flags, positional })
    }

    fn get(&self, name: &str) -> Result<&str> {
        self.flags
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
            .ok_or(format!("--{name} is required\n{USAGE}"))
    }
}

fn read(path: &Path) -> Result<Vec<u8>> {
    fs::read(path).map_err(|e| format!("{}: {e}", path.display()))
}

fn write(path: &Path, bytes: &[u8]) -> Result<()> {
    fs::write(path, bytes).map_err(|e| format!("{}: {e}", path.display()))
}

/// Feed a file through `f` in 1 MiB chunks.
fn stream_file(path: &Path, mut f: impl FnMut(&[u8]) -> Result<()>) -> Result<()> {
    let mut file = fs::File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        if n == 0 {
            return Ok(());
        }
        f(&buf[..n])?;
    }
}

fn assemble(args: &[String]) -> Result<()> {
    let args = Args::parse(args, &["version", "rev", "nar-hash", "out"])?;
    let version = args.get("version")?;
    let out = PathBuf::from(args.get("out")?);
    let core = CoreManifest::new(version, args.get("rev")?, args.get("nar-hash")?)
        .map_err(|e| e.to_string())?;
    // Every name checked before anything is written.
    let assets = args
        .positional
        .iter()
        .map(|asset| {
            let src = Path::new(asset);
            let name = src
                .file_name()
                .and_then(|n| n.to_str())
                .ok_or(format!("{asset}: not a file name"))?;
            if static_asset_target(name, version).is_none() {
                return Err(format!(
                    "{name}: not a static binary of {version} (expected {})",
                    static_asset_name(version, "<target>")
                ));
            }
            Ok((src, name))
        })
        .collect::<Result<Vec<_>>>()?;

    fs::create_dir_all(&out).map_err(|e| format!("{}: {e}", out.display()))?;
    let manifest_name = core_manifest_name(version);
    let manifest = core.to_bytes();
    write(&out.join(&manifest_name), &manifest)?;
    write(
        &out.join(envelope_name(&manifest_name)),
        &CoreEnvelope::unsigned(&manifest).to_bytes(),
    )?;
    println!("{manifest_name}");
    let manifest_sha256: [u8; 32] = Sha256::digest(&manifest).into();

    for (src, name) in assets {
        let dest = out.join(name);
        if fs::canonicalize(src).ok() != fs::canonicalize(&dest).ok() {
            fs::copy(src, &dest).map_err(|e| format!("{}: {e}", src.display()))?;
        }

        let mut hasher = Sha256::new();
        let mut size = 0u64;
        stream_file(&dest, |chunk| {
            hasher.update(chunk);
            size += chunk.len() as u64;
            Ok(())
        })?;
        let envelope = AssetEnvelope::unsigned(&manifest_sha256, &hasher.finalize().into(), size);
        write(&out.join(envelope_name(name)), &envelope.to_bytes())?;
        println!("{name}  {}  {size} bytes", envelope.asset_sha256);
    }
    Ok(())
}

fn verify(args: &[String]) -> Result<()> {
    let args = Args::parse(args, &["version"])?;
    let version = args.get("version")?;
    let [dir] = args.positional.as_slice() else {
        return Err(USAGE.to_string());
    };
    let dir = Path::new(dir);
    let policy = SigPolicy::Unsigned;

    let manifest_name = core_manifest_name(version);
    let core = verify_core(
        &read(&dir.join(&manifest_name))?,
        &read(&dir.join(envelope_name(&manifest_name)))?,
        version,
        policy,
    )
    .map_err(|e| format!("{manifest_name}: {e}"))?;
    println!(
        "{manifest_name}  rev {}  {}  {}",
        core.manifest.rev, core.manifest.nar_hash, core.provenance
    );

    let mut verified = 0;
    for target in STATIC_TARGETS {
        let name = static_asset_name(version, target);
        let (asset, envelope) = (dir.join(&name), dir.join(envelope_name(&name)));
        match (asset.exists(), envelope.exists()) {
            (false, false) => continue,
            (true, false) => return Err(format!("{name}: no envelope")),
            (false, true) => return Err(format!("{name}: envelope without its asset")),
            (true, true) => {}
        }
        let expected = verify_asset_envelope(&core, &read(&envelope)?, policy)
            .map_err(|e| format!("{name}: {e}"))?;
        let mut check = AssetCheck::new(&expected);
        stream_file(&asset, |chunk| {
            check.update(chunk).map_err(|e| format!("{name}: {e}"))
        })?;
        check.finish().map_err(|e| format!("{name}: {e}"))?;
        println!(
            "{name}  {}  {} bytes  {}",
            hex::encode(expected.asset_sha256),
            expected.size,
            expected.provenance
        );
        verified += 1;
    }
    if verified == 0 {
        return Err(format!(
            "{}: no static binaries of {version}",
            dir.display()
        ));
    }
    Ok(())
}

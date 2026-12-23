{
  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    crane = {
      url = "github:ipetkov/crane";
    };
  };

  outputs = { self, nixpkgs, rust-overlay, crane, ... }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" "x86_64-darwin" "aarch64-darwin" ];
      forAllSystems = fn: nixpkgs.lib.genAttrs systems (system:
        fn (import nixpkgs {
          inherit system;
          overlays = [ rust-overlay.overlays.default ];
        })
      );
    in
    {
      packages = forAllSystems (pkgs:
        let
          rustToolchain = pkgs.rust-bin.stable.latest.default;
          craneLib = (crane.mkLib pkgs).overrideToolchain rustToolchain;

          generatedTypes = pkgs.stdenvNoCC.mkDerivation {
            pname = "hopnet-generated-types";
            version = "0.1.0";
            src = pkgs.lib.fileset.toSource {
              root = ./.;
              fileset = pkgs.lib.fileset.unions [
                ./common/src
                ./typeshare.toml
              ];
            };

            nativeBuildInputs = [ pkgs.typeshare ];

            buildPhase = ''
              runHook preBuild
              typeshare \
                --config-file typeshare.toml \
                --lang typescript \
                --output-file types.ts \
                common/src
              runHook postBuild
            '';

            installPhase = ''
              runHook preInstall
              mkdir -p $out
              cp types.ts $out/
              runHook postInstall
            '';
          };

          frontend = pkgs.stdenvNoCC.mkDerivation {
            pname = "hopnet-frontend";
            version = "0.1.0";
            src = ./frontend;

            pnpmDeps = pkgs.fetchPnpmDeps {
              pname = "hopnet-frontend";
              version = "0.1.0";
              src = ./frontend;
              fetcherVersion = 3;
              hash = "sha256-I78+aIBvWVUzVaJVp7zOu1E2phXry0Yx1fyXx9UzQJA=";
            };

            nativeBuildInputs = [ pkgs.nodejs pkgs.pnpm_10 pkgs.pnpmConfigHook ];

            buildPhase = ''
              runHook preBuild
              cp ${generatedTypes}/types.ts src/lib/types.ts
              pnpm build
              runHook postBuild
            '';

            installPhase = ''
              runHook preInstall
              cp -r dist $out
              runHook postInstall
            '';
          };

          # crane shares one dependency-only build across every workspace
          # rebuild. `buildDepsOnly` synthesizes a stub src (Cargo.toml +
          # Cargo.lock only), compiles all third-party crates once, and
          # stashes the resulting target/ in the Nix store keyed on the
          # lockfile. Source-only edits then reuse those artifacts instead
          # of recompiling 400+ crates from scratch — big win on slow CI
          # boxes.
          commonArgs = {
            # RFC-020 S1 introduced include_str!("...sql") frozen-baseline
            # migrations across hopnet-storage/takeout/photos/drive and the
            # top-level migrations/ dir. crane's default filterCargoSources
            # only keeps .rs/.toml/Cargo.lock, so a plain cleanCargoSource
            # strips those .sql files out from under the compile-time
            # include_str! -- widen the filter to also keep .sql.
            src = pkgs.lib.cleanSourceWith {
              src = pkgs.lib.cleanSource ./.;
              filter = path: type:
                craneLib.filterCargoSources path type
                || pkgs.lib.hasSuffix ".sql" (baseNameOf path);
            };
            strictDeps = true;

            cargoExtraArgs = "--features skip-frontend --bin hopnet";

            # iroh fork lives in [patch.crates-io]; crane reads outputHashes
            # from the same place buildRustPackage does.
            cargoVendorDir = craneLib.vendorCargoDeps {
              src = ./.;
              outputHashes = {
                "iroh-0.96.1" = "sha256-DeIK89ULzQzK2Qvkje8oGxU9sN9sIN0GkCys9DXZtCg=";
              };
            };

            nativeBuildInputs = [ pkgs.pkg-config ];

            doCheck = false;
          };

          cargoArtifacts = craneLib.buildDepsOnly commonArgs;

          # The workspace version — the single version authority
          # (RFC-019 S3), read from [workspace.package] via crane. The
          # assert guards crane's silent "0.0.1" placeholder fallback:
          # that value would never win the module's newest-wins sort -V,
          # so flake bumps would quietly stop re-seeding the profile.
          hopnetVersion =
            let v = (craneLib.crateNameFromCargoToml { src = ./.; }).version;
            in assert builtins.match "[0-9]{4}[.][0-9]+[.][0-9]+" v != null; v;

          hopnet = craneLib.buildPackage (commonArgs // {
            inherit cargoArtifacts;
            pname = "hopnet";
            # Other derivations' hardcoded versions are store-path
            # cosmetic only.
            version = hopnetVersion;

            preBuild = ''
              mkdir -p frontend/dist
              cp -r ${frontend}/* frontend/dist/
            '';

            meta.mainProgram = "hopnet";
          });

          # RFC-029 S2: the linux-artifact provider's release asset, a
          # fully static musl `hopnet` per architecture. Cross built from
          # any Linux host (either target from either arch), so one flake
          # output serves the laptop now and CI later; the entry point is
          # scripts/build-static.sh. No C library beyond what crates
          # bundle (SQLite, ring, jemalloc) since S1 dropped OpenSSL.
          mkStatic = { target, crossPkgs }:
            let
              envTarget = builtins.replaceStrings [ "-" ] [ "_" ] target;
              cc = crossPkgs.stdenv.cc;
              tool = name: "${cc}/bin/${cc.targetPrefix}${name}";
              staticCrane = (crane.mkLib pkgs).overrideToolchain
                (rustToolchain.override { targets = [ target ]; });
              staticArgs = commonArgs // {
                CARGO_BUILD_TARGET = target;
                "CARGO_TARGET_${pkgs.lib.toUpper envTarget}_LINKER" = tool "cc";
                "CC_${envTarget}" = tool "cc";
                "CXX_${envTarget}" = tool "c++";
                "AR_${envTarget}" = tool "ar";
              } // pkgs.lib.optionalAttrs (pkgs.lib.hasPrefix "aarch64" target) {
                # A cross-compiled jemalloc can't probe the page size and
                # assumes 4K, which aborts on 16K (Apple silicon VMs) and
                # 64K kernels. 64K pages run on all three.
                JEMALLOC_SYS_WITH_LG_PAGE = "16";
              };
            in
            staticCrane.buildPackage (staticArgs // {
              cargoArtifacts = staticCrane.buildDepsOnly staticArgs;
              pname = "hopnet-static-${builtins.head (builtins.split "-" target)}";
              version = hopnetVersion;

              preBuild = ''
                mkdir -p frontend/dist
                cp -r ${frontend}/* frontend/dist/
              '';

              # The release asset every node downloads: strip it with the
              # target's strip (the fixup phase's is the build host's).
              dontStrip = true;
              postInstall = ''
                ${tool "strip"} $out/bin/hopnet
              '';

              passthru = { inherit target; };
              meta.mainProgram = "hopnet";
            });

          hopnet-static-x86_64 = mkStatic {
            target = "x86_64-unknown-linux-musl";
            crossPkgs = pkgs.pkgsCross.musl64;
          };
          # RFC-029 S8: the same static binary as the "next release", so
          # the orchestrator's launcher scenarios cross into genuinely
          # different bytes (the upgrade VM test's hopnet-next recipe).
          nextVersion = import ./nix/next-version.nix;
          hopnet-static-x86_64-next = hopnet-static-x86_64.overrideAttrs (old: {
            version = nextVersion;
            # Same source, version patched below: deliberate.
            __intentionallyOverridingVersion = true;
            postPatch = (old.postPatch or "") + ''
              sed -i 's/^version = "${old.version}"$/version = "${nextVersion}"/' Cargo.toml
              grep -q '^version = "${nextVersion}"$' Cargo.toml
            '';
          });

          # RFC-029 S7: what operators run. Built from the static release
          # artifact itself, so the seed's bytes are the ones its envelope
          # names; nothing else inside (no shell, no CA bundle, no libc).
          # The launcher seeds /data on first start and runs the profile.
          mkReleaseImage = static: pkgs.dockerTools.buildLayeredImage {
            name = "hopnet";
            tag = static.version;
            # The binary's architecture, not the build host's: an aarch64
            # image is cross-built from x86_64 like its binary.
            architecture =
              if pkgs.lib.hasPrefix "aarch64" static.passthru.target then "arm64" else "amd64";
            extraCommands = ''
              mkdir -p bin
              cp ${static}/bin/hopnet bin/hopnet
              # jemalloc's heap profile dump writes a temp file here.
              mkdir -m 1777 tmp
            '';
            config = {
              Entrypoint = [ "/bin/hopnet" "launch" ];
              Env = [
                "HOPNET_UPGRADE_PROVIDER=linux-artifact"
                "HOPNET_LAUNCH_ROOT=/data"
                "XDG_DATA_HOME=/data"
                "XDG_CACHE_HOME=/data/.cache"
              ];
              ExposedPorts."34632/tcp" = { };
              Volumes."/data" = { };
              # Durations in nanoseconds (Docker's image config). A parked
              # node answers, so it reads healthy (RFC-029 §hopnet health).
              Healthcheck = {
                Test = [ "CMD" "/bin/hopnet" "health" ];
                Interval = 30000000000;
                Timeout = 10000000000;
                StartPeriod = 120000000000;
                Retries = 3;
              };
            };
          };
          releaseImage-x86_64 = mkReleaseImage hopnet-static-x86_64;
          releaseImage-x86_64-next = mkReleaseImage hopnet-static-x86_64-next;
          hopnet-static-aarch64 = mkStatic {
            target = "aarch64-unknown-linux-musl";
            crossPkgs = pkgs.pkgsCross.aarch64-multiplatform-musl;
          };
          releaseImage-aarch64 = mkReleaseImage hopnet-static-aarch64;

          # Linux-only FUSE daemon (RFC-018). Its own deps-only artifact:
          # commonArgs hardcodes `--bin hopnet`, so the shared artifact
          # set never compiled fuser and friends. Shares the vendor dir —
          # the [patch.crates-io] iroh fork applies workspace-wide.
          mountArgs = commonArgs // {
            cargoExtraArgs = "-p hopnet-mount";
            buildInputs = [ pkgs.fuse3 ];
          };

          hopnet-mount = craneLib.buildPackage (mountArgs // {
            cargoArtifacts = craneLib.buildDepsOnly mountArgs;
            pname = "hopnet-mount";
            # Clients share the workspace identity token (RFC-023 S1).
            version = hopnetVersion;
            meta.mainProgram = "hopnet-mount";
          });

          # Self-hosted iroh relay, built from the SAME fork/rev the nodes
          # link against (relay protocol compatibility). Ships inside the
          # docker image; the orchestrator runs one per mesh with
          # `iroh-relay --dev` (plain HTTP, no TLS) and points nodes at it
          # via HOPNET_RELAY_URL — removing the n0 public relay/DNS
          # dependency from all mesh tests.
          iroh-relay = craneLib.buildPackage {
            pname = "iroh-relay";
            version = "0.98.2";
            src = pkgs.fetchFromGitHub {
              owner = "classic-ally";
              repo = "iroh";
              rev = "d97650851c16d002c6b8cb87e64b9b906889171c";
              hash = "sha256-DeIK89ULzQzK2Qvkje8oGxU9sN9sIN0GkCys9DXZtCg=";
            };
            strictDeps = true;
            cargoExtraArgs = "-p iroh-relay --features server --bin iroh-relay";
            # The iroh repo ships a .cargo/config.toml pinning cross linkers
            # (aarch64-linux-gnu-gcc) that don't exist on a native builder.
            postPatch = ''
              rm -f .cargo/config.toml .cargo/config
            '';
            nativeBuildInputs = [ pkgs.pkg-config ];
            buildInputs = [ pkgs.openssl ];
            doCheck = false;
          };

          # The photo-viewer SPA. Needs BOTH its own sources and HopNet's
          # frontend/src/lib in the tree: the vite `$ui` alias resolves
          # ../../../frontend/src/lib (zero-copy primitive reuse), so the
          # source root spans the repo, and we build from the viewer subdir.
          viewer-frontend = pkgs.stdenvNoCC.mkDerivation {
            pname = "ingress-viewer-frontend";
            version = "0.1.0";
            src = pkgs.lib.fileset.toSource {
              root = ./.;
              fileset = pkgs.lib.fileset.unions [
                ./frontend/src/lib
                ./frontend/uno.config.ts
                (pkgs.lib.fileset.difference
                  ./crates/ingress-server/frontend
                  (pkgs.lib.fileset.unions [
                    (pkgs.lib.fileset.maybeMissing ./crates/ingress-server/frontend/node_modules)
                    (pkgs.lib.fileset.maybeMissing ./crates/ingress-server/frontend/dist)
                    (pkgs.lib.fileset.maybeMissing ./crates/ingress-server/frontend/storybook-static)
                  ]))
              ];
            };
            sourceRoot = "source/crates/ingress-server/frontend";

            pnpmDeps = pkgs.fetchPnpmDeps rec {
              pname = "ingress-viewer-frontend";
              version = "0.1.0";
              src = ./crates/ingress-server/frontend;
              # pnpm >= 10.34 (nixpkgs 26.11) keeps its store index in SQLite;
              # fetcherVersion 3's tarball normalization breaks it (offline
              # install then fails ERR_PNPM_NO_OFFLINE_TARBALL) and 4 doesn't
              # exist on older nixpkgs — so gate on the pnpm that will run.
              fetcherVersion =
                if builtins.compareVersions pkgs.pnpm_10.version "10.34" >= 0 then 4 else 3;
              # fetcherVersion 3's tarball normalization is platform-independent
              # (verified: aarch64-darwin and x86_64-linux produce the same
              # hash under pnpm 10.30). Keyed on fetcherVersion because v4
              # output differs. NOTE: as of nixpkgs e73de5b (26.11 unstable),
              # pnpm 10.34 + fetcherVersion 4 offline install is broken
              # (ERR_PNPM_NO_OFFLINE_TARBALL with a complete store) — build
              # this package with a nixpkgs whose pnpm_10 is < 10.34.
              hash =
                {
                  "3" = "sha256-1k12pSoM6rgaNXhl6rUT7X5h3oTNiQuqeFMZx6UdOZU=";
                  # STALE: not recomputed after the fontsource dep change (needs
                  # pnpm >= 10.34 to produce, and that path is broken per above).
                  "4" = "sha256-rVTjvm5YduXQov0pB3biMh8plNtz7OylJ7rTg77CEug=";
                }.${toString fetcherVersion} or pkgs.lib.fakeHash;
            };

            nativeBuildInputs = [ pkgs.nodejs pkgs.pnpm_10 pkgs.pnpmConfigHook ];

            # pnpm 10.34+ re-verifies the minimumReleaseAge supply-chain
            # policy at install time; offline (in the sandbox) there is no
            # registry metadata, so verification rejects entries and surfaces
            # as ERR_PNPM_NO_OFFLINE_TARBALL. The online fetchPnpmDeps step
            # already enforced the policy — trust its result here.
            # (pnpmConfigHook only does this for pnpm >= 11.)
            prePnpmInstall = ''
              export pnpm_config_trust_lockfile=true
              pnpm config set minimum-release-age 0
            '';

            buildPhase = ''
              runHook preBuild
              # The re-exported repo-root frontend/uno.config.ts resolves its
              # @unocss/* imports from ITS directory; give it this package's
              # node_modules (the presets are declared in our package.json).
              chmod u+w ../../../frontend
              ln -s "$PWD/node_modules" ../../../frontend/node_modules
              pnpm build
              runHook postBuild
            '';

            installPhase = ''
              runHook preInstall
              cp -r dist $out
              runHook postInstall
            '';
          };

          # The photo-viewer backend. Lives in the standalone `crates/`
          # workspace (own Cargo.lock, no iroh patch). Built with
          # buildRustPackage rather than crane so `cargo build -p
          # ingress-server` naturally skips the sibling ingress-ffi (whose
          # UniFFI build.rs would trip crane's deps-only dummy build). Needs
          # C libs for the Renderer: libheif (HEIC, via pkg-config) and
          # ffmpeg 7 (video posters, via bindgen — ffmpeg 8 dropped avfft.h).
          rustPlatform = pkgs.makeRustPlatform {
            cargo = rustToolchain;
            rustc = rustToolchain;
          };
          ingress-server = rustPlatform.buildRustPackage {
            pname = "ingress-server";
            version = "0.1.0";
            src = craneLib.cleanCargoSource ./crates;
            cargoLock.lockFile = ./crates/Cargo.lock;
            cargoBuildFlags = [ "-p" "ingress-server" ];
            doCheck = false;
            nativeBuildInputs = [ pkgs.pkg-config pkgs.rustPlatform.bindgenHook ];
            buildInputs = [ pkgs.libheif pkgs.ffmpeg_7 ];
            BINDGEN_EXTRA_CLANG_ARGS = "-I${pkgs.ffmpeg_7.dev}/include";
            # include_dir! bakes the SPA into the binary at compile time;
            # cleanCargoSource strips frontend/, so restore the built dist.
            preBuild = ''
              mkdir -p ingress-server/frontend/dist
              cp -r ${viewer-frontend}/* ingress-server/frontend/dist/
            '';
            meta = {
              description = "Read-only web viewer for the Apple Photos ingress blob store";
              mainProgram = "ingress-server";
            };
          };
        in {
          default = hopnet;
          # Named alias so modules can say `packages.<system>.hopnet`
          # (mount-module convention) instead of leaning on `default`.
          inherit hopnet ingress-server;
        } // pkgs.lib.optionalAttrs pkgs.stdenv.isLinux {
          # iroh-relay exported for the upgrade VM test's relay node (the
          # docker image already embedded it).
          inherit hopnet-mount iroh-relay;
          inherit hopnet-static-x86_64 hopnet-static-aarch64 hopnet-static-x86_64-next;
          inherit releaseImage-x86_64 releaseImage-aarch64 releaseImage-x86_64-next;

          dockerImage = pkgs.dockerTools.buildLayeredImage {
            name = "hopnet";
            tag = "latest";
            # iroh-relay rides along so the orchestrator can run a relay
            # container from this same image (entrypoint override).
            # hopnet-mount + fuse3 serve the mount-cross-node-consistency
            # test (fusermount3 for the daemon's stale-mount cleanup);
            # busybox gives docker exec a shell for debugging and test IO.
            contents = [ hopnet hopnet-mount pkgs.fuse3 pkgs.busybox iroh-relay ];
            # A world-writable /tmp: the heap profile dump
            # (/api/debug/heap/profile) has jemalloc write a temp file there.
            extraCommands = "mkdir -m 1777 tmp";
            config = {
              # Through the launcher, as releaseImage boots (RFC-029 S7):
              # the orchestrator's scenarios exercise the shipped path.
              # The container still needs HOPNET_LAUNCH_ROOT, which the
              # orchestrator sets on its volume.
              Entrypoint = [ "${hopnet}/bin/hopnet" "launch" ];
              ExposedPorts."34632/tcp" = {};
              Env = [ "RUST_LOG=warn,hopnet=debug" ];
            };
          };
        } // pkgs.lib.optionalAttrs (pkgs.stdenv.hostPlatform.system == "aarch64-darwin") {
          # Signed + notarized .app bundle pulled from Forgejo releases.
          # CI (.forgejo/workflows/release-macos.yml) produces this artifact;
          # bump `hopnetDesktopVersion` and `hopnetDesktopSha256` when cutting
          # a new release.
          hopnet-desktop =
            let
              version = "2026.8.5";
              sha256 = "89778428691d9ca60b8a78bc2d30cdf81a3c0f5fec8913052625ead472a3ba7c";
            in
            pkgs.stdenvNoCC.mkDerivation {
              pname = "hopnet-desktop";
              inherit version;

              src = pkgs.fetchurl {
                url = "https://git.bentley.sh/HopNet/HopNet/releases/download/v${version}/HopNet-v${version}-arm64.app.zip";
                inherit sha256;
              };

              nativeBuildInputs = [ pkgs.unzip ];

              # Skip default unpackPhase so we control extraction via ditto in
              # installPhase (preserves macOS resource forks + xattrs).
              dontUnpack = true;

              installPhase = ''
                runHook preInstall
                mkdir -p $out/Applications
                ${pkgs.unzip}/bin/unzip -q $src -d $out/Applications
                runHook postInstall
              '';

              # Don't re-sign — bundle is already Developer ID signed + notarized.
              dontFixup = true;

              meta = {
                description = "HopNet macOS desktop app (signed + notarized)";
                homepage = "https://hopnet.app";
                license = pkgs.lib.licenses.agpl3Only;
                platforms = [ "aarch64-darwin" ];
                sourceProvenance = [ pkgs.lib.sourceTypes.binaryNativeCode ];
              };
            };
        }
      );

      # hopnet-mount as a per-user service (RFC-018 S8). One shared unit
      # definition, two consumption flavors: home-manager for users who
      # manage their own profile, NixOS `systemd.user.services` for
      # host-level config. The daemon runs per-user either way — the
      # node itself may run as a different (system) user; pair with
      # `hopnet-mount login` in that deployment.
      homeManagerModules = rec {
        hopnet-mount = import ./nix/hopnet-mount-module.nix {
          inherit self;
          flavor = "hm";
        };
        default = hopnet-mount;
      };

      nixosModules = rec {
        hopnet-mount = import ./nix/hopnet-mount-module.nix {
          inherit self;
          flavor = "nixos";
        };
        # The headless node with the RFC-021 profile indirection: the
        # unit execs through a service-owned symlink the upgrade
        # provider can flip, and the flake pin only seeds it.
        hopnet = import ./nix/hopnet-module.nix { inherit self; };
        default = hopnet-mount;
      };

      # HopNet.app as a supervised launchd node (RFC-026 S2): the same
      # profile indirection in launchd vocabulary, seeded from the
      # signed-artifact package.
      darwinModules = rec {
        hopnet-desktop = import ./nix/hopnet-desktop-module.nix { inherit self; };
        default = hopnet-desktop;
      };

      # RFC-021 / RFC-024 end-to-end VM tests. Heavy (each builds a
      # second hopnet or hopnet-mount generation and boots VMs) — run
      # on demand:
      #   nix build .#checks.x86_64-linux.upgrade-vm-test
      #   nix build .#checks.x86_64-linux.mount-upgrade-vm-test
      checks = forAllSystems (pkgs:
        pkgs.lib.optionalAttrs (pkgs.stdenv.hostPlatform.system == "x86_64-linux") {
          upgrade-vm-test = pkgs.testers.runNixOSTest (
            import ./nix/upgrade-vm-test.nix { inherit self; }
          );
          # RFC-024 S3: single-seat node + user-session mount crossing
          # the stage → flip → exit-75 boundary, plus the hold path.
          mount-upgrade-vm-test = pkgs.testers.runNixOSTest (
            import ./nix/mount-upgrade-vm-test.nix { inherit self; }
          );
        } // pkgs.lib.optionalAttrs pkgs.stdenv.isLinux (
          # RFC-029 S2: each static artifact answers exactly the workspace
          # version (RFC-026 S1's honest bytes, checked at build time). The
          # foreign architecture runs under qemu user emulation.
          let
            staticVersionCheck = arch:
              let
                bin = self.packages.${pkgs.stdenv.hostPlatform.system}."hopnet-static-${arch}";
                native = pkgs.stdenv.hostPlatform.parsed.cpu.name == arch;
                run = if native then "" else "${pkgs.qemu-user}/bin/qemu-${arch} ";
              in
              pkgs.runCommand "hopnet-static-${arch}-version" { } ''
                got=$(${run}${bin}/bin/hopnet --version)
                if [ "$got" != "${bin.version}" ]; then
                  echo "hopnet-static-${arch} --version: got '$got', want '${bin.version}'" >&2
                  exit 1
                fi
                echo "$got" > $out
              '';
          in
          {
            hopnet-static-x86_64-version = staticVersionCheck "x86_64";
            hopnet-static-aarch64-version = staticVersionCheck "aarch64";
          }
        ));

      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          buildInputs = [
            (pkgs.rust-bin.stable.latest.default.override {
              extensions = [ "clippy" "rust-src" ];
            })
            pkgs.rust-analyzer

            # openssl
            pkgs.openssl.dev
            pkgs.pkg-config

            # frontend
            pkgs.nodejs_24
            pkgs.pnpm

            # ingress-ffi smoke tests read state.db back through the sqlite3
            # CLI rather than take a sqlx dev-dep; macOS ships one, Linux
            # does not, so the shell has to supply it.
            pkgs.sqlite
          ] ++ pkgs.lib.optionals pkgs.stdenv.isLinux [
            # hopnet-mount (RFC-018): fuser links libfuse3
            pkgs.fuse3
          ];

          # No HOPNET_EPHEMERAL_DB export here. It used to be unconditional,
          # which made every dev-shell node silently disposable — except the
          # hook does not always run (a shell that loads the derivation
          # environment without executing it gets `shellHook` as a plain
          # variable and the flag unset), so nodes were silently durable
          # instead. Set it per-command when you want a throwaway node:
          #
          #   HOPNET_EPHEMERAL_DB=1 cargo run
          #
          # Pair it with HOPNET_EPHEMERAL_ROOT to place the disposable tree
          # somewhere other than $TMPDIR (see src/paths.rs).
        };
      } // pkgs.lib.optionalAttrs pkgs.stdenv.isLinux {
        # Android SDK + emulator for android/HopDrive; drives
        # scripts/android/e2e.sh. Separate nixpkgs import: the shared pkgs
        # carries no config, and the SDK needs the license flag + unfree.
        android =
          let
            androidPkgs = import nixpkgs {
              inherit (pkgs.stdenv.hostPlatform) system;
              config = {
                allowUnfree = true;
                android_sdk.accept_license = true;
              };
            };
            androidComposition = androidPkgs.androidenv.composeAndroidPackages {
              buildToolsVersions = [ "36.0.0" ];
              platformVersions = [ "36" ];
              includeEmulator = true;
              includeSystemImages = true;
              systemImageTypes = [ "google_apis" ];
              abiVersions = [ "x86_64" ];
            };
            sdk = "${androidComposition.androidsdk}/libexec/android-sdk";
          in
          pkgs.mkShell {
            buildInputs = [
              androidComposition.androidsdk
              androidPkgs.jdk17
              # e2e driver builds and boots real nodes from this shell too
              (pkgs.rust-bin.stable.latest.default)
              pkgs.pkg-config
              pkgs.openssl.dev
              pkgs.jq
              pkgs.curl
            ];
            ANDROID_HOME = sdk;
            ANDROID_SDK_ROOT = sdk;
            JAVA_HOME = "${androidPkgs.jdk17}";
            # NixOS quirk (docs/specs/hop-drive-android.md): AGP must be
            # pointed at the SDK's own aapt2, the store being read-only.
            HOPNET_AAPT2 = "${sdk}/build-tools/36.0.0/aapt2";
          };
      });
    };
}

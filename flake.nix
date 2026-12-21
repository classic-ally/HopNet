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

            # iroh fork lives in [patch.crates-io]; crane keys outputHashes by
            # the git source exactly as Cargo.lock records it. Same tree as
            # the iroh-relay pin below.
            cargoVendorDir = craneLib.vendorCargoDeps {
              src = ./.;
              outputHashes = {
                "git+https://github.com/classic-ally/iroh?branch=auth-before-register-v1.7#2ff0e7e6334dab85f57a6168b60ca6490336ba72" =
                  "sha256-J6iKabPJW8xz4ilk7RufiliTPqr9VPQ1KHpU5AbY/Io=";
              };
            };

            nativeBuildInputs = [ pkgs.pkg-config ];
            buildInputs = [ pkgs.openssl ];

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

          # Linux-only FUSE daemon (RFC-018). Its own deps-only artifact:
          # commonArgs hardcodes `--bin hopnet`, so the shared artifact
          # set never compiled fuser and friends. Shares the vendor dir —
          # the [patch.crates-io] iroh fork applies workspace-wide.
          mountArgs = commonArgs // {
            cargoExtraArgs = "-p hopnet-mount";
            buildInputs = [ pkgs.openssl pkgs.fuse3 ];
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
            version = "1.7.0";
            src = pkgs.fetchFromGitHub {
              owner = "classic-ally";
              repo = "iroh";
              rev = "2ff0e7e6334dab85f57a6168b60ca6490336ba72";
              hash = "sha256-J6iKabPJW8xz4ilk7RufiliTPqr9VPQ1KHpU5AbY/Io=";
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

        in {
          default = hopnet;
          # Named alias so modules can say `packages.<system>.hopnet`
          # (mount-module convention) instead of leaning on `default`.
          inherit hopnet;
        } // pkgs.lib.optionalAttrs pkgs.stdenv.isLinux {
          # iroh-relay exported for the upgrade VM test's relay node (the
          # docker image already embedded it).
          inherit hopnet-mount iroh-relay;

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
              Entrypoint = [ "${hopnet}/bin/hopnet" ];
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
        });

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

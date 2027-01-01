# Issue #75: pjdfstest against a live hopnet mount, collecting data.
# One NixOS machine runs a single-seat node (quorum(1), local iroh
# relay) and a root-owned hopnet-mount (pjdfstest must run as root),
# then runs every pjdfstest chapter `runs` times. Nothing here asserts
# on pjdfstest's results: the raw TAP per run/chapter, a summary, and
# the daemon and node journals land in $out/pjdfstest. The
# pjdfstest-gate check compares them with expectations.txt; this test
# itself fails only if the node or mount never comes up, so a gate
# failure still leaves the run's data in the store for regeneration.
#
# Each chapter runs in a fresh directory under its run's own tree, with
# a per-chapter timeout, and the daemon is checked (and restarted if it
# died) between chapters, so one hang or crash costs that chapter only;
# summary.json records which. Results were identical across three
# runs in phase 0, so one run is the default.
{ self, runs ? 1 }:
{ pkgs, lib, ... }:
let
  system = pkgs.stdenv.hostPlatform.system;
  hopnet-mount = self.packages.${system}.hopnet-mount;
  pjdfstest = pkgs.callPackage ./default.nix { };

  mountpoint = "/mnt/hopdrive";
  chapterTimeout = 1800;
in
{
  name = "hopnet-pjdfstest";

  # The per-chapter timeout bounds any single hang; this only has to
  # cover a full sweep that is merely slow.
  globalTimeout = runs * 8 * 3600;

  nodes.machine = { ... }: {
    imports = [ self.nixosModules.hopnet ];

    # Single-seat mesh, as in mount-upgrade-vm-test. The node's release
    # follower stays hermetic and idle: no staging, and a release URL
    # on a closed loopback port instead of a DNS failure upstream.
    services.hopnet = {
      enable = true;
      relayUrl = "http://localhost:3340";
      upgrade = {
        autoStage = false;
        releaseUrl = "http://localhost:9/releases.json";
      };
    };
    # Test-mode seams and the dev-shape listener (TLS off, plaintext
    # on the classic port). The free-space floors are off: the VM disk
    # is far below the 10 GiB upload / 20 GiB pull defaults.
    systemd.services.hopnet.environment = {
      HOPNET_TEST_MODE = "1";
      HOPNET_DISABLE_TLS = "1";
      HOPNET_HTTP_PORT = "34632";
      HOPNET_STORAGE_MIN_FREE_BYTES = "0";
      HOPNET_PULL_MIN_FREE_BYTES = "0";
    };

    systemd.services.iroh-relay = {
      wantedBy = [ "multi-user.target" ];
      after = [ "network.target" ];
      serviceConfig = {
        ExecStart = "${self.packages.${system}.iroh-relay}/bin/iroh-relay --dev";
        Restart = "on-failure";
      };
    };

    # A system unit as root rather than the hopnet-mount user module:
    # pjdfstest needs root, and FUSE refuses every uid but the mounter
    # (no allow_other). Started by the testScript once the token
    # exists; never restarted by systemd, so a crash stays visible.
    # --no-passthrough matches the module default (allowPassthrough
    # off); as root the daemon would otherwise arm it.
    systemd.services.hopnet-mount = {
      after = [ "hopnet.service" ];
      path = [ pkgs.fuse3 ];
      environment = {
        HOME = "/root";
        RUST_LOG = "info";
      };
      serviceConfig = {
        ExecStart = lib.escapeShellArgs [
          "${hopnet-mount}/bin/hopnet-mount"
          "mount"
          mountpoint
          "--url"
          "http://localhost:34632"
          "--token-file"
          "/root/device-token"
          "--cache-dir"
          "/var/cache/hopnet-mount"
          "--staging-dir"
          "/var/lib/hopnet-mount/staging"
          "--no-passthrough"
        ];
        Restart = "no";
      };
    };

    environment.systemPackages = [ pkgs.curl pkgs.jq pjdfstest ];
    networking.firewall.enable = false;
    virtualisation.memorySize = 2048;
    virtualisation.cores = 2;
    # open/25.t writes past 2 GiB; 8 GiB ran out across chapters (507s).
    virtualisation.diskSize = 16384;
  };

  testScript = ''
    import base64
    import json
    import time

    API = "http://localhost:34632/api"
    MNT = "${mountpoint}"
    TESTS = "${pjdfstest}/share/pjdfstest/tests"
    PROVE = "${pjdfstest}/bin/pjdfstest-prove"
    RUNS = ${toString runs}
    CHAPTER_TIMEOUT = ${toString chapterTimeout}
    OUT = "/tmp/pjdfstest"

    def client_code(v):
        y, m, c = v.split(".")
        return int(y) * 10000 + int(m) * 100 + int(c)

    def mounted():
        return machine.execute(f"grep -q 'hopnet {MNT} fuse' /proc/mounts")[0] == 0

    def daemon_alive():
        active = machine.execute("systemctl is-active --quiet hopnet-mount")[0] == 0
        return active and mounted() and machine.execute(f"stat {MNT}")[0] == 0

    def start_daemon():
        # A dead daemon leaves the mount behind ("Transport endpoint is
        # not connected"); drop it before mounting again.
        machine.execute(f"umount -l {MNT}")
        machine.execute("systemctl reset-failed hopnet-mount")
        machine.succeed("systemctl restart hopnet-mount")
        machine.wait_until_succeeds(f"grep -q 'hopnet {MNT} fuse' /proc/mounts", timeout=180)
        machine.wait_until_succeeds(f"ls {MNT}", timeout=60)

    # ---- Node + device token (as mount-upgrade-vm-test) --------------
    machine.start()
    machine.wait_for_unit("iroh-relay.service")
    machine.wait_for_unit("hopnet.service")
    machine.wait_until_succeeds(f"curl -s {API}/setup | grep -qE '.'", timeout=120)

    setup = json.loads(machine.succeed(
        f"curl -sf -X POST {API}/setup -H 'Content-Type: application/json' "
        "-d '{\"username\": \"allison\", \"node_name\": \"vm\"}'"
    ))
    login_body = json.dumps({"username": "allison", "passphrase": setup["passphrase"]})
    jwt = json.loads(machine.succeed(
        f"curl -sf -X POST {API}/login -H 'Content-Type: application/json' "
        f"-d '{login_body}'"
    ))["token"]
    reg = json.loads(machine.succeed(
        f"curl -sf -X POST {API}/devices/register -H 'Authorization: Bearer {jwt}' "
        "-H 'Content-Type: application/json' -d '{\"device_name\": \"vm-pjdfstest\"}'"
    ))
    token = reg["api_key"]
    machine.succeed(f"echo -n '{token}' > /root/device-token && chmod 600 /root/device-token")
    # The token row is consensus-submitted; wait until it authenticates.
    version = client_code("${hopnet-mount.version}")
    machine.wait_until_succeeds(
        f"curl -sf -H 'Authorization: Bearer {token}' "
        f"-H 'x-hopnet-client-version: {version}' "
        f"{API}/integrations/mount/statfs",
        timeout=120,
    )

    start_daemon()

    # ---- The sweep ---------------------------------------------------
    chapters = machine.succeed(
        f"find {TESTS} -mindepth 1 -maxdepth 1 -type d -printf '%f\\n' | sort"
    ).split()
    results: list[dict[str, object]] = []
    daemon_restarts = 0

    for run in range(1, RUNS + 1):
        machine.succeed(f"mkdir -p {OUT}/run{run}")
        for chapter in chapters:
            if not daemon_alive():
                start_daemon()
                daemon_restarts += 1
            work = f"{MNT}/run{run}/{chapter}"
            tap = f"{OUT}/run{run}/{chapter}.tap"
            entry: dict[str, object] = {"run": run, "chapter": chapter}
            if machine.execute(f"mkdir -p {work}")[0] != 0:
                entry["error"] = "could not create the chapter directory on the mount"
                results.append(entry)
                continue
            started = time.monotonic()
            status, _ = machine.execute(
                f"cd {work} && timeout {CHAPTER_TIMEOUT} "
                f"{PROVE} -rv --timer {TESTS}/{chapter} > {tap} 2>&1",
                timeout=CHAPTER_TIMEOUT + 120,
            )
            entry["exit"] = status
            entry["timed_out"] = status == 124
            entry["secs"] = round(time.monotonic() - started, 1)
            entry["daemon_alive_after"] = daemon_alive()
            results.append(entry)
            machine.log(f"pjdfstest run {run} {chapter}: {entry}")

    summary = {
        "runs": RUNS,
        "chapter_timeout_secs": CHAPTER_TIMEOUT,
        "daemon_restarts": daemon_restarts,
        "chapters": results,
    }
    encoded = base64.b64encode(json.dumps(summary, indent=2).encode()).decode()
    machine.succeed(f"echo {encoded} | base64 -d > {OUT}/summary.json")
    machine.execute(f"journalctl -u hopnet-mount --no-pager -o short-monotonic > {OUT}/hopnet-mount.log")
    machine.execute(
        f"journalctl -u hopnet --no-pager -o short-monotonic --priority=warning > {OUT}/hopnet-node-warnings.log"
    )
    machine.copy_from_vm(OUT, "")
  '';
}

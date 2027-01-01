"""pjdfstest conformance baseline for the hopnet mount (issue #75).

Reads the TAP the pjdfstest VM check collects (result/pjdfstest/run<N>/
<chapter>.tap) and either writes the expectations file or gates a run
against it.

  conformance.py expectations RESULTS_DIR [PREVIOUS] > expectations.txt
  conformance.py gate RESULTS_DIR expectations.txt

The expectations file lists every test file with its assertion count
(`plan`) and every assertion expected to fail (`fail`, with the cause
label). Anything not listed as failing is expected to pass. The gate
fails on any difference in either direction: an unexpected failure is a
regression, an unexpected pass means a fix landed and the file must be
regenerated in the same change.

An assertion whose outcome differed between runs is labelled `flaky`
and the gate accepts either outcome. Flakiness a single run cannot see
is kept by passing the previous expectations file as PREVIOUS: its
`flaky` labels carry over.
"""

import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

FILE_RE = re.compile(r"^(?:\[[0-9:]+\] )?\S*/tests/(\S+?\.t) \.\.")
RESULT_RE = re.compile(r"^(ok|not ok) (\d+)(.*)$")
DETAIL_RE = re.compile(r"- tried '(.*)', expected (.*), got (.*)$")
ERRNO_RE = re.compile(r"^E[A-Z]+$")

UNSUPPORTED_OPS = {"mknod", "mkfifo", "symlink", "link", "bind", "connect", "readlink"}
METADATA_OPS = {
    "chmod", "fchmod", "lchmod", "chown", "fchown", "lchown",
    "utimensat", "chflags", "fchflags", "lchflags",
}
METADATA_FIELDS = {
    "mode", "uid", "gid", "atime", "mtime", "ctime", "nlink", "flags",
    "atime_ns", "mtime_ns", "ctime_ns", "birthtime",
}

# Cause labels, in the order classify() tries them.
LABELS = {
    "upstream-todo": "marked TODO by pjdfstest itself for this OS/filesystem",
    "test-check": "a detail-less test_check assertion (mostly ctime/mtime changes)",
    "other-uid": "run as another uid; the mount has no allow_other (by design)",
    "bug-name-max": "names over 255 bytes are not refused with ENAMETOOLONG",
    "bug-fstat-after-unlink": "fstat on an open but unlinked file fails with ENOENT",
    "unsupported-type": "special files, hard links and symlinks are not implemented",
    "metadata": "mode, owner and times are synthesized, not stored (by design)",
    "bug-stale-size-after-close": "size and content read stale until the background upload lands",
    "cascade": "follows an earlier failure in the same test file",
    "unclassified": "no rule matched; triage by hand",
}

Assertion = tuple[str, int]


def parse_tap(path: Path) -> dict[Assertion, tuple[bool, str]]:
    """Map (test file, assertion number) to (passed, failure detail)."""
    results: dict[Assertion, tuple[bool, str]] = {}
    current = None
    for line in path.read_text(errors="replace").splitlines():
        match = FILE_RE.match(line)
        if match:
            current = match.group(1)
            continue
        match = RESULT_RE.match(line)
        if current and match:
            results[(current, int(match.group(2)))] = (
                match.group(1) == "ok",
                match.group(3).strip(),
            )
    return results


def parse_runs(results_dir: Path) -> list[dict[Assertion, tuple[bool, str]]]:
    runs = []
    for run_dir in sorted(results_dir.glob("run*"), key=lambda p: int(p.name[3:])):
        merged: dict[Assertion, tuple[bool, str]] = {}
        for tap in sorted(run_dir.glob("*.tap")):
            merged.update(parse_tap(tap))
        runs.append(merged)
    if not runs:
        sys.exit(f"no run*/ directories under {results_dir}")
    return runs


def classify(detail: str, earlier_failure: bool) -> str:
    if "# TODO" in detail:
        return "upstream-todo"
    match = DETAIL_RE.match(detail)
    if not match:
        return "test-check"
    args, expected, got = match.group(1).split(), match.group(2), match.group(3)
    if args[:1] == ["-u"]:
        return "other-uid"
    while args and args[0] in ("-u", "-g", "-U"):
        args = args[2:]
    ops = {a for a in args if not a.startswith("pjdfstest_")}
    op = args[0] if args else ""
    # After an earlier failure the long-name check usually fails on a
    # missing operand instead (e.g. link/03.t, whose link never happened).
    if "ENAMETOOLONG" in expected and not earlier_failure:
        return "bug-name-max"
    if {"unlink", "fstat"} <= ops and got == "ENOENT":
        return "bug-fstat-after-unlink"
    if op in UNSUPPORTED_OPS or (ops & UNSUPPORTED_OPS and got in ("ENOSYS", "EPERM")):
        return "unsupported-type"
    if ops & METADATA_OPS:
        return "metadata"
    if op in ("stat", "lstat", "fstat") and len(args) >= 3 and not ERRNO_RE.match(got):
        fields = args[2].split(",")
        want, have = expected.split(","), got.split(",")
        if len(fields) == len(want) == len(have):
            wrong = {f for f, w, h in zip(fields, want, have) if w != h}
            if wrong and wrong <= METADATA_FIELDS:
                return "metadata"
            if "size" in wrong:
                return "bug-stale-size-after-close"
    if ops & {"pread", "read"} and not ERRNO_RE.match(got) and len(got) < len(expected):
        return "bug-stale-size-after-close"
    if earlier_failure:
        return "cascade"
    return "unclassified"


def expectations(results_dir: Path, previous: Path | None) -> None:
    runs = parse_runs(results_dir)
    known_flaky = set()
    if previous:
        known_flaky = {k for k, label in load_expectations(previous)[1].items() if label == "flaky"}
    first = runs[0]
    plans = Counter(test for test, _ in first)
    lines = []
    labels: Counter[str] = Counter()
    failed_files: set[str] = set()
    for key in sorted(first, key=lambda k: (k[0], k[1])):
        outcomes = {run.get(key, (None, ""))[0] for run in runs}
        if outcomes == {True} and key not in known_flaky:
            continue
        test, number = key
        if len(outcomes) > 1 or key in known_flaky:
            label = "flaky"
        else:
            label = classify(first[key][1], test in failed_files)
            failed_files.add(test)
        labels[label] += 1
        lines.append(f"fail {test}:{number} {label}")

    print("# pjdfstest expectations for the hopnet mount (issue #75).")
    print("# Generated by nix/pjdfstest/conformance.py from a pjdfstest-vm-test")
    print("# run; regenerate rather than edit by hand:")
    print("#   nix build .#checks.x86_64-linux.pjdfstest-vm-test")
    print("#   python3 nix/pjdfstest/conformance.py expectations result/pjdfstest \\")
    print("#     nix/pjdfstest/expectations.txt > expectations.new")
    print("#   mv expectations.new nix/pjdfstest/expectations.txt")
    print("# `plan FILE N`: FILE runs N assertions. `fail FILE:N LABEL`:")
    print("# assertion N is expected to fail, for LABEL's reason. Every other")
    print("# assertion is expected to pass.")
    print("#")
    for label, meaning in [*LABELS.items(), ("flaky", "outcome differed between runs")]:
        if labels[label]:
            print(f"# {labels[label]:5}  {label}: {meaning}")
    print(f"# {sum(plans.values()) - len(lines):5}  pass")
    for test in sorted(plans):
        print(f"plan {test} {plans[test]}")
    print("\n".join(lines))
    if labels["unclassified"]:
        print(f"warning: {labels['unclassified']} unclassified failures", file=sys.stderr)


def load_expectations(path: Path) -> tuple[dict[str, int], dict[Assertion, str]]:
    plans: dict[str, int] = {}
    fails: dict[Assertion, str] = {}
    for line in path.read_text().splitlines():
        if not line or line.startswith("#"):
            continue
        kind, target, value = line.split()
        if kind == "plan":
            plans[target] = int(value)
        elif kind == "fail":
            test, number = target.rsplit(":", 1)
            fails[(test, int(number))] = value
        else:
            sys.exit(f"bad expectations line: {line}")
    return plans, fails


def gate(results_dir: Path, expectations_path: Path) -> None:
    plans, fails = load_expectations(expectations_path)
    problems: dict[str, list[str]] = defaultdict(list)
    for index, run in enumerate(parse_runs(results_dir), start=1):
        counts = Counter(test for test, _ in run)
        for test in sorted(set(plans) | set(counts)):
            if counts[test] != plans.get(test, 0):
                problems["assertion count changed"].append(
                    f"run{index} {test}: expected {plans.get(test, 0)}, ran {counts[test]}"
                )
        for key, (passed, detail) in sorted(run.items()):
            label = fails.get(key)
            where = f"run{index} {key[0]}:{key[1]}"
            if label == "flaky":
                continue
            if passed and label:
                problems["unexpected pass"].append(f"{where} (was {label})")
            elif not passed and not label:
                problems["unexpected failure"].append(f"{where} {detail[:160]}")

    if not problems:
        total = sum(plans.values())
        print(f"pjdfstest gate: all {total} assertions as expected ({len(fails)} expected failures)")
        return
    for kind, items in problems.items():
        chapters = Counter(item.split()[1].split("/")[0] for item in items)
        print(f"{kind}: {len(items)} ({', '.join(f'{c} {n}' for c, n in chapters.most_common())})")
        for item in items[:40]:
            print(f"  {item}")
        if len(items) > 40:
            print(f"  ... {len(items) - 40} more")
    print(
        "\nIf these changes are intended, regenerate the expectations file in the\n"
        "same change (see the header of nix/pjdfstest/expectations.txt)."
    )
    sys.exit(1)


def main() -> None:
    if len(sys.argv) in (3, 4) and sys.argv[1] == "expectations":
        expectations(Path(sys.argv[2]), Path(sys.argv[3]) if len(sys.argv) == 4 else None)
    elif len(sys.argv) == 4 and sys.argv[1] == "gate":
        gate(Path(sys.argv[2]), Path(sys.argv[3]))
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()

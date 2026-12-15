#!/usr/bin/env python3
"""Runs a subset of Valkey's own test suite against vapor.

    tests/conformance/run.py                 build vapor, run every unit in units.txt
    tests/conformance/run.py --unit expire   just one unit (repeatable)
    tests/conformance/run.py -- --only 'SET*' anything after -- goes to Valkey's runner

It builds vapor (or takes the binary in VAPOR_BIN), starts it on a free port, fetches Valkey's
suite at the commit pinned below, runs the units in units.txt with the skips in skiplist.txt,
stops vapor and reports. It exits non-zero if any test failed, if vapor died, or if an entry in
the skip list skipped nothing, since an entry that matches nothing is a skip nobody decided on
any more.

Environment:
    VAPOR_BIN          a vapor binary to test instead of building one
    CONFORMANCE_DIR    where the suite is fetched and the logs go (default target/conformance)
    TCLSH              the Tcl shell to run the suite with (default tclsh8.6, then tclsh)

See "Testing" in docs/design.md.
"""

import argparse
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

# Valkey 7.2 is Redis 7.2.4's code under a new name, so its tests are the ones closest to Redis
# 7.4, vapor's reference. 8.0 starts to change replies (HELLO and INFO name valkey). 7.2.17 is
# the last 7.2 release. The tag's commit, so a moved tag can't change what runs.
VALKEY_REPO = "https://github.com/valkey-io/valkey.git"
VALKEY_TAG = "7.2.17"
VALKEY_COMMIT = "34feff7af17a7b40341fd55c50578127da37d2f9"

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent

# What vapor is started with. A 512 MB limit on strings is Redis's, which the suite's tests of
# that limit expect; vapor has none by default (see "Differences from Redis").
VAPOR_ARGS = ["--proto-max-bulk-len", "512mb"]

RESULT = re.compile(r"^\[(ok|err|skip|ignore|exception)\]: (.*)$")
ANSI = re.compile(r"\x1b\[[0-9;]*m")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--unit", action="append", help="run just this unit (repeatable)")
    parser.add_argument("extra", nargs="*", help="arguments for Valkey's runner, after --")
    args = parser.parse_args()

    work = Path(os.environ.get("CONFORMANCE_DIR", ROOT / "target" / "conformance")).resolve()
    work.mkdir(parents=True, exist_ok=True)
    units = args.unit or read_units(HERE / "units.txt")
    groups = read_skiplist(HERE / "skiplist.txt")

    tclsh = find_tclsh()
    suite = fetch_suite(work)
    vapor = find_vapor()

    skipfile = work / "skipfile.txt"
    skipfile.write_text(
        "".join(f"{entry}\n" for group in groups for entry in group.tests), encoding="utf-8"
    )
    denied = [tag for group in groups for tag in group.tags]

    port = free_port()
    log_path = work / "vapor.log"
    server = start_vapor(vapor, port, log_path)
    try:
        command = [
            tclsh,
            "tests/test_helper.tcl",
            "--host", "127.0.0.1",
            "--port", str(port),
            # One test client: an external server is shared, and Valkey's runner uses one
            # client for one anyway.
            "--clients", "1",
            # An error that isn't an assertion (an unknown command, say) fails its test
            # rather than ending the whole run.
            "--durable",
            "--timeout", "600",
            "--skipfile", str(skipfile),
            "--tags", " ".join(f"-{tag}" for tag in denied),
        ]
        for unit in units:
            command += ["--single", f"unit/{unit}"]
        command += args.extra
        results, code = run_suite(command, suite, work / "suite.log")
    finally:
        died = server.poll() is not None
        stop_vapor(server)

    return report(results, code, groups, died, log_path, bool(args.extra or args.unit))


class Group:
    """A group of skips in skiplist.txt, and the reason for all of them."""

    def __init__(self, name: str, reason: str):
        self.name = name
        self.reason = reason
        self.tags: list[str] = []
        self.tests: list[str] = []
        self.used: set[str] = set()

    def matches(self, test: str) -> str | None:
        for entry in self.tests:
            if entry.startswith("/"):
                if re.search(entry[1:], test):
                    return entry
            elif entry == test:
                return entry
        return None


def read_units(path: Path) -> list[str]:
    units = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if line:
            units.append(line)
    return units


def read_skiplist(path: Path) -> list[Group]:
    """Reads the skip list: groups headed `## name: reason`, each with `tag:<tag>` entries,
    exact test names, and `/regexp` patterns. Lines starting with a single `#` are comments."""
    groups: list[Group] = []
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if line.startswith("## "):
            name, sep, reason = line[3:].partition(":")
            if not sep or not reason.strip():
                sys.exit(f"{path}:{number}: a group needs a reason: '## name: reason'")
            groups.append(Group(name.strip(), reason.strip()))
            continue
        if not line.strip() or line.startswith("#"):
            continue
        if not groups:
            sys.exit(f"{path}:{number}: an entry before any group")
        entry = line.strip()
        if entry.startswith("tag:"):
            groups[-1].tags.append(entry[4:])
        else:
            groups[-1].tests.append(entry)
    return groups


def find_tclsh() -> str:
    candidates = [os.environ["TCLSH"]] if "TCLSH" in os.environ else ["tclsh8.6", "tclsh"]
    for candidate in candidates:
        path = shutil.which(candidate)
        if path:
            version = subprocess.run(
                [path], input="puts [info patchlevel]", capture_output=True, text=True
            ).stdout.strip()
            if tuple(int(part) for part in version.split(".")[:2]) >= (8, 5):
                return path
            sys.exit(f"{path} is Tcl {version}; the suite needs 8.5 or newer")
    sys.exit("no tclsh found: install Tcl 8.5 or newer, or set TCLSH")


def fetch_suite(work: Path) -> Path:
    """Fetches the pinned commit of Valkey, once, and applies valkey.patch to it."""
    suite = work / f"valkey-{VALKEY_TAG}-{VALKEY_COMMIT[:12]}"
    marker = suite / ".vapor-ready"
    patch = HERE / "valkey.patch"
    patch_text = patch.read_text(encoding="utf-8")
    if marker.exists() and marker.read_text(encoding="utf-8") == patch_text:
        return suite
    if suite.exists():
        shutil.rmtree(suite)
    suite.mkdir(parents=True)

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", *args], cwd=suite, check=True, capture_output=True, text=True
        ).stdout.strip()

    print(f"Fetching Valkey {VALKEY_TAG} ({VALKEY_COMMIT})", flush=True)
    git("init", "--quiet")
    git("fetch", "--quiet", "--depth", "1", VALKEY_REPO, VALKEY_COMMIT)
    git("checkout", "--quiet", "FETCH_HEAD")
    head = git("rev-parse", "HEAD")
    if head != VALKEY_COMMIT:
        sys.exit(f"fetched {head}, expected {VALKEY_COMMIT}")
    git("apply", str(patch))
    marker.write_text(patch_text, encoding="utf-8")
    return suite


def find_vapor() -> Path:
    if "VAPOR_BIN" in os.environ:
        vapor = Path(os.environ["VAPOR_BIN"]).resolve()
        if not os.access(vapor, os.X_OK):
            sys.exit(f"VAPOR_BIN={vapor} isn't an executable")
        return vapor
    print("Building vapor", flush=True)
    subprocess.run(
        ["cargo", "build", "--release", "--locked", "-p", "vapor-server"], cwd=ROOT, check=True
    )
    return ROOT / "target" / "release" / "vapor"


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def start_vapor(vapor: Path, port: int, log_path: Path) -> subprocess.Popen:
    log = open(log_path, "wb")
    # Only what's given here: no VAPOR_* setting from the environment changes the server.
    env = {key: value for key, value in os.environ.items() if not key.startswith("VAPOR_")}
    # As the image runs it: freed memory goes back to the system at once.
    env["MIMALLOC_PURGE_DELAY"] = "0"
    server = subprocess.Popen(
        [str(vapor), "--port", str(port), *VAPOR_ARGS],
        stdout=log,
        stderr=subprocess.STDOUT,
        env=env,
    )
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if server.poll() is not None:
            sys.exit(f"vapor exited with {server.returncode} at startup: see {log_path}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1) as sock:
                sock.sendall(b"PING\r\n")
                if sock.recv(16).startswith(b"+PONG"):
                    print(f"vapor is answering on port {port}", flush=True)
                    return server
        except OSError:
            time.sleep(0.05)
    server.kill()
    sys.exit(f"vapor didn't answer on port {port}: see {log_path}")


def stop_vapor(server: subprocess.Popen) -> None:
    if server.poll() is None:
        server.send_signal(signal.SIGTERM)
        try:
            server.wait(timeout=15)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()


def run_suite(command: list[str], suite: Path, log_path: Path) -> tuple[list[tuple[str, str]], int]:
    results = []
    with open(log_path, "w", encoding="utf-8") as log:
        process = subprocess.Popen(
            command,
            cwd=suite,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace",
        )
        assert process.stdout is not None
        for line in process.stdout:
            sys.stdout.write(line)
            sys.stdout.flush()
            log.write(line)
            log.flush()
            match = RESULT.match(ANSI.sub("", line.rstrip("\n")))
            if match:
                results.append((match.group(1), match.group(2)))
        code = process.wait()
    return results, code


def report(
    results: list[tuple[str, str]],
    code: int,
    groups: list[Group],
    died: bool,
    log_path: Path,
    partial: bool,
) -> int:
    passed = [name for status, name in results if status == "ok"]
    failed = [name for status, name in results if status in ("err", "exception")]
    skipped: dict[str, int] = {}
    unknown_skips = []
    for status, data in results:
        if status == "skip":
            group = next((g for g in groups if g.matches(data)), None)
            if group is None:
                unknown_skips.append(data)
                continue
            group.used.add(group.matches(data))
            skipped[group.name] = skipped.get(group.name, 0) + 1
        elif status == "ignore":
            # "<name>: Tag: <tag> denied", or "<name>: <why>" for the suite's own reasons. A
            # whole block of tests skipped at once has no name, and counts once.
            denied = re.search(r"(?:^|: )Tag: (\S+) denied$", data)
            tag = denied.group(1) if denied else None
            why = data.rpartition(": ")[2]
            group = next((g for g in groups if tag in g.tags), None)
            if group is not None:
                group.used.add(f"tag:{tag}")
                skipped[group.name] = skipped.get(group.name, 0) + 1
            else:
                # Valkey's own: external:skip and the like.
                skipped[f"suite ({why})"] = skipped.get(f"suite ({why})", 0) + 1

    print()
    print("Conformance with Valkey's suite")
    print(f"  ran {len(passed) + len(failed)}, passed {len(passed)}, failed {len(failed)}")
    print(f"  skipped {sum(skipped.values())}:")
    for name, count in sorted(skipped.items(), key=lambda item: (-item[1], item[0])):
        print(f"    {count:4}  {name}")

    status = 0
    if failed:
        print("\nFailed:")
        for name in failed:
            print(f"  {name}")
        status = 1
    if unknown_skips:
        print("\nSkipped by no entry of the skip list (--only or an argument after --?):")
        for name in unknown_skips:
            print(f"  {name}")
    if not partial:
        unused = [
            (group.name, entry)
            for group in groups
            for entry in [*(f"tag:{tag}" for tag in group.tags), *group.tests]
            if entry not in group.used
        ]
        if unused:
            print("\nSkip-list entries that skipped nothing (remove them):")
            for name, entry in unused:
                print(f"  [{name}] {entry}")
            status = 1
    if died:
        print(f"\nvapor exited during the run: see {log_path}")
        status = 1
    if code != 0 and not failed:
        print(f"\nValkey's runner exited with {code}")
        status = 1
    return status


if __name__ == "__main__":
    sys.exit(main())

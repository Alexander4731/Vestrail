"""Evaluate only the fixed, synthetic compaction/serialization regression suite."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile


HERE = Path(__file__).resolve()
MODULE = HERE.parents[2] / "third_party" / "norma"
SUITE = "TestMaintenanceRecordRoundTrip"
FORMAT = "vestrail.offline-eval/2"
HASH = re.compile(r"sha256:[0-9a-f]{64}\Z")


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def git_observation():
    # Do not retain file names, diffs, remotes or configuration in the manifest.
    def git(*args):
        return subprocess.run(["git", *args], cwd=MODULE, capture_output=True, timeout=15, check=True).stdout
    try:
        head = git("rev-parse", "--verify", "HEAD").decode("ascii").strip()
        if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", head):
            raise ValueError("invalid git identity")
        return {"commit": head, "dirty": bool(git("status", "--porcelain=v1", "--untracked-files=normal"))}
    except (OSError, ValueError, subprocess.SubprocessError):
        return {"commit": None, "dirty": None}


def validate_compiled_identity(observations, fixture, grader):
    if observations != [(digest(fixture)[7:], digest(grader)[7:])]:
        raise ValueError("compiled fixture/grader does not match selected inputs")


def case_ids(ids):
    if not isinstance(ids, list) or not ids or any(
        not isinstance(i, str) or not re.fullmatch("[a-z0-9_-]+", i) for i in ids
    ) or len(ids) != len(set(ids)):
        raise ValueError("invalid or duplicate planned case IDs")
    return ids


def summarize(run):
    if run["schema"] != FORMAT or run["model"] != "not_applicable":
        raise ValueError("unsupported run format")
    plan = case_ids(run["plan"])
    if type(run["denominator"]) is not int or run["denominator"] != len(plan):
        raise ValueError("plan denominator mismatch")
    for key in ("fixture", "grader", "artifact"):
        if not isinstance(run[key], str) or not HASH.fullmatch(run[key]):
            raise ValueError(f"invalid {key} identity")
    platform = run["platform"]
    if set(platform) != {"GOOS", "GOARCH", "GOVERSION"} or not all(isinstance(s, str) and s for s in platform.values()):
        raise ValueError("missing platform/toolchain identity")
    if not isinstance(run["commands"], list) or len(run["commands"]) != 2 or any(
        not isinstance(cmd["argv"], list) or not cmd["argv"] or type(cmd["exit_code"]) is not int
        for cmd in run["commands"]
    ):
        raise ValueError("missing build/run commands or exit status")
    counts = dict.fromkeys(("pass", "fail", "skip", "missing"), 0)
    rows = {}
    allowed = set(plan)
    for row in run["results"]:
        key, state = row["id"], row["status"]
        if key in rows or key not in allowed or state not in ("pass", "fail", "skip"):
            raise ValueError("duplicate, unexpected or malformed result")
        rows[key] = state
        counts[state] += 1
    counts["missing"] = len(plan) - len(rows)
    return counts, rows


def compare(a, b):
    ac, ar = summarize(a)
    bc, br = summarize(b)
    if any(a[k] != b[k] for k in ("fixture", "grader", "platform", "plan", "model")):
        raise ValueError("incomparable fixture, grader, platform or planned cases")
    if ac["missing"] or bc["missing"] or any(r["execution"] != "completed" for r in (a, b)):
        raise ValueError("incomplete execution or missing result")
    return {"denominator": len(a["plan"]), "baseline": ac, "candidate": bc,
            "pairs": [{"id": i, "before": ar[i], "after": br[i]} for i in a["plan"]]}


def evaluation():
    driver = HERE.read_bytes()
    vcs = git_observation()
    fixture = (MODULE / "compaction/testdata/maintenance_cases.json").read_bytes()
    grader = (MODULE / "compaction/maintenance_fixture_test.go").read_bytes()
    ids = case_ids([c["id"] for c in json.loads(fixture)])
    # No environment/configuration snapshots. The Go build uses the local cache only.
    env = {**os.environ, "GOPROXY": "off", "GOSUMDB": "off", "GOWORK": "off", "GOTOOLCHAIN": "local", "GOFLAGS": ""}
    def go(*args, check=True):
        return subprocess.run(["go", *args], cwd=MODULE, env=env, capture_output=True,
                              check=check, timeout=180)
    platform = json.loads(go("env", "-json", "GOOS", "GOARCH", "GOVERSION").stdout)
    with tempfile.TemporaryDirectory() as scratch:
        binary = Path(scratch) / ("suite.exe" if os.name == "nt" else "suite")
        build_args = ["test", "-trimpath", "-buildvcs=false", "-c", "-o", str(binary), "./compaction"]
        build = go(*build_args)
        artifact = digest(binary.read_bytes())
        run_args = ["tool", "test2json", "-p", "compaction", str(binary),
                    "-test.v=test2json", "-test.run=^" + SUITE + "$", "-test.timeout=30s"]
        result = go(*run_args, check=False)
        commands = [{"argv": ["go", *["<test-binary>" if a == str(binary) else a for a in args]],
                     "exit_code": code} for args,code in ((build_args,build.returncode),(run_args,result.returncode))]
    rows = []
    observations = []
    parent_state = None
    for line in result.stdout.splitlines():
        event = json.loads(line)
        name, action = event.get("Test", ""), event["Action"]
        if name == SUITE and action == "output":
            match = re.search(r"maintenance-identities ([a-f0-9]{64}) ([a-f0-9]{64})\s*$", event["Output"])
            if match:
                observations.append(match.groups())
        if name == SUITE and action in ("pass", "skip", "fail"):
            parent_state = action
        if name.startswith(SUITE + "/") and action in ("pass", "fail", "skip"):
            rows.append({"id": name.split("/", 1)[1], "status": action})
    execution = "completed" if (
        (result.returncode == 0 and parent_state == "pass")
        or (result.returncode != 0 and parent_state == "fail" and any(r["status"]=="fail" for r in rows))
    ) else "interrupted"
    validate_compiled_identity(observations, fixture, grader)
    if HERE.read_bytes() != driver:
        raise ValueError("evaluation driver changed during collection")
    grader_id = digest((digest(grader) + digest(driver)).encode("ascii"))
    return {"schema": FORMAT, "fixture": digest(fixture), "grader": grader_id, "artifact": artifact,
            "platform": platform, "model": "not_applicable", "plan": ids, "denominator": len(ids),
            "execution": execution, "results": rows, "source_observed_before_build": vcs, "commands": commands}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("run").add_argument("output", type=Path)
    cmp = sub.add_parser("compare")
    cmp.add_argument("baseline", type=Path)
    cmp.add_argument("candidate", type=Path)
    args = p.parse_args()
    if args.cmd == "run":
        run = evaluation()
        # Even an invalid terminal-event stream is preserved for inspection.
        args.output.write_text(json.dumps(run, ensure_ascii=False, indent=2)+"\n", encoding="utf-8")
        totals, _ = summarize(run)
        print(json.dumps(totals))
        return int(run["execution"] != "completed" or totals["pass"] != run["denominator"])
    paired = compare(json.loads(args.baseline.read_bytes()), json.loads(args.candidate.read_bytes()))
    print(json.dumps(paired))
    return int(paired["candidate"]["pass"] != paired["denominator"])


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        sys.exit("evaluation failed: " + str(exc))

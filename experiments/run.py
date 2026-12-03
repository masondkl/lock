#!/usr/bin/env python3
"""Single-command CloudLab controller; all IPs come from the topology JSON."""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import itertools
import json
import pathlib
import shlex
import subprocess
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from cluster import Remote, Topology
from metrics import SUMMARY_FIELDS, summarize, format_summary, format_client

ROOT = pathlib.Path(__file__).resolve().parents[1]
BACKENDS = ("cas", "mu", "handoff", "declock", "shiftlock")
KV_SETTINGS = ("kv_get_percent", "key_bytes", "value_bytes")

def sha() -> str:
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()

def cases(suite: dict):
    if set(suite["backends"]).difference(BACKENDS):
        raise ValueError("unknown backend")
    locks = suite["locks"]
    critical_section_ops = suite.get("critical_section_ops", 1)
    cohort = suite.get("local_cohort_max", 1)
    if type(cohort) is not int or not 1 <= cohort <= 16:
        raise ValueError("local_cohort_max must be 1..16")
    if type(locks) is not int or not 1 <= locks <= 10000:
        raise ValueError("locks must be an integer in 1..10000")
    if type(critical_section_ops) is not int or critical_section_ops not in (0, 1):
        raise ValueError("critical_section_ops must be 0 or 1")
    mixes = suite.get("kv_get_percentages", [None])
    key_bytes, value_bytes = suite.get("key_bytes", 64), suite.get("value_bytes", 4096)
    if "kv_get_percentages" in suite:
        if (not isinstance(mixes, list) or not mixes or
                any(type(p) is not int or not 0 <= p <= 100 for p in mixes)):
            raise ValueError("kv_get_percentages must list percentages in 0..100")
        if (critical_section_ops != 1 or type(key_bytes) is not int or key_bytes < 1 or
                (key_bytes == 1 and locks > 256) or type(value_bytes) is not int or
                value_bytes < 1 or key_bytes + value_bytes > (16 << 20) // locks):
            raise ValueError("invalid KV key/value sizes or empty critical section")
    shards = suite.get("kv_shards", 1)
    local = suite.get("local_lock", False)
    if type(shards) is not int or not 1 <= shards <= suite.get("replicas", 3) or type(local) is not bool:
        raise ValueError("invalid KV shard count or local lock setting")
    if (shards > 1 or local) and "kv_get_percentages" not in suite:
        raise ValueError("sharding and local locking require a KV workload")
    for backend, distribution, workers, outstanding, repeat, mix in itertools.product(
            suite["backends"], suite["distributions"], suite.get("workers", [1]),
            suite["outstanding"], range(suite["repetitions"]), mixes):
        if outstanding < 1 or outstanding > 512:
            raise ValueError("outstanding must be 1..512")
        if distribution not in ("uniform", "zipf_0.5", "zipf_0.99"):
            raise ValueError("unsupported lock distribution")
        if workers < 1 or workers > 16 or workers * outstanding > 512:
            raise ValueError("logical workers * outstanding must be 1..512")
        if backend in ("declock", "shiftlock") and workers * outstanding > 256:
            raise ValueError("exclusive baselines support at most 256 in-flight requests per client")
        yield dict(backend=backend, distribution=distribution,
                   workers=workers, outstanding=outstanding, repeat=repeat,
                   locks=locks, critical_section_ops=critical_section_ops,
                   **({"local_cohort_max": cohort} if backend == "declock" else {}),
                   **({"kv_get_percent": mix, "key_bytes": key_bytes, "kv_shards": shards, "local_lock": int(local),
                       "value_bytes": value_bytes} if mix is not None else {}),
                   handoff_gc=int(backend == "handoff" and suite.get("handoff_gc", False)))

def arg(name: str, value) -> str:
    return f"--{name}={value}"

def process_command(topo: Topology, node, suite: dict, case: dict,
                    smoke: bool = False) -> list[str]:
    common = [
        arg("node-id", node.id),
        arg("peers", topo.peers_arg()),
        arg("tcp-port", topo.tcp_port),
        arg("ib-port", topo.ib_port),
        arg("device", topo.device),
    ]
    if smoke:
        return ["./build/lock_rdma_smoke", *common]
    if "kv_get_percent" in case:
        common.extend(arg(key.replace("_", "-"), case[key]) for key in KV_SETTINGS)
        common.append(arg("kv-shards", case.get("kv_shards", 1)))
        if node.role == "client":
            common.append(arg("local-lock", case.get("local_lock", 0)))
    if node.role == "client":
        common.append(arg("critical-section-ops", case["critical_section_ops"]))
        if case["backend"] == "declock":
            common.append(arg("local-cohort-max", case.get("local_cohort_max", 1)))
        if "latency_sample_capacity" in suite:
            common.append(arg("latency-sample-capacity", suite["latency_sample_capacity"]))
    if node.role == "replica" and suite.get("profile_leader", False):
        common.append(arg("profile-leader", 1))
    if node.role == "replica" and case["backend"] in ("mu", "handoff"):
        common.extend([arg("replication-batch", suite.get("replication_batch", 8)),
                       arg("leader-comm-batch", suite.get("leader_comm_batch", 64))])
    if node.role == "replica" and case["backend"] == "mu":
        common.append(arg("mu-inflight-window", suite.get("mu_inflight_window", 512)))
    if case["backend"] == "handoff":
        common.append(arg("handoff-gc", int(suite.get("handoff_gc", False))))
    if node.role == "client" and case["backend"] == "handoff":
        common.append(arg("handoff-peer-read",
                          int(suite.get("handoff_peer_read", False))))
    if node.role == "replica" and case["backend"] == "handoff":
        common.append(arg("handoff-inflight-window",
                          suite.get("handoff_inflight_window", 512)))
    common += [
        arg("replicas", topo.server_ids()),
        arg("clients", topo.client_ids()),
        arg("backend", case["backend"]),
        arg("locks", case["locks"]),
        arg("outstanding", case["outstanding"]),
        arg("workers", case.get("workers", 1)),
        arg("distribution", case["distribution"]),
        arg("mu-lanes", suite.get("mu_lanes", 1)
            if case["backend"] in ("mu", "handoff") else 1),
        arg("prepared-window", suite.get("prepared_window", 8)),
        arg("warmup-seconds", suite["warmup_seconds"]),
        arg("duration-seconds", suite["duration_seconds"]),
        arg("watchdog-seconds", suite["watchdog_seconds"]),
        arg("seed", suite["seed"] + case["repeat"]),
    ]
    return ["./build/lock_server" if node.role == "replica" else "./build/lock_client",
            *common]

def start_node(remote: Remote, node, remote_dir: str,
               run_name: str, argv: list[str]) -> None:
    folder = f"{remote_dir}/runs/{run_name}"
    cmd = shlex.join(argv)
    script = (f"mkdir -p {shlex.quote(folder)} && cd {shlex.quote(remote_dir)} && "
              f"nohup {cmd} > {shlex.quote(folder + '/node.log')} 2>&1 < /dev/null &")
    # Keep PID and background job in the same remote shell; do not rely on ssh job control.
    launch = (f"mkdir -p {shlex.quote(folder)}; cd {shlex.quote(remote_dir)}; "
              f"nohup {cmd} > {shlex.quote(folder + '/node.log')} 2>&1 < /dev/null "
              f"& echo $! > {shlex.quote(folder + '/pid')}")
    remote.command(node, launch)

def wait_for(remote: Remote, nodes, folder: str, token: str, timeout: float) -> None:
    """Poll all nodes concurrently and report early startup failures."""
    deadline = time.monotonic() + timeout
    log = shlex.quote(folder + "/node.log")
    pid = shlex.quote(folder + "/pid")
    match = shlex.quote(token)

    def probe(node):
        script = (
            f"if test -f {log}; then "
            f"if grep -q '^ERROR ' {log}; then grep -m 1 '^ERROR ' {log}; "
            f"elif grep -Fq -- {match} {log}; then echo READY; "
            f"elif test -f {pid} && ! kill -0 \"$(cat {pid})\" 2>/dev/null; "
            f"then echo EXITED; tail -n 3 {log}; "
            f"else echo PENDING; fi; "
            f"else echo PENDING; fi"
        )
        return node.id, remote.command(node, script, check=False).strip()

    while time.monotonic() < deadline:
        with ThreadPoolExecutor(max_workers=max(1, len(nodes))) as pool:
            statuses = list(pool.map(probe, nodes))
        pending = []
        for node_id, status in statuses:
            if status == "READY":
                continue
            if status.startswith("ERROR ") or status.startswith("EXITED"):
                raise RuntimeError(f"node {node_id}: {status}")
            pending.append(node_id)
        if not pending or remote.dry_run:
            return
        time.sleep(1)
    raise TimeoutError(f"waiting for {token}; pending nodes: {pending}")


def kill_node(remote: Remote, node, folder: str) -> None:
    script = (f"if test -f {shlex.quote(folder + '/pid')}; then "
              f"pid=$(cat {shlex.quote(folder + '/pid')}); "
              f"kill \"$pid\" 2>/dev/null || true; fi")
    remote.command(node, script, check=False)

def parse_client_results(clients, logs, suite, case):
    for node_id, log in logs.items():
        if any(line.startswith("ERROR ") for line in log.splitlines()):
            raise RuntimeError(f"node {node_id} reported a runtime error")
    results = []
    for node_id in clients:
        log = logs[node_id]
        found = [line.split("RESULT ", 1)[1] for line in log.splitlines()
                 if line.startswith("RESULT ")]
        if len(found) != 1:
            raise ValueError(f"node {node_id} did not emit exactly one RESULT")
        record = json.loads(found[0])
        if (record.get("node") != node_id or
            record.get("backend") != case["backend"] or
            record.get("workers") != case.get("workers", 1) or
            record.get("outstanding_per_worker") != case["outstanding"] or
            record.get("locks") != case["locks"] or
            record.get("critical_section_ops") != case["critical_section_ops"] or
            record.get("handoff_gc") != int(case["backend"] == "handoff" and
                                             suite.get("handoff_gc", False))):
            raise ValueError(f"invalid result identity from node {node_id}")
        if record.get("measurement_seconds", 0) <= 0:
            raise ValueError(f"invalid measurement duration from node {node_id}")
        count = record.get("completed")
        if type(count) is not int or count < 0:
            raise ValueError(f"invalid completion count from node {node_id}")
        if case["backend"] == "declock":
            cap = case.get("local_cohort_max", 1)
            local, remote = record.get("local_pairs_total"), record.get("remote_pairs_total")
            if (record.get("local_cohort_max") != cap or type(local) is not int or type(remote) is not int
                    or min(local, remote) < 0 or local > remote * (cap - 1) or count > local + remote):
                raise ValueError(f"invalid DecLock cohort accounting from node {node_id}")
        # An exclusive tail contender may drain only after the measured window.
        if count == 0 and case["backend"] not in ("declock", "shiftlock"):
            raise ValueError(f"no completed pairs from node {node_id}")
        if "kv_get_percent" in case:
            gets, sets = record.get("gets"), record.get("sets")
            if (any(record.get(k) != case[k] for k in KV_SETTINGS) or
                    type(gets) is not int or type(sets) is not int or min(gets, sets) < 0 or
                    gets + sets != record["completed"] or
                    (case["kv_get_percent"] == 0 and gets) or
                    (case["kv_get_percent"] == 100 and sets)):
                raise ValueError(f"invalid KV result from node {node_id}")
        if (record.get("latency_samples") != record["completed"] or
                record.get("latency_sample_capacity") != suite["latency_sample_capacity"] or
                record["completed"] > record["latency_sample_capacity"]):
            raise ValueError(f"invalid latency sample accounting from node {node_id}")
        results.append(record)
    return results

def run_case(remote: Remote, topo: Topology, suite: dict, case: dict,
             remote_dir: str, output_dir: pathlib.Path, smoke: bool = False) -> dict:
    name = ("smoke" if smoke else
            f"{case['backend']}-{case['distribution']}-k{case.get('workers', 1)}-w{case['outstanding']}"
            f"-l{case['locks']}-cs{case['critical_section_ops']}-gc{case['handoff_gc']}-r{case['repeat']}")
    if "kv_get_percent" in case:
        name += f"-get{case['kv_get_percent']}-key{case['key_bytes']}-value{case['value_bytes']}"
    if "kv_get_percent" in case:
        name += f"-shards{case.get('kv_shards', 1)}-local{case.get('local_lock', 0)}"
    if case.get("local_cohort_max", 1) > 1:
        name += f"-cohort{case['local_cohort_max']}"
    folder = f"{remote_dir}/runs/{name}"
    result_dir = output_dir / name
    result_dir.mkdir(parents=True, exist_ok=True)
    manifest = dict(case=case, name=name, valid=False, error=None,
                    nodes=[n.id for n in topo.nodes])
    if remote.dry_run:
        for node in topo.nodes:
            start_node(remote, node, remote_dir, name,
                       process_command(topo, node, suite, case, smoke))
        manifest["dry_run"] = True
        (result_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        return manifest
    try:
        remote.parallel(topo.nodes, lambda node: start_node(
            remote, node, remote_dir, name, process_command(topo, node, suite, case, smoke)))
        wait_for(remote, topo.nodes, folder, "RDMA_SMOKE_OK" if smoke else "READY node=",
                 min(120, suite.get("watchdog_seconds", 90)))
        if not smoke:
            duration = (suite["warmup_seconds"] + suite["duration_seconds"] +
                        suite["watchdog_seconds"])
            wait_for(remote, tuple(topo.by_id(n) for n in topo.clients),
                     folder, "RESULT ", duration)
        if not smoke:
            # Fetch all eight logs concurrently; serial SSH calls dominate short trials.
            with ThreadPoolExecutor(max_workers=len(topo.nodes)) as pool:
                logs = dict(zip(
                    (n.id for n in topo.nodes),
                    pool.map(lambda n: remote.command(
                        n, f"cat {shlex.quote(folder + '/node.log')}"), topo.nodes)))
            results = parse_client_results(topo.clients, logs, suite, case)
            manifest["client_results"] = results
            if suite.get("profile_leader", False) and case["backend"] in ("mu", "handoff"):
                prefix = ("LEADER_PROFILE " if case["backend"] == "mu"
                          else "HANDOFF_PROFILE ")
                manifest["leader_profile"] = [
                    line for line in logs[topo.replicas[0]].splitlines()
                    if line.startswith(prefix)]
            manifest["summary"] = summarize(case, results)
            if case["backend"] == "declock":
                manifest["summary"]["local_cohort_max"] = case["local_cohort_max"]
                for field in ("local_pairs_total", "remote_pairs_total"):
                    manifest["summary"][field] = sum(r[field] for r in results)
            if "kv_get_percent" in case:
                manifest["summary"].update({key: case[key] for key in KV_SETTINGS})
                manifest["summary"].update({key: sum(r[key] for r in results) for key in ("gets", "sets")})
            manifest["total_completed"] = manifest["summary"]["completed"]
            manifest["aggregate_goodput_pairs_per_second"] = (
                manifest["summary"]["aggregate_pairs_per_second"])
        manifest["valid"] = True
    except Exception as exc:
        manifest["error"] = str(exc)
        raise
    finally:
        # Parallelize collection and cleanup across hosts to keep fast sweeps fast.
        with ThreadPoolExecutor(max_workers=len(topo.nodes)) as pool:
            tasks = [(node, pool.submit(remote.collect, node, folder + "/node.log",
                                       result_dir / f"node-{node.id}.log"))
                     for node in topo.nodes]
            for node, task in tasks:
                try:
                    task.result()
                except Exception as exc:
                    manifest.setdefault("collection_errors", []).append(
                        f"node {node.id}: {exc}")
        with ThreadPoolExecutor(max_workers=len(topo.nodes)) as pool:
            tasks = [(node, pool.submit(kill_node, remote, node, folder))
                     for node in topo.nodes]
            for node, task in tasks:
                try:
                    task.result()
                except Exception as exc:
                    manifest.setdefault("cleanup_errors", []).append(
                        f"node {node.id}: {exc}")
        if manifest.get("collection_errors") or manifest.get("cleanup_errors"):
            manifest["valid"] = False
        (result_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest

def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--topology", type=pathlib.Path,
                    default=ROOT / "experiments/topologies/apt8.json")
    ap.add_argument("--suite", type=pathlib.Path,
                    default=ROOT / "experiments/suites/quick.json")
    ap.add_argument("--ssh-user", default=None)
    ap.add_argument("--identity", default=None)
    ap.add_argument("--remote-dir", default=None)
    ap.add_argument("--skip-deploy", action="store_true")
    ap.add_argument("--skip-build", action="store_true")
    ap.add_argument("--smoke", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--only-backend", choices=BACKENDS)
    ap.add_argument("--local-cohort-max", type=int, choices=range(1, 17), metavar="1..16",
                    help="Maximum same-host operations per DecLock acquisition (default 1)")
    ap.add_argument("--max-trials", type=int)
    ap.add_argument("--locks", type=int, choices=range(1, 1001),
                    metavar="1..10000", help="Override number of locks")
    ap.add_argument("--critical-section-ops", type=int, choices=(0, 1),
                    help="0: immediate release; 1: one completed 8-byte WRITE (default)")
    ap.add_argument("--warmup-seconds", type=int, help="Override suite warmup")
    ap.add_argument("--kv-get-percent", type=int, metavar="0..100",
                    help="Enable indexed KV and set the percentage of GET operations")
    ap.add_argument("--key-bytes", type=int, help="Binary KV key length")
    ap.add_argument("--value-bytes", type=int, help="Binary KV value length")
    ap.add_argument("--duration-seconds", type=int, help="Override suite measurement")
    ap.add_argument("--latency-sample-capacity", type=int,
                    help="Exact samples preallocated per client (default 1.5M per measurement second)")
    ap.add_argument("--repetitions", type=int, help="Override suite repetitions")
    ap.add_argument("--show-clients", action="store_true",
                    help="Print per-client throughput and latency details")
    ap.add_argument("--profile-leader", action="store_true",
                    help="Print one-second Mu leader diagnostics during the trial")
    ap.add_argument("--mu-inflight-window", type=int,
                    help="Mu leader log in-flight limit (1..512; default 512)")
    ap.add_argument("--handoff-inflight-window", type=int,
                    help="Handoff leader log in-flight limit (1..512; default 512)")
    ap.add_argument("--handoff-gc", type=int, choices=(0, 1),
                    help="NEXT reclamation and exact-ID GC batches (default 0)")
    ap.add_argument("--handoff-peer-read", type=int, choices=(0, 1),
                    help="Race one bounded predecessor READ with HANDOFF (default 0)")
    ap.add_argument("--replication-batch", type=int, choices=range(1, 17),
                    help="Maximum opportunistic compact log entries per WRITE (default 8)")
    ap.add_argument("--leader-comm-batch", type=int, choices=range(1, 65),
                    help="Maximum per-QP SEND/receive repost chain (default 64)")
    ap.add_argument("--mu-lanes", type=int, choices=range(1, 9),
                    help="Independent Mu/handoff replication lanes (1..8; default 1)")
    args = ap.parse_args()
    topo = Topology.load(args.topology)
    suite = json.loads(args.suite.read_text())
    if args.locks is not None:
        suite["locks"] = args.locks
    if args.critical_section_ops is not None:
        suite["critical_section_ops"] = args.critical_section_ops
    suite.setdefault("critical_section_ops", 1)
    if args.local_cohort_max is not None:
        suite["local_cohort_max"] = args.local_cohort_max
    if args.kv_get_percent is not None:
        suite["kv_get_percentages"] = [args.kv_get_percent]
    for key in ("key_bytes", "value_bytes"):
        if getattr(args, key) is not None:
            if "kv_get_percentages" not in suite:
                ap.error("key/value widths require a KV workload")
            suite[key] = getattr(args, key)
    if not args.smoke:
        # Validate the workload before any remote deployment.
        next(cases(suite), None)
    if args.profile_leader:
        suite["profile_leader"] = True
    for key, maximum, default in (("replication_batch", 16, 8),
                                  ("leader_comm_batch", 64, 64)):
        override = getattr(args, key)
        if override is not None:
            suite[key] = override
        if not 1 <= suite.get(key, default) <= maximum:
            raise ValueError(f"{key} must be 1..{maximum}")
    if args.mu_inflight_window is not None:
        suite["mu_inflight_window"] = args.mu_inflight_window
    if not 1 <= suite.get("mu_inflight_window", 512) <= 512:
        raise ValueError("mu_inflight_window must be 1..512")
    if args.handoff_inflight_window is not None:
        suite["handoff_inflight_window"] = args.handoff_inflight_window
    if args.mu_lanes is not None:
        suite["mu_lanes"] = args.mu_lanes
    if args.handoff_gc is not None:
        suite["handoff_gc"] = bool(args.handoff_gc)
    suite.setdefault("handoff_gc", False)
    if type(suite["handoff_gc"]) is not bool:
        raise ValueError("handoff_gc must be boolean")
    if args.handoff_peer_read is not None:
        suite["handoff_peer_read"] = bool(args.handoff_peer_read)
    if suite.get("handoff_peer_read", False) not in (False, True):
        raise ValueError("handoff_peer_read must be boolean")
    if not 1 <= suite.get("handoff_inflight_window", 512) <= 512:
        raise ValueError("handoff_inflight_window must be 1..512")
    for key in ("warmup_seconds", "duration_seconds", "repetitions"):
        override = getattr(args, key)
        if override is not None:
            suite[key] = override
    if suite["warmup_seconds"] < 0 or suite["duration_seconds"] < 1 or suite["repetitions"] < 1:
        raise ValueError("warmup must be >=0; duration and repetitions must be >=1")
    if args.latency_sample_capacity is not None:
        suite["latency_sample_capacity"] = args.latency_sample_capacity
    suite.setdefault("latency_sample_capacity", 1500000 * suite["duration_seconds"])
    capacity = suite["latency_sample_capacity"]
    if type(capacity) is not int or not 1 <= capacity <= 64000000:
        raise ValueError("latency_sample_capacity must be an integer in 1..64000000")
    if suite["replicas"] != len(topo.replicas):
        raise ValueError("suite replica count does not match topology")
    if not 1 <= suite.get("mu_lanes", 1) <= 8:
        raise ValueError("mu_lanes must be 1..8")
    commit = sha()
    remote_dir = args.remote_dir or f"/tmp/lock-{commit[:12]}"
    if not remote_dir.startswith("/tmp/lock-"):
        raise ValueError("remote_dir must start with /tmp/lock- for safe cleanup")
    user = args.ssh_user or topo.ssh_user
    remote = Remote(user, args.identity, args.dry_run,
                    local_node_id=topo.controller_node_id)
    timestamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    output_dir = ROOT / "results" / f"{timestamp}-{uuid.uuid4().hex[:8]}"
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "suite.json").write_text(json.dumps(suite, indent=2) + "\n")
    (output_dir / "topology.json").write_text(args.topology.read_text())
    (output_dir / "source.json").write_text(
        json.dumps({"commit": commit, "remote_dir": remote_dir,
                    "controller_node_id": topo.controller_node_id,
                    "ssh_user": user}, indent=2) + "\n")
    if not args.skip_deploy:
        remote.parallel(topo.nodes, lambda n: remote.deploy(n, ROOT, remote_dir))
    if not args.skip_build:
        def build(node):
            cmd = (f"cd {shlex.quote(remote_dir)} && "
                   f"CXX=$(command -v g++-10 || command -v c++) "
                   f"cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DLOCK_WITH_RDMA=ON "
                   f"&& cmake --build build -j 4")
            remote.command(node, cmd)
        remote.parallel(topo.nodes, build)
    all_cases = [{}] if args.smoke else list(cases(suite))
    if args.only_backend and not args.smoke:
        all_cases = [c for c in all_cases if c["backend"] == args.only_backend]
    if args.max_trials:
        all_cases = all_cases[:args.max_trials]
    print(f"PLAN trials={len(all_cases)} warmup={suite['warmup_seconds']}s "
          f"measurement={suite['duration_seconds']}s repetitions={suite['repetitions']}",
          flush=True)
    valid = []
    with (output_dir / "summary.csv").open("w", newline="") as output:
        fields = SUMMARY_FIELDS
        if any(c.get("backend") == "declock" for c in all_cases):
            fields += ("local_cohort_max", "local_pairs_total", "remote_pairs_total")
        if "kv_get_percentages" in suite and not args.smoke:
            fields += (*KV_SETTINGS, "gets", "sets")
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        output.flush()
        for case in all_cases:
            print("RUN", json.dumps(case), flush=True)
            record = run_case(remote, topo, suite, case, remote_dir, output_dir, args.smoke)
            if not remote.dry_run and not record["valid"]:
                raise RuntimeError(f"invalid run: {record['name']}")
            valid.append(record)
            if "summary" in record:
                writer.writerow(record["summary"])
                output.flush()
                print("METRICS", format_summary(record["summary"]), flush=True)
                for line in record.get("leader_profile", []):
                    print(line, flush=True)
                if args.show_clients:
                    for client in record["client_results"]:
                        print("  CLIENT", format_client(client), flush=True)
    print("SUMMARY_CSV", output_dir / "summary.csv")
    print("OUTPUT", output_dir)
    print("VALID_TRIALS", len(valid))
    return 0

if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print("ERROR", exc, file=sys.stderr)
        sys.exit(1)

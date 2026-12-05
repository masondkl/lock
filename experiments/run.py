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
from contextlib import ExitStack
from dataclasses import replace

from cluster import Remote, Topology
from recovery_control import ClientCrashControl, FollowerCrashControl, RecoveryControl
from metrics import SUMMARY_FIELDS, summarize, format_summary, format_client

ROOT = pathlib.Path(__file__).resolve().parents[1]
BOOTSTRAP = ROOT / "experiments/bootstrap_cloudlab.sh"
RESOURCE_MODES = ("off", "poll", "profile")
MAX_BENCHMARK_LOCKS = 100_000
EXCLUSIVE_BACKENDS = {"declock": "declock_cql", "shiftlock": "shiftlock_rc_cas"}

def sha() -> str:
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()

def exclusive_tuning(suite: dict, backend: str) -> dict:
    tuning = {"read_atomic_depth": suite.get("read_atomic_depth", 1)}
    if backend == "declock":
        tuning["cql_prefetch"] = suite.get("cql_prefetch", "successor")
    if backend == "shiftlock":
        tuning["shift_retry_base_ns"] = suite.get("shift_retry_base_ns", 1000)
    return tuning


def cases(suite: dict):
    allowed = {"cas", "mu", "handoff", *EXCLUSIVE_BACKENDS}
    if set(suite["backends"]) - allowed:
        raise ValueError("unknown backend")
    for key, bounds in (("read_atomic_depth", (1, 16)), ("shift_retry_base_ns", (0, 1000000))):
        if key in suite and (type(suite[key]) is not int or not bounds[0] <= suite[key] <= bounds[1]):
            raise ValueError(f"{key} must be an integer in {bounds[0]}..{bounds[1]}")
    if suite.get("cql_prefetch", "successor") not in ("successor", "ring"):
        raise ValueError("cql_prefetch must be successor or ring")
    locks = suite["locks"]
    critical_section_ops = suite.get("critical_section_ops", 1)
    if type(locks) is not int or not 1 <= locks <= MAX_BENCHMARK_LOCKS:
        raise ValueError(f"locks must be an integer in 1..{MAX_BENCHMARK_LOCKS}")
    if type(critical_section_ops) is not int or critical_section_ops not in (0, 1):
        raise ValueError("critical_section_ops must be 0 or 1")
    for backend, distribution, workers, outstanding, repeat in itertools.product(
            suite["backends"], suite["distributions"], suite.get("workers", [1]),
            suite["outstanding"], range(suite["repetitions"])):
        if outstanding < 1 or outstanding > 512:
            raise ValueError("outstanding must be 1..512")
        if distribution not in ("twitter14","twitter53"):
            raise ValueError("unsupported lock distribution")
        if workers < 1 or workers > 16 or workers * outstanding > 512:
            raise ValueError("logical workers * outstanding must be 1..512")
        if backend in EXCLUSIVE_BACKENDS and (critical_section_ops or workers * outstanding > 256):
            raise ValueError("exclusive baselines require an empty critical section and at most 256 slots per client")
        case = dict(backend=backend, distribution=distribution,
                    workers=workers, outstanding=outstanding, repeat=repeat,
                    locks=locks, critical_section_ops=critical_section_ops,
                    handoff_gc=int(backend == "handoff" and suite.get("handoff_gc", False)),
                    handoff_read_percent=suite.get("handoff_read_percent", 0),
                    handoff_local_cohort_max=suite.get("handoff_local_cohort_max", 0))
        if modes := suite.get("resource_modes"):
            # Adjacent modes use the same workload seed. Rotate their order across repeats.
            offset = repeat % len(modes)
            for mode in modes[offset:] + modes[:offset]:
                yield dict(case, resource_mode=mode)
        else:
            yield case

def arg(name: str, value) -> str:
    return f"--{name}={value}"


def validate_resource_modes(suite: dict) -> None:
    if "resource_modes" not in suite:
        return
    modes = suite["resource_modes"]
    if (not isinstance(modes, list) or not modes or
            any(mode not in RESOURCE_MODES for mode in modes) or len(set(modes)) != len(modes)):
        raise ValueError("resource_modes must list distinct modes from off, poll, profile")
    if (suite.get("profile_leader", False) or suite.get("handoff_recovery_trace", False) or
            any(value is not None for key, value in (suite.get("fixed_handoff") or {}).items()
                if key.endswith("_crash_ms"))):
        raise ValueError("resource experiments require steady-state trials with no other diagnostics")
    if "profile" in modes and set(suite["backends"]) - {"mu", "handoff"}:
        raise ValueError("leader profiling requires Mu or Handoff")
    interval = suite.get("resource_poll_ms", 1000)
    if (type(interval) is not int or not 250 <= interval <= 2000 or
            ("poll" in modes and suite["duration_seconds"] * 1000 < 2 * interval + 500)):
        raise ValueError("resource polling needs a 250..2000 ms interval and a longer measurement window")
    cpu = suite.get("resource_cpu")
    if cpu is not None and (type(cpu) is not int or cpu < 0):
        raise ValueError("resource_cpu must be a nonnegative CPU ID")


def validate_fixed_handoff(topo: Topology, suite: dict) -> None:
    config = suite.get("fixed_handoff")
    read_percent = suite.get("handoff_read_percent", 0)
    cohort_max = suite.get("handoff_local_cohort_max", 0)
    if type(read_percent) is not int or not 0 <= read_percent <= 100:
        raise ValueError("handoff_read_percent must be an integer in 0..100")
    if type(cohort_max) is not int or not 0 <= cohort_max <= 16:
        raise ValueError("handoff_local_cohort_max must be an integer in 0..16")
    if read_percent and (config is None or suite.get("critical_section_ops", 1) != 1):
        raise ValueError("protected reads require fixed Handoff and critical_section_ops=1")
    if cohort_max and (config is None or (suite.get("critical_section_ops", 1) != 0 and not read_percent)):
        raise ValueError("Handoff local cohorts require fixed deadlines and an empty or read workload")
    marker_batch = suite.get("handoff_marker_batch", 1)
    if type(marker_batch) is not int or not 1 <= marker_batch <= 16:
        raise ValueError("handoff_marker_batch must be an integer in 1..16")
    trace = suite.get("handoff_recovery_trace", False)
    if type(trace) is not bool:
        raise ValueError("handoff_recovery_trace must be a boolean")
    if config is None:
        if trace:
            raise ValueError("recovery traces require fixed Handoff")
        if marker_batch != 1:
            raise ValueError("marker batching requires fixed Handoff")
        return
    if (not isinstance(config, dict) or suite["backends"] != ["handoff"] or
            len(topo.replicas) != 3 or
            suite.get("handoff_inflight_window", 512) > 256 or
            suite.get("handoff_gc", False) or suite.get("handoff_peer_read", False)):
        raise ValueError("fixed Handoff requires three replicas, at most 256 inflight, no GC or peer READ")
    for key in ("lease_us", "clock_error_us", "work_bound_us"):
        if type(config.get(key)) is not int or config[key] < 0:
            raise ValueError(f"fixed_handoff.{key} must be a nonnegative integer")
    if (config["work_bound_us"] == 0 or
            config["lease_us"] <= 2 * config["clock_error_us"] + config["work_bound_us"]):
        raise ValueError("fixed Handoff lease must exceed twice the clock error plus the work bound")
    if config.get("policy", "push") not in ("push", "leader"):
        raise ValueError("fixed Handoff policy must be push or leader")
    if config.get("release_markers", "all") not in ("all", "leader"):
        raise ValueError("fixed Handoff release_markers must be all or leader")
    if type(config.get("frontier_coalescing", True)) is not bool:
        raise ValueError("fixed Handoff frontier_coalescing must be a boolean")
    for key in ("retirement_helper", "batch_release_acks"):
        if type(config.get(key, False)) is not bool:
            raise ValueError(f"fixed Handoff {key} must be a boolean")
    for key in ("leader_crash_ms", "client_crash_ms", "follower_crash_ms"):
        delay = config.get(key)
        if delay is not None and (type(delay) is not int or
                not 0 < delay < 1000 * (suite["warmup_seconds"] + suite["duration_seconds"])):
            raise ValueError(f"{key} must be inside the trial")
    if config.get("client_crash_ms") is not None and (
            config.get("victim") not in topo.clients or len(topo.clients) < 2):
        raise ValueError("client crash requires a victim and at least one surviving client")
    if config.get("follower_crash_ms") is not None and any(
            config.get(key) is not None for key in ("leader_crash_ms", "client_crash_ms")):
        raise ValueError("follower crash must run on its own")


def leader_profile_enabled(suite: dict, case: dict) -> bool:
    return suite.get("profile_leader", False) or case.get("resource_mode") == "profile"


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
    if case["backend"] in EXCLUSIVE_BACKENDS:
        return ["./build/lock_exclusive_bench", arg("id", node.id), arg("peers", topo.peers_arg()),
                arg("port", topo.tcp_port), arg("ib-port", topo.ib_port), arg("device", topo.device),
                arg("memory-node", topo.replicas[0]), arg("backend", case["backend"]),
                arg("workers", case["workers"]), arg("outstanding", case["outstanding"]),
                arg("locks", case["locks"]), arg("distribution", case["distribution"]),
                arg("warmup-seconds", suite["warmup_seconds"]), arg("seconds", suite["duration_seconds"]),
                arg("timeout-seconds", suite["watchdog_seconds"]), arg("seed", suite["seed"] + case["repeat"]),
                arg("memory-mib", suite.get("server_memory_mib", 512)),
                arg("latency-sample-capacity", suite["latency_sample_capacity"]),
                *(arg(key.replace("_", "-"), value)
                  for key, value in exclusive_tuning(suite, case["backend"]).items())]
    if suite.get("kv"): common.append(arg("kv", 1))
    if node.role == "client":
        common.append(arg("critical-section-ops", case["critical_section_ops"]))
        if "latency_sample_capacity" in suite:
            common.append(arg("latency-sample-capacity", suite["latency_sample_capacity"]))
    if node.role == "replica" and "server_memory_mib" in suite:
        common.append(arg("memory-mib", suite["server_memory_mib"]))
    if node.role == "replica" and leader_profile_enabled(suite, case):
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
    if "fixed_handoff" in suite and case["backend"] == "handoff":
        fixed = suite["fixed_handoff"]
        if "handoff_epoch_us" in case:
            common.append(arg("handoff-epoch-us", case["handoff_epoch_us"]))
        for key in ("lease_us", "clock_error_us", "work_bound_us"):
            common.append(arg("handoff-" + key.replace("_", "-"), fixed[key]))
        common.append(arg("handoff-leader-mediated", int(fixed.get("policy") == "leader")))
        common.append(arg("handoff-batch-release-acks", int(fixed.get("batch_release_acks", False))))
        if node.role == "replica":
            common.append(arg("handoff-frontier-coalescing", int(fixed.get("frontier_coalescing", True))))
            common.append(arg("handoff-retirement-helper", int(fixed.get("retirement_helper", False))))
        if node.role == "client":
            common.append(arg("handoff-marker-batch", suite.get("handoff_marker_batch", 1)))
            common.append(arg("handoff-release-markers", fixed.get("release_markers", "all")))
            common.append(arg("handoff-read-percent", case.get("handoff_read_percent", 0)))
            common.append(arg("handoff-local-cohort-max", case.get("handoff_local_cohort_max", 0)))
            if suite.get("handoff_recovery_trace", False):
                common.append(arg("handoff-recovery-trace", 1))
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

def rdma_memlock_kib(node, smoke: bool = False, server_memory_mib: int = 512) -> int:
    return (128 if smoke or node.role == "client" else server_memory_mib) * 1024


def start_node(remote: Remote, node, remote_dir: str,
               run_name: str, argv: list[str], smoke: bool = False,
               server_memory_mib: int = 512) -> None:
    folder = f"{remote_dir}/runs/{run_name}"
    cmd = shlex.join(argv)
    launch_process(remote, node, remote_dir, folder, cmd, "node.log", "pid",
                   memlock_kib=rdma_memlock_kib(node, smoke, server_memory_mib))


def launch_process(remote, node, remote_dir, folder, cmd, log, pid, *, memlock_kib=None):
    memlock = (f"source experiments/rdma_memlock.sh && ensure_rdma_memlock {memlock_kib} || exit; "
               if memlock_kib is not None else "")
    launch = (f"mkdir -p {shlex.quote(folder)} && cd {shlex.quote(remote_dir)} || exit; "
              f"{memlock}"
              f"nohup {cmd} > {shlex.quote(folder + '/' + log)} 2>&1 < /dev/null "
              f"& echo $! > {shlex.quote(folder + '/' + pid)}")
    remote.command(node, launch)


def start_resource_poll(remote, topo, node, remote_dir, folder, suite):
    timeout = min(120, suite["watchdog_seconds"]) + suite["warmup_seconds"] + suite["duration_seconds"] + 10
    command = ["python3", "experiments/resource_poll.py", folder, "--device", topo.device,
               "--port", str(topo.ib_port), "--interval-ms", str(suite.get("resource_poll_ms", 1000)),
               "--timeout", str(timeout)]
    if suite.get("resource_cpu") is not None:
        command += ["--cpu", str(suite["resource_cpu"])]
    launch_process(remote, node, remote_dir, folder, shlex.join(command), "resource.log", "resource.pid")


def collect_resource_poll(remote, node, folder, result_dir):
    # Stop after clients report results. The sidecar flushes once and renames the completed file.
    stop, data, pid = (shlex.quote(f"{folder}/{file}")
                       for file in ("resource.stop", "resource.json", "resource.pid"))
    try:
        remote.command(node, f'touch {stop} && for i in {{1..40}}; do '
                             f'if test -f {data}; then exit 0; fi; '
                             f'if ! test -f {pid} || ! kill -0 "$(cat {pid})" 2>/dev/null; then break; fi; '
                             f'sleep .1; done; test -f {data}', operation="stop resource collector")
        path = result_dir / f"resource-{node.id}.json"
        remote.collect(node, folder + "/resource.json", path)
        record = json.loads(path.read_text())
        return record.get("error")
    except Exception as exc:
        try:
            remote.collect(node, folder + "/resource.log", result_dir / f"resource-{node.id}.log")
        except Exception:
            pass
        return str(exc)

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


def bootstrap_node(remote: Remote, node, script: str, build: bool) -> str:
    mode = "--build" if build else "--runtime"
    if remote.dry_run:
        print(f"DRY RUN: check dependencies on node {node.id} ({mode})", flush=True)
        return "/usr/bin/c++"
    output = remote.command(node, shlex.join(["bash", "-c", script, "cloudlab-bootstrap", mode]),
                            timeout=900, operation="dependency setup")
    if not build:
        return ""
    compiler = next((line[4:] for line in output.splitlines() if line.startswith("CXX=")), "")
    if not compiler.startswith("/"):
        raise RuntimeError("dependency setup did not return an absolute C++ compiler path")
    return compiler


def build_command(remote_dir: str, compiler: str) -> str:
    return (f"cd {shlex.quote(remote_dir)} && "
            + shlex.join(["cmake", "-S", ".", "-B", "build", "-DCMAKE_BUILD_TYPE=Release",
                          "-DLOCK_WITH_RDMA=ON", f"-DCMAKE_CXX_COMPILER={compiler}"])
            + " && cmake --build build -j 4"
            + " && (test -x build/lock_server && test -x build/lock_client && test -x build/lock_rdma_smoke"
            + " || { echo 'RDMA targets missing. Check CMake output and libibverbs.' >&2; exit 1; })")


def launch_trial(remote, topo, suite, case, remote_dir, folder, name, smoke):
    fixed = suite.get("fixed_handoff", {}) if not smoke else {}
    server_mib = suite.get("server_memory_mib", 512)
    leader_delay = fixed.get("leader_crash_ms")
    client_delay = fixed.get("client_crash_ms")
    follower_delay = fixed.get("follower_crash_ms")
    if leader_delay is None and client_delay is None and follower_delay is None:
        if case.get("resource_mode") == "poll":
            remote.parallel(topo.nodes, lambda node: start_resource_poll(
                remote, topo, node, remote_dir, folder, suite))
        remote.parallel(topo.nodes, lambda node: start_node(
            remote, node, remote_dir, name, process_command(topo, node, suite, case, smoke), smoke, server_mib))
        wait_for(remote, topo.nodes, folder, "RDMA_SMOKE_OK" if smoke else "READY node=",
                 min(120, suite.get("watchdog_seconds", 90)))
        return {}

    target = topo.by_id(topo.controller_node_id).rdma_ip
    timeout = min(120, suite.get("watchdog_seconds", 90))
    with ExitStack() as stack:
        leader = stack.enter_context(RecoveryControl(target, topo.replicas, leader_delay, timeout)) if leader_delay else None
        client = stack.enter_context(ClientCrashControl(target, fixed["victim"], client_delay, timeout)) if client_delay else None
        follower = stack.enter_context(
            FollowerCrashControl(target, topo.replicas[1], follower_delay, timeout)
        ) if follower_delay else None
        participants = {}
        for control in (leader, client, follower):
            if control:
                participants.update((node, control) for node in control.participants)

        def launch(node):
            argv = process_command(topo, node, suite, case, smoke)
            control = participants.get(node.id)
            if control:
                cmd = shlex.join(control.agent_command(node.id, folder, argv))
                launch_process(remote, node, remote_dir, folder, cmd, "control.log", "launcher.pid",
                               memlock_kib=rdma_memlock_kib(node, server_memory_mib=server_mib))
            else:
                start_node(remote, node, remote_dir, name, argv, server_memory_mib=server_mib)

        remote.parallel(topo.nodes, launch)
        for control in (leader, client, follower):
            if control:
                control.arm()
        # Run both timers concurrently. Either fault can happen first.
        with ThreadPoolExecutor(max_workers=2) as pool:
            events = {}
            if leader:
                events["leader"] = pool.submit(leader.crash_and_promote)
            if client:
                events["client"] = pool.submit(client.crash)
            if follower:
                events["follower"] = pool.submit(follower.crash)
            injection = {kind: event.result() for kind, event in events.items()}
        return injection

def follower_progress(clients: list[dict], kill_ns: int) -> dict:
    # Use full buckets starting 500 ms after injection so pre-fault samples
    # and brief bursts at the crash boundary cannot satisfy the check.
    start = kill_ns + 500_000_000
    end = start + 500_000_000
    completed = {}
    for record in clients:
        trace = record["completion_trace"]
        buckets = trace["buckets"]
        origin, width = trace["start_unix_ns"], trace["bucket_ns"]
        first = max(0, (start - origin + width - 1) // width)
        last = min(len(buckets), (end - origin) // width)
        completed[str(record["node"])] = sum(buckets[first:last]) if last > first else 0
    return {"window_start_ms": 500, "window_end_ms": 1000, "completed_by_client": completed,
            "passed": bool(completed) and all(completed.values())}


def run_case(remote: Remote, topo: Topology, suite: dict, case: dict,
             remote_dir: str, output_dir: pathlib.Path, smoke: bool = False) -> dict:
    fixed = suite.get("fixed_handoff", {}) if not smoke else {}
    exclusive = not smoke and case["backend"] in EXCLUSIVE_BACKENDS
    if exclusive:
        # Keep the same clients and use the Handoff leader as the single
        # memory server. Spare replicas do not run idle benchmark clients.
        active = (*topo.replicas[:1], *topo.clients)
        topo = replace(topo, replicas=topo.replicas[:1],
                       nodes=tuple(node for node in topo.nodes if node.id in active))
    if fixed:
        # Every participant, including the future replacement, gets the same
        # epoch. Allow slack for clock offset at startup.
        case = dict(case, handoff_epoch_us=time.time_ns() // 1000 - 1_000_000)
    name = ("smoke" if smoke else
            f"{case['backend']}-{case['distribution']}-k{case.get('workers', 1)}-w{case['outstanding']}"
            f"-l{case['locks']}-cs{case['critical_section_ops']}-gc{case['handoff_gc']}-r{case['repeat']}")
    if mode := case.get("resource_mode"):
        name += f"-{mode}"
    name = f"{name}-{output_dir.name}"
    folder = f"{remote_dir}/runs/{name}"
    result_dir = output_dir / name
    result_dir.mkdir(parents=True, exist_ok=True)
    manifest = dict(case=case, name=name, valid=False, error=None,
                    nodes=[n.id for n in topo.nodes])
    if exclusive:
        manifest["memory_node"] = topo.replicas[0]
    if remote.dry_run:
        for node in topo.nodes:
            if case.get("resource_mode") == "poll":
                start_resource_poll(remote, topo, node, remote_dir, folder, suite)
            start_node(remote, node, remote_dir, name,
                       process_command(topo, node, suite, case, smoke), smoke, suite.get("server_memory_mib", 512))
        manifest["dry_run"] = True
        (result_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        return manifest
    supervisors = (set(topo.replicas) if fixed.get("leader_crash_ms") else set())
    if fixed.get("client_crash_ms"):
        supervisors.add(fixed["victim"])
    if fixed.get("follower_crash_ms"):
        supervisors.add(topo.replicas[1])
    try:
        injection = launch_trial(remote, topo, suite, case, remote_dir, folder, name, smoke)
        if injection:
            manifest["injection"] = injection
        victim = injection.get("client", {}).get("failed")
        survivors = tuple(n for n in topo.clients if n != victim)
        if "leader" in injection:
            wait_for(remote, (topo.by_id(topo.replicas[1]),), folder,
                     "HANDOFF_RECOVERY_RESULT ", suite["watchdog_seconds"])
        if not smoke:
            duration = (suite["warmup_seconds"] + suite["duration_seconds"] +
                        suite["watchdog_seconds"])
            wait_for(remote, tuple(topo.by_id(n) for n in survivors),
                     folder, "RESULT ", duration)
        if not smoke:
            # Fetch node logs concurrently; serial SSH calls dominate short trials.
            with ThreadPoolExecutor(max_workers=len(topo.nodes)) as pool:
                logs = dict(zip(
                    (n.id for n in topo.nodes),
                    pool.map(lambda n: remote.command(
                        n, f"cat {shlex.quote(folder + '/node.log')}"), topo.nodes)))
            for node_id, log in logs.items():
                if any(line.startswith("ERROR ") for line in log.splitlines()):
                    raise RuntimeError(f"node {node_id} reported a runtime error")
            results = []
            if "leader" in injection:
                prefix = "HANDOFF_RECOVERY_RESULT "
                recovered = [line[len(prefix):] for line in logs[topo.replicas[1]].splitlines()
                             if line.startswith(prefix)]
                if len(recovered) != 1:
                    raise ValueError("replacement must report exactly one completed barrier")
                manifest["recovery"] = json.loads(recovered[0])
            for node_id in survivors:
                log = logs[node_id]
                found = [line.split("RESULT ", 1)[1] for line in log.splitlines()
                         if line.startswith("RESULT ")]
                if len(found) != 1:
                    raise ValueError(f"node {node_id} did not emit exactly one RESULT")
                record = json.loads(found[0])
                if (record.get("marker_batch", 1) != suite.get("handoff_marker_batch", 1) or
                    record.get("release_markers", "all") != fixed.get("release_markers", "all") or
                    record.get("batch_release_acks", 0) != int(fixed.get("batch_release_acks", False)) or
                    record.get("node") != node_id or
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
                if exclusive and (record.get("implementation") != EXCLUSIVE_BACKENDS[case["backend"]] or
                                  record.get("measurement_seconds") != suite["duration_seconds"] or
                                  record.get("distribution") != case["distribution"] or
                                  record.get("seed") != suite["seed"] + case["repeat"] or
                                  any(record.get(key) != value for key, value in
                                      exclusive_tuning(suite, case["backend"]).items())):
                    raise ValueError(f"invalid exclusive benchmark configuration from node {node_id}")
                if suite.get("kv") and (
                        record.get("kv_get_percent") != suite["get_percent"] or record.get("key_bytes") != suite["key_bytes"] or
                        record.get("value_bytes") != suite["width"]-suite["key_bytes"] or
                        record.get("gets", 0) <= 0 or record.get("sets", 0) <= 0 or
                        record["gets"] + record["sets"] != record["completed"]):
                    raise ValueError(f"invalid protected KV accounting from node {node_id}")
                if record.get("completed", 0) <= 0:
                    raise ValueError(f"no completed pairs from node {node_id}")
                read_percent = case.get("handoff_read_percent", 0)
                cohort_max = case.get("handoff_local_cohort_max", 0)
                reads = record.get("protected_reads", 0)
                borrowed_reads = record.get("borrowed_reads", 0)
                borrowed_pairs = record.get("borrowed_pairs", borrowed_reads)
                if (record.get("handoff_read_percent", 0) != read_percent or
                        record.get("handoff_local_cohort_max", 0) != cohort_max or
                        any(type(value) is not int for value in (reads, borrowed_reads, borrowed_pairs)) or
                        not 0 <= borrowed_reads <= reads <= record["completed"] or
                        not borrowed_reads <= borrowed_pairs <= record["completed"] or
                        (case["critical_section_ops"] and borrowed_pairs != borrowed_reads) or
                        (cohort_max <= 1 and borrowed_pairs != 0) or
                        (read_percent == 0 and reads != 0) or
                        (read_percent == 100 and reads != record["completed"])):
                    raise ValueError(f"invalid Handoff read or cohort accounting from node {node_id}")
                if (record.get("latency_samples") != record["completed"] or
                        record.get("latency_sample_capacity") != suite["latency_sample_capacity"] or
                        record["completed"] > record["latency_sample_capacity"]):
                    raise ValueError(f"invalid latency sample accounting from node {node_id}")
                if suite.get("handoff_recovery_trace", False):
                    trace = record.get("completion_trace", {})
                    bins = trace.get("buckets", [])
                    if (trace.get("bucket_ns") != 10_000_000 or not trace.get("start_unix_ns") or
                            len(bins) != record["measurement_seconds"] * 100 or
                            sum(bins) != record["completed"]):
                        raise ValueError(f"invalid recovery trace from node {node_id}")
                results.append(record)
            manifest["client_results"] = results
            if "leader" in injection:
                completed = sum(r.get("completed_after_promotion", 0) for r in results)
                if not completed:
                    raise ValueError("no useful work completed after promotion")
                manifest["recovery"]["completed_after_promotion"] = completed
                lanes = suite.get("mu_lanes", 1)
                if lanes > 1:
                    prefixes = manifest["recovery"]["recovered_per_lane"]
                    if len(prefixes) != lanes or sum(prefixes) != manifest["recovery"]["recovered"]:
                        raise ValueError("inconsistent recovered lane prefixes")
                    rows = [r["completed_per_lane_after_promotion"] for r in results]
                    if any(len(row) != lanes or sum(row) != r["completed_after_promotion"]
                           for row, r in zip(rows, results)):
                        raise ValueError("wrong number of client recovery lane counters")
                    by_lane = [sum(counts) for counts in zip(*rows)]
                    manifest["recovery"]["completed_per_lane_after_promotion"] = by_lane
                    if not all(by_lane[:min(lanes, case["locks"])]):
                        raise ValueError("no useful work after promotion on at least one active lane")
                gaps = [r["promotion_gap_ns"] for r in results if r.get("promotion_gap_ns")]
                if gaps:
                    manifest["recovery"]["max_client_promotion_gap_ns"] = max(gaps)
            if leader_profile_enabled(suite, case) and case["backend"] in ("mu", "handoff"):
                prefix = ("LEADER_PROFILE " if case["backend"] == "mu"
                          else "HANDOFF_PROFILE ")
                manifest["leader_profile"] = [
                    line for line in logs[topo.replicas[0]].splitlines()
                    if line.startswith(prefix)]
                if "leader" in injection:
                    replacement = injection["leader"]["replacement"]
                    manifest["replacement_profile"] = [
                        line for line in logs[replacement].splitlines() if line.startswith(prefix)]
            manifest["summary"] = summarize(case, results)
            manifest["total_completed"] = manifest["summary"]["completed"]
            manifest["aggregate_goodput_pairs_per_second"] = (
                manifest["summary"]["aggregate_pairs_per_second"])
            if "follower" in injection and suite.get("handoff_recovery_trace", False):
                result = follower_progress(results, injection["follower"]["kill_unix_ns"])
                manifest["follower_progress"] = result
                print("FOLLOWER_PROGRESS", json.dumps(result), flush=True)
                if not result["passed"]:
                    raise ValueError("follower crash stalled at least one surviving client in the post-fault window")
        manifest["valid"] = True
    except Exception as exc:
        manifest["error"] = str(exc)
        raise
    finally:
        if case.get("resource_mode") == "poll":
            with ThreadPoolExecutor(max_workers=len(topo.nodes)) as pool:
                errors = list(pool.map(lambda node: collect_resource_poll(remote, node, folder, result_dir),
                                       topo.nodes))
            manifest["resource_errors"] = {str(node.id): error for node, error in zip(topo.nodes, errors)
                                           if error is not None}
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
        for node_id in supervisors:
            node = topo.by_id(node_id)
            try:
                remote.collect(node, folder + "/control.log", result_dir / f"control-{node_id}.log")
            except Exception as exc:
                manifest.setdefault("collection_errors", []).append(str(exc))
            finally:
                control_pid = shlex.quote(folder + "/control.pid")
                try:
                    remote.command(node, f'if test -f {control_pid}; then kill "$(cat {control_pid})" 2>/dev/null || true; fi',
                                   check=False)
                except Exception as exc:
                    manifest.setdefault("cleanup_errors", []).append(f"node {node_id}: {exc}")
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
    ap.add_argument("--only-backend", choices=("cas", "mu", "handoff", *EXCLUSIVE_BACKENDS))
    ap.add_argument("--max-trials", type=int)
    ap.add_argument("--keep-going", action="store_true",
                    help="Collect remaining trials if a trial fails")
    ap.add_argument("--locks", type=int, choices=range(1, MAX_BENCHMARK_LOCKS + 1),
                    metavar=f"1..{MAX_BENCHMARK_LOCKS}", help="Override number of locks")
    ap.add_argument("--critical-section-ops", type=int, choices=(0, 1),
                    help="0: immediate release; 1: one completed 8-byte data operation (default)")
    ap.add_argument("--handoff-read-percent", type=int, metavar="0..100",
                    help="percentage of fixed Handoff protected operations that are READs")
    ap.add_argument("--handoff-local-cohort-max", type=int, metavar="0..16",
                    help="operations per remote grant, including the representative (0 disables local queuing)")
    ap.add_argument("--warmup-seconds", type=int, help="Override suite warmup")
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
    for key in ("handoff_read_percent", "handoff_local_cohort_max"):
        if getattr(args, key) is not None:
            suite[key] = getattr(args, key)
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
    memory_mib = suite.get("server_memory_mib", 512)
    if type(memory_mib) is not int or memory_mib < 65:
        raise ValueError("server_memory_mib must be an integer >= 65")
    if not args.smoke:
        validate_fixed_handoff(topo, suite)
        validate_resource_modes(suite)
        # Validate the workload before any remote deployment.
        next(cases(suite), None)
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
    print(f"SETUP output={output_dir} deployment={remote_dir} controller={topo.controller_node_id}",
          flush=True)

    def setup(phase, node, action):
        location = "local" if node.id == topo.controller_node_id else node.ssh_host
        print(f"{phase} node={node.id} host={location} started", flush=True)
        result = action(node)
        print(f"{phase} node={node.id} host={location} done", flush=True)
        return result

    if not (args.skip_deploy and args.skip_build):
        script = BOOTSTRAP.read_text()
        compilers = remote.parallel(topo.nodes, lambda n: setup(
            "DEPENDENCIES", n, lambda node: bootstrap_node(remote, node, script, not args.skip_build)))
    if not args.skip_deploy:
        remote.parallel(topo.nodes, lambda n: setup(
            "DEPLOY", n, lambda node: remote.deploy(node, ROOT, remote_dir)))
    if not args.skip_build:
        remote.parallel(topo.nodes, lambda n: setup("BUILD", n, lambda node: remote.command(
            node, build_command(remote_dir, compilers[node.id]), timeout=900, operation="CMake build")))
    all_cases = [{}] if args.smoke else list(cases(suite))
    if args.only_backend and not args.smoke:
        all_cases = [c for c in all_cases if c["backend"] == args.only_backend]
    if args.max_trials:
        all_cases = all_cases[:args.max_trials]
    print(f"PLAN trials={len(all_cases)} warmup={suite['warmup_seconds']}s "
          f"measurement={suite['duration_seconds']}s repetitions={suite['repetitions']}",
          flush=True)
    valid = []
    failed = 0
    with (output_dir / "summary.csv").open("w", newline="") as output:
        fields = SUMMARY_FIELDS + (("resource_mode",) if "resource_modes" in suite and not args.smoke else ())
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        output.flush()
        for case in all_cases:
            print("RUN", json.dumps(case), flush=True)
            try:
                record = run_case(remote, topo, suite, case, remote_dir, output_dir, args.smoke)
                if not remote.dry_run and not record["valid"]:
                    raise RuntimeError(f"invalid run: {record['name']}")
            except Exception as exc:
                if not args.keep_going:
                    raise
                failed += 1
                print(f"TRIAL_FAILED {exc}", file=sys.stderr, flush=True)
                continue
            valid.append(record)
            if "summary" in record:
                summary = record["summary"]
                writer.writerow(dict(summary, resource_mode=case["resource_mode"]) if "resource_mode" in case else summary)
                output.flush()
                print("METRICS", format_summary(record["summary"]), flush=True)
                if errors := record.get("resource_errors"):
                    print("RESOURCE_ERRORS", json.dumps(errors), file=sys.stderr, flush=True)
                    failed += 1
                if "recovery" in record:
                    print("RECOVERY", json.dumps(record["recovery"]), flush=True)
                if "injection" in record:
                    print("INJECTION", json.dumps(record["injection"]), flush=True)
                for line in record.get("leader_profile", []):
                    print(line, flush=True)
                if args.show_clients:
                    for client in record["client_results"]:
                        print("  CLIENT", format_client(client), flush=True)
    print("SUMMARY_CSV", output_dir / "summary.csv")
    print("OUTPUT", output_dir)
    print("VALID_TRIALS", len(valid))
    if failed:
        print("FAILED_TRIALS", failed)
    return int(bool(failed))

if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print("ERROR", exc, file=sys.stderr)
        sys.exit(1)

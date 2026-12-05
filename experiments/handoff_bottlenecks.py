#!/usr/bin/env python3
"""Run Handoff ablations or compare optimized locks on CloudLab."""
from __future__ import annotations

import argparse
import datetime as dt
import itertools
import json
from pathlib import Path
import subprocess
import sys
import tarfile
import uuid

from cluster import Topology
from run import BOOTSTRAP, ROOT


def suites(repetitions: int):
    fixed = json.loads((ROOT / "experiments/suites/fixed-handoff-push.json").read_text())
    fixed.update(locks=1000, distributions=["uniform", "zipf_0.99"],
                 workers=[4], outstanding=[4, 16], prepared_window=64,
                 handoff_inflight_window=256, replication_batch=8,
                 critical_section_ops=0, duration_seconds=4, repetitions=repetitions)
    legacy = {key: value for key, value in fixed.items() if key != "fixed_handoff"}
    yield "report-legacy", dict(legacy, handoff_inflight_window=512, replication_batch=16)
    yield "matched-legacy", legacy
    for marker_batch in (1, 16):
        yield f"fixed-markers-{marker_batch}", dict(fixed, handoff_marker_batch=marker_batch)
    # Vary one replication setting at a time relative to fixed-markers-1.
    at_load = dict(fixed, outstanding=[16])
    yield "fixed-window-128", dict(at_load, handoff_inflight_window=128)
    yield "fixed-replication-batch-1", dict(at_load, replication_batch=1)

    for ops, marker_batch in itertools.product((0, 1), (1, 16)):
        yield f"hot-cs{ops}-markers-{marker_batch}", dict(
            fixed, locks=1, workers=[2], outstanding=[4], distributions=["uniform"],
            critical_section_ops=ops, handoff_marker_batch=marker_batch)
    for crash in (2, 5):
        yield f"zipf-history-{crash}s", dict(
            at_load, distributions=["zipf_0.99"], handoff_marker_batch=16,
            duration_seconds=6,
            fixed_handoff=dict(fixed["fixed_handoff"], leader_crash_ms=1000 * crash))



def peak_suites(repetitions: int):
    fixed = json.loads((ROOT / "experiments/suites/fixed-handoff-push.json").read_text())
    fixed.update(locks=1000, distributions=["uniform", "zipf_0.99"], workers=[4],
                 outstanding=[4, 16, 32], prepared_window=64,
                 critical_section_ops=0, duration_seconds=2, repetitions=repetitions,
                 replication_batch=16, leader_comm_batch=64)
    legacy = {key: value for key, value in fixed.items() if key != "fixed_handoff"}
    legacy.update(mu_inflight_window=512, handoff_inflight_window=512)
    for lanes in (1, 2, 4):
        common = dict(legacy, mu_lanes=lanes)
        yield f"mu-lanes-{lanes}", dict(common, backends=["mu"])
        yield f"handoff-push-lanes-{lanes}", common
        yield f"handoff-all-lanes-{lanes}", dict(common, handoff_peer_read=True, handoff_gc=True)

    # Check whether either optional legacy optimization works better alone.
    at_load = dict(legacy, mu_lanes=4, outstanding=[16])
    yield "handoff-read-lanes-4", dict(at_load, handoff_peer_read=True)
    yield "handoff-gc-lanes-4", dict(at_load, handoff_gc=True)

    fixed.update(handoff_inflight_window=256, handoff_marker_batch=16)
    for batch in (8, 16):
        yield f"fixed-publication-{batch}", dict(fixed, replication_batch=batch)
    yield "fixed-publication-16-crash", dict(
        fixed, outstanding=[16], duration_seconds=4,
        fixed_handoff=dict(fixed["fixed_handoff"], leader_crash_ms=2000))



def recovery_suites(repetitions: int, victim: int, client_count: int = 5):
    fixed = json.loads((ROOT / "experiments/suites/fixed-handoff-push.json").read_text())
    fixed.update(workers=[4], outstanding=[16], prepared_window=64,
                 handoff_inflight_window=256, handoff_marker_batch=16,
                 replication_batch=16, handoff_recovery_trace=True,
                 duration_seconds=5, repetitions=repetitions)
    workloads = {
        "uniform": dict(locks=1000, distributions=["uniform"], critical_section_ops=0),
        "zipf": dict(locks=1000, distributions=["zipf_0.99"], critical_section_ops=0),
        "hot-write": dict(locks=1, distributions=["uniform"], workers=[2],
                          outstanding=[4], critical_section_ops=1),
    }
    scenarios = {
        "none": {},
        "client": dict(client_crash_ms=2000, victim=victim),
        "follower": dict(follower_crash_ms=2000),
        "leader": dict(leader_crash_ms=2000),
        "client-then-leader": dict(client_crash_ms=1750, leader_crash_ms=2000, victim=victim),
        "leader-then-client": dict(leader_crash_ms=2000, client_crash_ms=2250, victim=victim),
        "overlap": dict(leader_crash_ms=2000, client_crash_ms=2020, victim=victim),
    }

    def setup(name, group, workload, scenario, *, lease=50, faults=None, **settings):
        injection = scenarios[scenario] if faults is None else faults
        timing = dict(fixed["fixed_handoff"], **injection, lease_us=lease * 1000)
        suite = {**fixed, **workloads[workload], **settings, "fixed_handoff": timing}
        suite["recovery_study"] = dict(group=group, workload=workload, scenario=scenario)
        return name, suite

    for workload, scenario in itertools.product(workloads, scenarios):
        yield setup(f"{workload}-{scenario}", "scenarios", workload, scenario)
    for scenario, lease in itertools.product(("client", "leader"), (10, 150)):
        yield setup(f"zipf-{scenario}-lease-{lease}ms", "lease", "zipf", scenario, lease=lease)
    for history_ms in (1500, 5000):
        yield setup(f"zipf-leader-history-{history_ms}ms", "history", "zipf", "leader",
                    faults=dict(leader_crash_ms=history_ms))
    for scenario in ("none", "leader"):
        for outstanding in (4, 32):
            total_outstanding = outstanding * fixed["workers"][0] * client_count
            yield setup(f"zipf-{scenario}-load-{total_outstanding}", "load", "zipf", scenario,
                        outstanding=[outstanding])
        yield setup(f"zipf-{scenario}-publication-8", "publication", "zipf", scenario,
                    replication_batch=8)


def resource_suites(repetitions: int, interval_ms: int, cpu: int | None, quick: bool):
    wanted = {"mu-lanes-1", "mu-lanes-4", "handoff-push-lanes-1", "handoff-all-lanes-1",
              "handoff-all-lanes-4", "fixed-publication-16"}
    for name, suite in peak_suites(repetitions):
        if name not in wanted or (quick and name != "fixed-publication-16"):
            continue
        settings = dict(duration_seconds=5, resource_modes=["off", "poll", "profile"],
                        resource_poll_ms=interval_ms, resource_cpu=cpu)
        if quick:
            settings.update(distributions=["uniform"], outstanding=[4, 32])
        yield name, dict(suite, **settings)


def fixed_lane_suites(repetitions: int, interval_ms: int, cpu: int | None):
    fixed = next(suite for name, suite in peak_suites(repetitions) if name == "fixed-publication-16")
    for lanes in (1, 2, 4):
        # Same client processes. Compare fixed cluster load and fixed offered load per lane.
        loads = sorted({16, 16 * lanes})
        yield f"fixed-lanes-{lanes}", dict(
            fixed, mu_lanes=lanes, outstanding=loads, duration_seconds=5, server_memory_mib=1024,
            latency_sample_capacity=12_000_000,
            resource_modes=["off", "poll", "profile"],
            resource_poll_ms=interval_ms, resource_cpu=cpu)


def lane_comparison_suites(repetitions: int, client_count: int, interval_ms: int, cpu: int | None):
    fixed = next(suite for name, suite in peak_suites(repetitions) if name == "fixed-publication-16")
    fixed = dict(fixed, outstanding=[load // (4 * client_count) for load in (80, 320, 640, 1280)],
                 duration_seconds=4, server_memory_mib=1024, latency_sample_capacity=12_000_000,
                 resource_modes=["off"])
    legacy = {key: value for key, value in fixed.items()
              if key not in ("fixed_handoff", "handoff_marker_batch")}
    leader_only = dict(fixed, fixed_handoff=dict(fixed["fixed_handoff"], release_markers="leader"))
    matched = (("legacy-push", legacy), ("fixed-all-markers", fixed), ("fixed-leader-markers", leader_only))
    for lanes in (2, 4):
        for name, suite in matched:
            yield f"{name}-{lanes}l", dict(suite, mu_lanes=lanes)

    yield "legacy-gc-4l", dict(legacy, mu_lanes=4, handoff_inflight_window=512, handoff_gc=True)
    yield "fixed-leader-markers-batch8-4l", dict(leader_only, mu_lanes=4, replication_batch=8)
    for name, suite in matched:
        yield f"{name}-4l-diagnostics", dict(
            suite, mu_lanes=4, distributions=["uniform"], outstanding=[640 // (4 * client_count)],
            repetitions=1, resource_modes=["poll", "profile"], resource_poll_ms=interval_ms, resource_cpu=cpu)


def retirement_quick_suites(repetitions: int, client_count: int):
    base = dict(lane_comparison_suites(repetitions, client_count, 1000, None))["fixed-leader-markers-4l"]
    for name, helper, acks in (("baseline", False, False), ("helper", True, False),
                               ("batched-acks", False, True), ("both", True, True)):
        fixed = dict(base["fixed_handoff"], retirement_helper=helper, batch_release_acks=acks)
        for workload, loads in (("uniform", (320, 640)), ("zipf_0.99", (80,))):
            yield f"{name}-{workload}", dict(
                base, fixed_handoff=fixed, distributions=[workload],
                outstanding=[load // (4 * client_count) for load in loads])


def exclusive_quick_suites(repetitions: int, client_count: int, memory_shards: int = 3,
                           local_cohort_max: int = 1):
    variants = dict(lane_comparison_suites(repetitions, client_count, 1000, None))
    handoff = variants["fixed-leader-markers-4l"]
    fixed = dict(handoff["fixed_handoff"], batch_release_acks=True, retirement_helper=False)
    handoff = dict(handoff, fixed_handoff=fixed)
    exclusive = {k: v for k, v in handoff.items() if k not in ("fixed_handoff", "handoff_marker_batch")}
    slots = 4 * client_count
    for workload, loads in (("uniform", (slots, 80, 320, 640)), ("zipf_0.99", (slots, 80))):
        workload_settings = dict(distributions=[workload], outstanding=[n // slots for n in loads])
        yield f"fixed-handoff-{workload}", dict(handoff, **workload_settings)
        for backend, label in (("declock", "declock-cql"), ("shiftlock", "shiftlock-rc-cas")):
            cohort = f"-local{local_cohort_max}" if local_cohort_max > 1 else ""
            yield f"{label}-{memory_shards}mn{cohort}-{workload}", dict(
                exclusive, **workload_settings, backends=[backend], mu_lanes=1,
                memory_shards=memory_shards, local_cohort_max=local_cohort_max)


def write_client_subset(path: Path, source: Path, count: int) -> None:
    topology = json.loads(source.read_text())
    topology["clients"] = topology["clients"][:count]
    active = set(topology["replicas"] + topology["clients"])
    topology["nodes"] = [node for node in topology["nodes"] if node["id"] in active]
    path.write_text(json.dumps(topology, indent=2) + "\n")


def run_one(argv: list[str], log: Path, runs: set[Path]) -> bool:
    with log.open("w", encoding="utf-8") as output, subprocess.Popen(
        argv, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, encoding="utf-8", errors="replace",
    ) as proc:
        for line in proc.stdout:
            print(line, end="", flush=True)
            output.write(line)
            if line.startswith("SETUP output="):
                raw, _, _ = line[len("SETUP output="):].partition(" deployment=")
                path = Path(raw.strip()).resolve()
                if path.parent == (ROOT / "results").resolve():
                    runs.add(path)
        return proc.wait() == 0


def setup_plotting() -> str:
    result = subprocess.run(["bash", str(BOOTSTRAP), "--plots", sys.executable], cwd=ROOT,
                            capture_output=True, text=True, timeout=900)
    if result.returncode:
        raise RuntimeError((result.stderr or result.stdout).strip() or "plot dependencies unavailable")
    python = next((line[7:] for line in result.stdout.splitlines() if line.startswith("PYTHON=")), "")
    if not Path(python).is_absolute():
        raise RuntimeError("plot dependency setup did not return a Python interpreter")
    return python


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topology", type=Path, default=ROOT / "experiments/topologies/apt8.json")
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--campaign",
                        choices=("bottlenecks", "peak", "recovery", "resources", "fixed-lanes", "lane-compare",
                                 "retirement-quick", "exclusive-quick"),
                        default="bottlenecks", help="Choose the experiment sweep")
    parser.add_argument("--recovery-scenario",
                        choices=("none", "client", "follower", "leader", "client-then-leader",
                                 "leader-then-client", "overlap"),
                        help="Run only this scenario in the recovery campaign")
    parser.add_argument("--recovery-lanes", type=int, choices=(1, 2, 4),
                        help="Replication lanes for the recovery campaign (default 1)")
    parser.add_argument("--recovery-release-markers", choices=("all", "leader"),
                        help="Release marker targets for the recovery campaign (default all)")
    parser.add_argument("--compare-clients", type=int, choices=(5, 10),
                        help="Use the first 5 or 10 clients from the topology for comparison campaigns")
    parser.add_argument("--exclusive-memory-shards", type=int, choices=(1, 2, 3),
                        help="Memory nodes for DecLock and ShiftLock in exclusive-quick (default 3)")
    parser.add_argument("--local-cohort-max", type=int,
                        help="Pairs per DecLock or ShiftLock remote acquisition in exclusive-quick (1..16, default 1)")
    parser.add_argument("--resource-quick", action="store_true",
                        help="Only fixed-deadline Handoff, uniform, at low and high load")
    parser.add_argument("--resource-poll-ms", type=int,
                        help="Per-node resource sampling period in ms (250..2000, default 1000)")
    parser.add_argument("--resource-cpu", type=int,
                        help="Pin the sampler to this CPU ID on each node")
    parser.add_argument("--ssh-user")
    parser.add_argument("--identity")
    parser.add_argument("--skip-setup", action="store_true",
                        help="Reuse binaries deployed from this exact commit")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("--repetitions must be at least one")
    if (args.recovery_scenario or args.recovery_lanes or args.recovery_release_markers) and args.campaign != "recovery":
        parser.error("recovery options require --campaign recovery")
    if args.exclusive_memory_shards and args.campaign != "exclusive-quick":
        parser.error("--exclusive-memory-shards requires --campaign exclusive-quick")
    if args.local_cohort_max is not None:
        if args.campaign != "exclusive-quick":
            parser.error("--local-cohort-max requires --campaign exclusive-quick")
        if not 1 <= args.local_cohort_max <= 16:
            parser.error("--local-cohort-max must be 1..16")
    comparison = args.campaign in ("lane-compare", "retirement-quick", "exclusive-quick")
    if args.compare_clients and not comparison:
        parser.error("--compare-clients requires a comparison campaign")
    resource_campaign = comparison or args.campaign in ("resources", "fixed-lanes")
    if args.resource_quick and args.campaign != "resources":
        parser.error("--resource-quick requires --campaign resources")
    if (not resource_campaign or args.campaign in ("retirement-quick", "exclusive-quick")) and (
            args.resource_poll_ms is not None or args.resource_cpu is not None):
        parser.error("polling options require --campaign resources, fixed-lanes, or lane-compare")
    topology_path = args.topology.resolve()
    command = [sys.executable, "-u", "experiments/run.py"]
    for option in ("ssh_user", "identity"):
        if value := getattr(args, option):
            command.extend(("--" + option.replace("_", "-"), value))
    if args.dry_run:
        command.append("--dry-run")
    if args.campaign == "recovery" or resource_campaign:
        topo = Topology.load(args.topology)
        if len(topo.replicas) != 3:
            parser.error(f"the {args.campaign} campaign requires three replicas")
        if resource_campaign:
            interval = 1000 if args.resource_poll_ms is None else args.resource_poll_ms
            if not 250 <= interval <= 2000 or (args.resource_cpu is not None and args.resource_cpu < 0):
                parser.error("resource interval must be 250..2000 ms and optional CPU ID must be nonnegative")
            if args.campaign == "fixed-lanes":
                selected = fixed_lane_suites(args.repetitions, interval, args.resource_cpu)
            elif comparison:
                compare_clients = args.compare_clients or (len(topo.clients) if args.campaign == "lane-compare" else 5)
                if compare_clients not in (5, 10) or compare_clients > len(topo.clients):
                    parser.error("comparison campaigns require 5 or 10 available clients")
                if topo.controller_node_id not in (*topo.replicas, *topo.clients[:compare_clients]):
                    parser.error("the selected topology must retain the controller")
                if args.campaign == "retirement-quick":
                    selected = retirement_quick_suites(args.repetitions, compare_clients)
                elif args.campaign == "exclusive-quick":
                    selected = exclusive_quick_suites(
                        args.repetitions, compare_clients, args.exclusive_memory_shards or 3,
                        args.local_cohort_max or 1)
                else:
                    selected = lane_comparison_suites(args.repetitions, compare_clients, interval, args.resource_cpu)
            else:
                selected = resource_suites(args.repetitions, interval, args.resource_cpu, args.resource_quick)
        else:
            if len(topo.clients) < 2 and args.recovery_scenario not in ("none", "follower", "leader"):
                parser.error("client-crash scenarios require at least two clients")
            lanes = args.recovery_lanes or 1
            settings = {"mu_lanes": lanes}
            if lanes > 1 and len(topo.clients) > 5:
                # Longer multi-lane trials need room for the larger published history.
                settings["server_memory_mib"] = 1024
            selected = (
                (name, dict(suite, **settings, fixed_handoff=dict(
                    suite["fixed_handoff"], release_markers=args.recovery_release_markers or "all")))
                for name, suite in recovery_suites(args.repetitions, topo.clients[-1], len(topo.clients))
                if not args.recovery_scenario or suite["recovery_study"]["scenario"] == args.recovery_scenario
            )
    else:
        selected = (peak_suites if args.campaign == "peak" else suites)(args.repetitions)

    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    output = ROOT / "results" / f"handoff-{args.campaign}-{stamp}-{uuid.uuid4().hex[:8]}"
    output.mkdir(parents=True)
    bundle = output.with_suffix(".tar.gz")
    runs = set()
    failed = []
    plot_python = None
    try:
        if comparison and compare_clients < len(topo.clients):
            topology_path = output / "topology.json"
            write_client_subset(topology_path, args.topology, compare_clients)
        command.extend(("--topology", str(topology_path)))
        if (args.campaign == "recovery" or resource_campaign) and not args.dry_run:
            try:
                print("DEPENDENCIES controller plots started", flush=True)
                plot_python = setup_plotting()
                print("DEPENDENCIES controller plots done", flush=True)
            except (OSError, RuntimeError, subprocess.TimeoutExpired) as error:
                failed.append("plot-dependencies")
                (output / "plot-error.txt").write_text(str(error) + "\n")
                print(f"SETUP_FAILED controller plot dependencies: {error}", file=sys.stderr, flush=True)
                return 1
        if not args.skip_setup and not run_one([*command, "--smoke"], output / "smoke.log", runs):
            failed.append("smoke")
            return 1
        for name, suite in selected:
            suite_file = output / f"{name}.json"
            suite_file.write_text(json.dumps(dict(suite, name=name), indent=2) + "\n")
            print(f"CAMPAIGN {name}", flush=True)
            argv = [*command, "--suite", str(suite_file), "--skip-deploy", "--skip-build", "--keep-going"]
            if not resource_campaign:
                argv.append("--profile-leader")
            if not run_one(argv, output / f"{name}.log", runs):
                failed.append(name)
    finally:
        if plot_python and runs:
            try:
                name = "plot_recovery.py" if args.campaign == "recovery" else "plot_resources.py"
                subprocess.run([plot_python, f"experiments/{name}", "--output", str(output / "plots"),
                                *map(str, sorted(runs))], cwd=ROOT, check=True)
            except subprocess.CalledProcessError as error:
                if resource_campaign and error.returncode == 2:
                    failed.append("resource-collection")
                else:
                    failed.append("plots")
                    (output / "plot-error.txt").write_text(str(error) + "\n")
                    print(f"PLOT_FAILED {error}", file=sys.stderr, flush=True)
            except Exception as error:
                failed.append("plots")
                (output / "plot-error.txt").write_text(str(error) + "\n")
                print(f"PLOT_FAILED {error}", file=sys.stderr, flush=True)
        (output / "campaign.json").write_text(
            json.dumps({"failed_suites": failed, "dry_run": args.dry_run}, indent=2) + "\n")
        with tarfile.open(bundle, "w:gz") as archive:
            archive.add(output, arcname="campaign")
            for run in sorted(runs):
                archive.add(run, arcname=f"runs/{run.name}")
        print(f"UPLOAD {bundle}", flush=True)
    return int(bool(failed))


if __name__ == "__main__":
    sys.exit(main())

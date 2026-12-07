"""Run synthetic or Twitter-profile indexed KV trials from an SSH workstation."""
import argparse
import csv
import hashlib
import json
import re
import shlex
import subprocess
import sys
from collections import Counter
from dataclasses import replace
from pathlib import Path
from tempfile import mkdtemp

import run
from cluster import Remote, Topology
from kv_histogram import histogram, percentile

LOCKS = ("cas", "mu", "handoff", "declock")
WINDOWS = (40, 80, 160, 320, 640, 960, 1280)
TWITTER_LOADS = [(1, n) for n in (1, 2, 4, 6, 8, 10, 12, 14, 16)] + [(n, 16) for n in range(2, 9)]

def configurations(args):
    twitter = args.workload == "twitter"
    if twitter:
        sizes = [(2, 16, 2)] if args.smoke else [(h, w, 2) for h, w in TWITTER_LOADS]
        distributions = list(run.TWITTER_PROFILES)
    else:
        sizes = ([(5, 4, 8)] if args.smoke else
                 [(h, 4, window // (4*h)) for h in (5, 10) for window in WINDOWS])
        distributions = args.distributions or ["uniform", "zipf_0.99"]
    for hosts, workers, outstanding in sizes:
        for distribution in distributions:
            for backend in LOCKS:
                if twitter:
                    pct, key, value = run.TWITTER_PROFILES[distribution]
                    mixes = [pct]
                else:
                    mixes = args.get_percent or [50]
                    key = args.key_bytes if args.key_bytes is not None else 16
                    value = args.value_bytes if args.value_bytes is not None else 100
                depth = args.depth or (1 if twitter and backend != "declock" else 4)
                suite = dict(locks=100_000 if twitter else args.locks, replicas=3, kv=True,
                             kv_get_percentages=mixes, key_bytes=key, value_bytes=value,
                             critical_section_ops=1, backends=[backend], distributions=[distribution],
                             workers=[workers], outstanding=[outstanding], repetitions=1,
                             seed=2026, warmup_seconds=0 if twitter else 1,
                             duration_seconds=2 if twitter or args.smoke else 6, watchdog_seconds=30,
                             latency_sample_capacity=7_000_000 if twitter else 15_000_000,
                             read_atomic_depth=depth, replication_batch=16,
                             server_memory_mib=2048 if twitter else 1024)
                cap = 4 if distribution == "uniform" else 16
                if backend == "mu":
                    suite.update(mu_lanes=2, mu_inflight_window=512)
                elif backend == "handoff":
                    suite.update(mu_lanes=4 if hosts == 5 and distribution == "uniform" else 2,
                                 handoff_inflight_window=256, prepared_window=64, handoff_marker_batch=16,
                                 handoff_local_cohort_max=cap,
                                 fixed_handoff=dict(lease_us=50_000, clock_error_us=1000,
                                                    work_bound_us=5000, release_markers="leader",
                                                    batch_release_acks=True))
                elif backend == "declock":
                    suite.update(memory_shards=1 if twitter else 3, cql_prefetch="successor",
                                 local_cohort_max=cap)
                for case in run.cases(suite):
                    yield hosts, suite, case

def subset(topology, hosts):
    clients = topology.clients[:hosts]
    if len(clients) != hosts:
        raise ValueError(f"topology has fewer than {hosts} clients")
    nodes = tuple(n for n in topology.nodes if n.id in topology.replicas + clients)
    return replace(topology, clients=clients, nodes=nodes)

def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")

def deploy(remote, topo, out, path, revision, twitter):
    """Build one committed tree and distribute the same binaries to all participants."""
    source = out / "source.tar.gz"
    subprocess.run(["git", "-c", "core.autocrlf=false", "archive", "--format=tar.gz", "-o", str(source), revision], cwd=run.ROOT, check=True)
    builder = topo.by_id(topo.replicas[0])
    remote.parallel(topo.nodes, lambda n: remote.command(n, f"mkdir -m 700 {path}"))
    def upload(node, local, filename):
        subprocess.run(["scp", "-q", *remote._ssh_options(), str(local), f"{remote._target(node)}:{path}/{filename}"],
                       check=True, timeout=180)
    upload(builder, source, "source.tgz")
    cmake = ["cmake", "-S", ".", "-B", "build", "-DCMAKE_BUILD_TYPE=Release",
             "-DCMAKE_CXX_COMPILER=g++-10", "-DLOCK_BUILD_TESTS=OFF",
             "-DLOCK_TWITTER_KV=" + ("ON" if twitter else "OFF")]
    bins = "build/lock_client build/lock_server build/lock_exclusive_bench"
    cmd = (f"cd {path} && tar xzf source.tgz && {shlex.join(cmake)} && "
           f"cmake --build build -j 6 --target lock_client lock_server lock_exclusive_bench && "
           f"tar czf binaries.tgz {bins} experiments/rdma_memlock.sh")
    (out/"build.log").write_text(remote.command(builder, cmd, timeout=900), encoding="utf-8")
    remote.collect(builder, path+"/binaries.tgz", out/"binaries.tgz")
    def distribute(node):
        if node.id != builder.id:
            upload(node, out/"binaries.tgz", "binaries.tgz")
        return remote.command(node, f"cd {path} && tar xzf binaries.tgz && sha256sum {bins}").strip()
    hashes = remote.parallel(topo.nodes, distribute)
    if len(set(hashes.values())) != 1:
        raise ValueError("binary hashes differ across hosts")
    save(out/"builds.json", dict(revision=revision, twitter_layout=twitter, node_hashes=hashes,
                                source_sha256=hashlib.sha256(source.read_bytes()).hexdigest()))

def checked_depth(logs, clients, servers, depth):
    seen = set()
    endpoints = 0
    pattern = r"^KV_QP_DEPTH local=(\d+) peer=(\d+) qp=\d+ initiator=(\d+) responder=(\d+)$"
    for node in (*clients, *servers):
        text = (logs/f"node-{node}.log").read_text()
        for local, peer, initiator, responder in re.findall(pattern, text, re.MULTILINE):
            local, peer = int(local), int(peer)
            if (local in servers) == (peer in servers):
                continue
            if node != local or int(initiator) != depth or int(responder) != depth:
                raise ValueError(f"unexpected lock QP depth on {local} to {peer}")
            seen.add((local, peer))
            endpoints += 1
    links = {(c, s) for c in clients for s in servers}
    if seen != links | {(s, c) for c, s in links}:
        raise ValueError("missing client/server depth readbacks")
    return endpoints

def measure(remote, topo, suite, case, path, folder):
    folder.mkdir()
    save(folder/"settings.json", dict(hosts=len(topo.clients), suite=suite, case=case))
    run.validate_fixed_handoff(topo, suite)
    m = run.run_case(remote, topo, suite, case, path, folder)
    if not m["valid"]:
        raise RuntimeError(f"{folder}: {m.get('error') or m.get('cleanup_errors') or m.get('collection_errors')}")
    logs = folder/m["name"]
    clients = m["client_results"]
    endpoints = checked_depth(logs, topo.clients, m.get("memory_nodes", topo.replicas), suite["read_atomic_depth"])
    count = sum(r["completed"] for r in clients)
    rate = count/suite["duration_seconds"]
    pooled = ""
    if case["distribution"] in run.TWITTER_PROFILES:
        bins = Counter()
        for c in clients:
            local = histogram(logs/f"node-{c['node']}.log")
            if sum(local.values()) != c["completed"]:
                raise ValueError("histogram count differs from client completions")
            bins.update(local)
        pooled = percentile(bins, (99*(count-1)+99)//100)/1000
    return dict(backend=case["backend"], distribution=case["distribution"], hosts=len(clients),
                verified_qp_endpoints=endpoints,
                workers=case["workers"], outstanding_per_worker=case["outstanding"],
                cluster_outstanding=len(clients)*case["workers"]*case["outstanding"],
                key_bytes=case["key_bytes"], value_bytes=case["value_bytes"], get_percent=case["kv_get_percent"],
                depth=suite["read_atomic_depth"], cohort_cap=suite.get("local_cohort_max", suite.get("handoff_local_cohort_max", 0)),
                gets=sum(c["gets"] for c in clients), sets=sum(c["sets"] for c in clients),
                local_grant_completions=sum(c.get("local_pairs", c.get("borrowed_pairs", 0)) for c in clients),
                ops_s=rate, worst_client_p99_us=m["summary"]["total_p99_worst_us"], pooled_p99_us=pooled,
                manifest=(logs/"manifest.json").relative_to(folder.parent).as_posix())

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("workload", choices=("flat", "twitter"))
    p.add_argument("--topology", type=Path, default=run.ROOT/"experiments/topologies/apt13.json")
    p.add_argument("--ssh-user")
    p.add_argument("--identity")
    p.add_argument("--depth", type=int, choices=range(1, 17))
    p.add_argument("--distributions", nargs="+", choices=("uniform", "zipf_0.5", "zipf_0.99"))
    p.add_argument("--locks", type=int, help="number of flat KV records (default 10,000)")
    p.add_argument("--key-bytes", type=int)
    p.add_argument("--value-bytes", type=int)
    p.add_argument("--get-percent", type=int, nargs="+")
    p.add_argument("--plan", action="store_true", help="print the job matrix without accessing any machines")
    p.add_argument("--smoke", action="store_true", help="exercise all four locks at one load per distribution")
    args = p.parse_args()
    if args.workload == "twitter" and any(x is not None for x in
            (args.locks, args.key_bytes, args.value_bytes, args.get_percent, args.distributions)):
        p.error("Twitter profiles specify their own key size, value size, GET fraction and distribution")
    if args.locks is None:
        args.locks = 10_000
    jobs = list(configurations(args))
    topology = Topology.load(args.topology)
    for hosts, suite, case in jobs:
        run.validate_fixed_handoff(subset(topology, hosts), suite)
    if args.plan:
        for hosts, suite, case in jobs:
            print(hosts, case["distribution"], case["backend"], hosts*case["workers"]*case["outstanding"],
                  case["kv_get_percent"], case["key_bytes"], case["value_bytes"], suite["read_atomic_depth"])
        print(f"{len(jobs)} trials", file=sys.stderr)
        return
    parent = run.ROOT/"results"
    parent.mkdir(exist_ok=True)
    out = Path(mkdtemp(prefix=f"kv-{args.workload}-", dir=parent))
    print(f"Results: {out}", flush=True)
    revision = run.sha()
    path = f"/tmp/lock-{out.name}-{revision[:12]}"
    remote = Remote(args.ssh_user or topology.ssh_user, args.identity)
    save(out/"topology.json", json.loads(args.topology.read_text()))
    deploy(remote, subset(topology, max(h for h,_,_ in jobs)), out, path, revision, args.workload == "twitter")
    with (out/"measurements.csv").open("w", newline="", encoding="utf-8") as f:
        for i,(hosts,suite,case) in enumerate(jobs, 1):
            row = measure(remote, subset(topology, hosts), suite, case, path, out/f"trial-{i:03}")
            if i == 1:
                writer = csv.DictWriter(f, fieldnames=list(row))
                writer.writeheader()
            writer.writerow(row)
            f.flush()
            print(f"{i}/{len(jobs)} {row['backend']} {row['distribution']} {row['ops_s']:,.0f} ops/s", flush=True)

if __name__ == "__main__":
    main()

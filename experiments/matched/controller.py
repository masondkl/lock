"""Use the existing runner with one OpenSSH connection per experiment host."""
import atexit
import json
import shlex
import subprocess
import sys
import threading
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(sys.argv.pop(1)).resolve() / "experiments"))
import run
run.ROOT = Path(__file__).resolve().parent

class WorkstationRemote(run.Remote):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.sessions = {}
        self.guard = threading.Lock()
        atexit.register(self.close)

    def session(self, node):
        with self.guard:
            if node.id not in self.sessions:
                process = subprocess.Popen(
                    ["ssh", "-T", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
                     "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3",
                     self._target(node), "bash", "--noprofile", "--norc"],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE)
                self.sessions[node.id] = (process, threading.Lock())
            return self.sessions[node.id]

    def command(self, node, script, check=True):
        process, guard = self.session(node)
        marker = "LOCK_STATUS_" + uuid.uuid4().hex
        command = "bash -lc " + shlex.quote(script) + " </dev/null 2>&1; printf '\\n" + marker + " %s\\n' \"$?\"\n"
        with guard:
            process.stdin.write(command.encode())
            process.stdin.flush()
            output = []
            while line := process.stdout.readline():
                decoded = line.decode("utf-8", "replace")
                if decoded.startswith(marker + " "):
                    status = int(decoded.split()[-1])
                    result = "".join(output).removesuffix("\n")
                    if check and status:
                        raise RuntimeError(f"node {node.id} exit {status}: {result}")
                    return result
                output.append(decoded)
            raise RuntimeError(f"lost SSH session to {node.ssh_host}")

    def collect(self, node, remote_file, destination):
        data = self.command(node, "cat " + shlex.quote(remote_file))
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(data.encode())

    def close(self):
        for process, _ in self.sessions.values():
            if process.poll() is None:
                process.stdin.close()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.terminate()

run.Remote = WorkstationRemote
original_command = run.process_command
def with_memlock(*args, **kwargs):
    argv = original_command(*args, **kwargs)
    return ["bash", "-c", 'sudo -n prlimit --pid "$$" --memlock=1073741824:1073741824 && exec "$@"', "lock-launch", *argv]
run.process_command = with_memlock


import random
from concurrent.futures import ThreadPoolExecutor

stock_cases = run.cases
def ordered_cases(suite):
    rng = random.Random(7781)
    for rep in range(suite['repetitions']):
        singles = [c for c in stock_cases(suite) if c['repeat'] == rep]
        rng.shuffle(singles)
        for base in singles:
            modes = list(suite['cohort_limits'])
            rng.shuffle(modes)
            for cap in modes:
                yield dict(base, local_cohort_max=cap)
def new_cases(suite):
    # On a resumed suite, reuse complete measurements from this experiment.
    # A trial only qualifies after the wrapper has collected its final NIC counters.
    done = set()
    fields = ('backend','distribution','repeat','locks','local_cohort_max','kv_shards','local_lock','ordering_shards','workers','outstanding','kv_get_percent','key_bytes','value_bytes')
    def key(c):
        return tuple(c.get(f,1 if f == 'ordering_shards' else None) for f in fields)
    for path in run.ROOT.glob('results/*/*/manifest.json'):
        if (path.parent/'server-port-bytes.json').is_file():
            m = json.loads(path.read_text())
            if m.get('valid'): done.add(key(m['case']))
    yield from (c for c in ordered_cases(suite) if key(c) not in done)
run.cases = new_cases

stock_parse = run.parse_client_results
def checked_results(clients, logs, suite, case):
    rows = stock_parse(clients, logs, suite, case)
    for row in rows:
        for field in ('kv_shards', 'local_lock'):
            if row.get(field) != case[field]:
                raise ValueError(f"client mode mismatch for {field}")
    return rows
run.parse_client_results = checked_results

stock_summary = run.summarize
run.SUMMARY_FIELDS += ('kv_shards','local_lock')
def summarize(case, records):
    return dict(stock_summary(case, records), kv_shards=case['kv_shards'], local_lock=case['local_lock'])
run.summarize = summarize

stock_run = run.run_case
def trial(remote, topo, suite, case, remote_dir, output_dir, smoke=False):
    counters = f"/sys/class/infiniband/{topo.device}/ports/{topo.ib_port}/counters"
    def snapshot():
        def read(node):
            cmd = f"cat {counters}/port_rcv_data {counters}/port_xmit_data"
            return [int(x)*4 for x in remote.command(node,cmd).split()]
        with ThreadPoolExecutor(max_workers=len(topo.replicas)) as pool:
            return list(pool.map(read,[topo.by_id(i) for i in topo.replicas]))
    before = snapshot()
    record = stock_run(remote, topo, suite, case, remote_dir, output_dir, smoke)
    after = snapshot()
    data = {str(n):dict(rx=b[0]-a[0], tx=b[1]-a[1]) for n,a,b in zip(topo.replicas,before,after)}
    (output_dir/record['name']/'server-port-bytes.json').write_text(json.dumps(data,indent=2))
    return record
run.run_case = trial

raise SystemExit(run.main())

"""SSH/rsync helpers. Execute the controller node locally; SSH to other nodes."""
from __future__ import annotations

import dataclasses
import ipaddress
import json
import os
import pathlib
import shlex
import shutil
import subprocess
from concurrent.futures import ThreadPoolExecutor

@dataclasses.dataclass(frozen=True)
class Node:
    id: int
    ssh_host: str
    rdma_ip: str
    role: str

@dataclasses.dataclass(frozen=True)
class Topology:
    nodes: tuple[Node, ...]
    replicas: tuple[int, ...]
    clients: tuple[int, ...]
    tcp_port: int
    ib_port: int
    device: str
    controller_node_id: int
    ssh_user: str

    @classmethod
    def load(cls, path: pathlib.Path) -> "Topology":
        doc = json.loads(path.read_text())
        nodes = tuple(Node(**entry) for entry in doc["nodes"])
        ids = [node.id for node in nodes]
        if not nodes or len(ids) != len(set(ids)) or min(ids) < 1 or max(ids) > 255:
            raise ValueError("node IDs must be distinct and in 1..255")
        if len({n.ssh_host for n in nodes}) != len(nodes):
            raise ValueError("SSH hosts must be distinct")
        if len({n.rdma_ip for n in nodes}) != len(nodes):
            raise ValueError("RDMA IPs must be distinct")
        for n in nodes:
            ipaddress.ip_address(n.rdma_ip)
            if n.role not in ("replica", "client"):
                raise ValueError(f"bad role: {n.role}")
        replicas = tuple(doc["replicas"])
        clients = tuple(doc["clients"])
        if len(replicas) not in (3, 5) or len(replicas) % 2 == 0:
            raise ValueError("exactly 3 or 5 replicas required")
        if set(replicas).intersection(clients) or set(replicas + clients) != set(ids):
            raise ValueError("replicas/clients must partition the nodes")
        by_id = {n.id: n for n in nodes}
        for x in replicas:
            if by_id[x].role != "replica":
                raise ValueError("replica role mismatch")
        for x in clients:
            if by_id[x].role != "client":
                raise ValueError("client role mismatch")
        if len(clients) == 0:
            raise ValueError("at least one client required")
        controller_node_id = int(doc["controller_node_id"])
        if controller_node_id not in by_id:
            raise ValueError("controller_node_id must identify a configured node")
        ssh_user = str(doc.get("ssh_user", "tsengle")).strip()
        if not ssh_user:
            raise ValueError("ssh_user cannot be empty")
        tcp_port = int(doc.get("tcp_port", 18515))
        if not 1 <= tcp_port <= 65535:
            raise ValueError("TCP port out of range")
        return cls(nodes, replicas, clients, tcp_port,
                   int(doc.get("ib_port", 1)), str(doc.get("device", "")),
                   controller_node_id, ssh_user)

    def peers_arg(self) -> str:
        return ",".join(f"{n.id}@{n.rdma_ip}" for n in sorted(self.nodes, key=lambda n: n.id))

    def server_ids(self) -> str:
        return ",".join(map(str, self.replicas))

    def client_ids(self) -> str:
        return ",".join(map(str, self.clients))

    def by_id(self, node_id: int) -> Node:
        return next(node for node in self.nodes if node.id == node_id)

class Remote:
    def __init__(self, ssh_user: str, identity: str | None = None,
                 dry_run: bool = False, local_node_id: int | None = None):
        self.user = ssh_user
        self.identity = os.path.expanduser(identity) if identity else None
        self.dry_run = dry_run
        self.local_node_id = local_node_id

    def _is_local(self, node: Node) -> bool:
        return node.id == self.local_node_id

    def _ssh_options(self) -> list[str]:
        result = ["-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=accept-new",
                  "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=10",
                  "-o", "ServerAliveCountMax=3"]
        if self.identity:
            result += ["-i", self.identity]
        return result

    def _target(self, node: Node) -> str:
        return f"{self.user}@{node.ssh_host}"

    def command(self, node: Node, script: str, check: bool = True, *,
                timeout: int = 30, operation: str = "command") -> str:
        if self._is_local(node):
            cmd = ["bash", "-lc", script]
            location = f"local node {node.id}"
        else:
            cmd = ["ssh", *self._ssh_options(), self._target(node),
                   "bash", "-lc", shlex.quote(script)]
            location = f"ssh node {node.id}"
        if self.dry_run:
            print("DRY RUN:", shlex.join(cmd))
            return ""
        return self._run(cmd, f"{location} {operation}", timeout, check)

    @staticmethod
    def _run(cmd: list[str], operation: str, timeout: int, check: bool = True) -> str:
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        except subprocess.TimeoutExpired as exc:
            # TimeoutExpired carries bytes even when subprocess.run uses text mode.
            output = b"\n".join(part for part in (exc.stdout, exc.stderr) if part)
            detail = output[-4096:].decode(errors="replace").strip()
            raise TimeoutError(f"{operation} timed out after {timeout}s"
                               + (f"\n{detail}" if detail else "")) from exc
        if check and proc.returncode:
            detail = "\n".join(part.strip() for part in (proc.stdout, proc.stderr) if part.strip())
            raise RuntimeError(f"{operation} exited with status {proc.returncode}"
                               + (f"\n{detail[-4096:]}" if detail else ""))
        return proc.stdout

    def deploy(self, node: Node, source: pathlib.Path, remote_dir: str) -> None:
        self.command(node, f"mkdir -p {shlex.quote(remote_dir)}", operation="create deployment directory")
        cmd = ["rsync", "-az", "--timeout=60", "--delete", "--exclude=.git", "--exclude=build",
               "--exclude=results", "--exclude=__pycache__"]
        if self._is_local(node):
            cmd += [f"{source}/", f"{remote_dir}/"]
        else:
            cmd += ["-e", shlex.join(["ssh", *self._ssh_options()]),
                    f"{source}/", f"{self._target(node)}:{remote_dir}/"]
        if self.dry_run:
            print("DRY RUN:", shlex.join(cmd))
            return
        self._run(cmd, "rsync deployment", timeout=600)

    def collect(self, node: Node, remote_file: str, destination: pathlib.Path) -> None:
        destination.parent.mkdir(parents=True, exist_ok=True)
        if self._is_local(node):
            if self.dry_run:
                print("DRY RUN:", shlex.join(["cp", remote_file, str(destination)]))
                return
            shutil.copy2(remote_file, destination)
            return
        cmd = ["scp", "-q", *self._ssh_options(), f"{self._target(node)}:{remote_file}",
               str(destination)]
        if self.dry_run:
            print("DRY RUN:", shlex.join(cmd))
            return
        self._run(cmd, "collect log with scp", timeout=60)

    def parallel(self, nodes: tuple[Node, ...], fn) -> dict:
        results = {}
        with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
            futures = {pool.submit(fn, n): n for n in nodes}
            for future, node in futures.items():
                try:
                    results[node.id] = future.result()
                except Exception as exc:
                    raise RuntimeError(f"node {node.id} ({node.ssh_host}): {exc}") from exc
        return results

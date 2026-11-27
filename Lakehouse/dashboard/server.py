#!/usr/bin/env python3
"""
BOC Data Lakehouse — Real-time Architecture & Health Monitoring Server
Standard library only (no pip dependencies required).
Runs on port 8095.
"""
import os
import sys
import json
import time
import subprocess
import threading
import urllib.request
import urllib.error
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, unquote

PORT = int(os.environ.get("DASHBOARD_PORT", "8095"))
HOST = os.environ.get("DASHBOARD_HOST", "0.0.0.0")
DOCKER_RAM_LIMIT_GB = 7.27
DOCKER_RAM_LIMIT_BYTES = DOCKER_RAM_LIMIT_GB * 1024 * 1024 * 1024

DASHBOARD_DIR = os.path.dirname(os.path.abspath(__file__))
LAKEHOUSE_DIR = os.path.dirname(DASHBOARD_DIR)

SERVICE_METADATA = {
    "lakehouse-boc-simulator-1": {
        "tier": "ingestion",
        "title": "BOC Data Simulator",
        "port": 8090,
        "url": "http://localhost:8090",
        "description": "Synthetic multi-source banking stream & batch generator (17 subsystems)"
    },
    "lakehouse-spark-master-1": {
        "tier": "processing",
        "title": "Apache Spark Master",
        "port": 8080,
        "url": "http://localhost:8080",
        "description": "Cluster manager & job scheduler for distributed Delta lake processing"
    },
    "lakehouse-spark-worker-1": {
        "tier": "processing",
        "title": "Apache Spark Worker",
        "port": 8081,
        "url": "http://localhost:8081",
        "description": "Executes Bronze ingestion, Silver cleaning, and Gold analytical marts"
    },
    "lakehouse-spark-jobs-1": {
        "tier": "processing",
        "title": "Spark Pipeline Scheduler",
        "port": None,
        "url": None,
        "description": "APScheduler pipeline daemon: Bronze (90s), Silver (10m), Gold (20m), Retention (daily)"
    },
    "lakehouse-minio-1": {
        "tier": "storage",
        "title": "MinIO S3 Object Store",
        "port": 9001,
        "url": "http://localhost:9001",
        "description": "S3-compatible object storage storing Bronze, Silver, and Gold Delta tables"
    },
    "lakehouse-minio-init-1": {
        "tier": "storage",
        "title": "MinIO Provisioner",
        "port": None,
        "url": None,
        "description": "One-shot provisioner that initializes buckets and bucket versioning"
    },
    "lakehouse-hive-metastore-1": {
        "tier": "storage",
        "title": "Apache Hive Metastore",
        "port": 9083,
        "url": None,
        "description": "Delta table schema registry and metadata catalog over PostgreSQL"
    },
    "lakehouse-trino-1": {
        "tier": "query",
        "title": "Trino Distributed SQL",
        "port": 8085,
        "url": "https://localhost:8085",
        "description": "High-concurrency SQL query engine over Delta Lake & PostgreSQL marts"
    },
    "lakehouse-postgres-1": {
        "tier": "query",
        "title": "PostgreSQL 15 RDBMS",
        "port": 5432,
        "url": None,
        "description": "Analytical Gold data marts, audit telemetry, Keycloak, Ranger & Atlas schemas"
    },
    "lakehouse-superset-1": {
        "tier": "analytics",
        "title": "Apache Superset BI",
        "port": 8088,
        "url": "http://localhost:8088",
        "description": "Interactive executive dashboards, slice visualizations, and KPI telemetry"
    },
    "boc-keycloak": {
        "tier": "governance",
        "title": "Keycloak IAM & SSO",
        "port": 8182,
        "url": "http://localhost:8182",
        "description": "Centralized identity provider and OIDC Single Sign-On for Trino, Superset, Ranger"
    },
    "boc-solr": {
        "tier": "governance",
        "title": "Apache Solr Search",
        "port": 8983,
        "url": "http://localhost:8983",
        "description": "Full-text audit event indexing and metadata search for Apache Ranger and Atlas"
    },
    "boc-zookeeper": {
        "tier": "governance",
        "title": "Apache ZooKeeper",
        "port": 2181,
        "url": None,
        "description": "Distributed coordination for Apache Kafka event cluster"
    },
    "boc-kafka": {
        "tier": "governance",
        "title": "Apache Kafka Event Bus",
        "port": 9092,
        "url": None,
        "description": "Audit and lineage message bus for Atlas metadata and Ranger events"
    },
    "boc-kafka-ui": {
        "tier": "governance",
        "title": "Kafka Management UI",
        "port": 8089,
        "url": "http://localhost:8089",
        "description": "Web console for inspecting topics, consumers, and governance message flows"
    },
    "lakehouse-kafka-init-1": {
        "tier": "governance",
        "title": "Kafka Topic Init",
        "port": None,
        "url": None,
        "description": "Creates ATLAS_NOTIFICATIONS, ranger_audits, and lineage topics"
    },
    "boc-ranger-admin": {
        "tier": "governance",
        "title": "Apache Ranger Admin",
        "port": 6080,
        "url": "http://localhost:6080",
        "description": "Fine-grained security authorization, column-level masking, and RBAC policies"
    },
    "boc-ranger-usersync": {
        "tier": "governance",
        "title": "Ranger User Sync",
        "port": None,
        "url": None,
        "description": "Synchronizes users and groups from Keycloak into Apache Ranger"
    },
    "boc-atlas": {
        "tier": "governance",
        "title": "Apache Atlas Lineage",
        "port": 21000,
        "url": "http://localhost:21000",
        "description": "Data governance, end-to-end data lineage mapping, and metadata catalog"
    },
    "boc-atlas-trino-hook": {
        "tier": "governance",
        "title": "Atlas Trino Hook",
        "port": None,
        "url": None,
        "description": "Extracts SQL query execution plans from Trino and updates Atlas lineage"
    },
    "boc-atlas-spark-hook": {
        "tier": "governance",
        "title": "Atlas Spark Hook",
        "port": None,
        "url": None,
        "description": "Captures Spark application input/output datasets and records lineage to Atlas"
    }
}


def parse_bytes(s: str) -> float:
    """Parse memory strings like '128.5MiB', '1.2GiB', '500kB' to bytes."""
    if not s or s == "0B" or s == "0":
        return 0.0
    units = {
        "b": 1,
        "k": 1000, "kb": 1000, "kib": 1024,
        "m": 1000**2, "mb": 1000**2, "mib": 1024**2,
        "g": 1000**3, "gb": 1000**3, "gib": 1024**3
    }
    s = s.strip().lower()
    for u, factor in sorted(units.items(), key=lambda x: -len(x[0])):
        if s.endswith(u):
            val_str = s[:-len(u)].strip()
            try:
                return float(val_str) * factor
            except ValueError:
                return 0.0
    try:
        return float(s)
    except ValueError:
        return 0.0


def run_cmd(args, timeout=8):
    try:
        res = subprocess.run(
            args,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
        return (res.stdout or "").strip(), (res.stderr or "").strip(), res.returncode
    except Exception as e:
        return "", str(e), -1


_STATUS_CACHE = {"ts": 0.0, "payload": None}
_STATUS_LOCK = threading.Lock()


def get_docker_containers():
    """Retrieve all containers, their state, health status, and exit codes."""
    ps_out, _, ps_code = run_cmd(["docker", "ps", "-a", "--format", "{{.ID}}\t{{.Names}}\t{{.Image}}\t{{.Status}}\t{{.State}}"])
    containers = {}
    if ps_code != 0 or not ps_out:
        return containers

    ids = []
    for line in ps_out.splitlines():
        parts = line.split("\t")
        if len(parts) >= 5:
            cid, name, img, status_str, state = parts[:5]
            ids.append(cid)
            containers[name] = {
                "id": cid,
                "name": name,
                "image": img,
                "status_str": status_str,
                "state": state.lower(),
                "health": "none",
                "exit_code": 0,
            }

    if ids:
        insp_fmt = '{{.Name}}\t{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}\t{{.State.ExitCode}}'
        insp_out, _, insp_code = run_cmd(["docker", "inspect", "--format", insp_fmt, *ids])
        if insp_code == 0 and insp_out:
            for line in insp_out.splitlines():
                parts = line.split("\t")
                if len(parts) >= 3:
                    cname = parts[0].lstrip("/")
                    if cname in containers:
                        containers[cname]["health"] = parts[1].lower()
                        containers[cname]["exit_code"] = int(parts[2]) if parts[2].lstrip("-").isdigit() else 0
    return containers


def get_docker_stats():
    """Get live stats (CPU%, MemUsage, MemLimit, NetIO) for all running containers."""
    fmt = '{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}\t{{.NetIO}}'
    stdout, _, code = run_cmd(["docker", "stats", "--no-stream", "--format", fmt], timeout=10)
    stats = {}
    if code != 0 or not stdout:
        return stats

    for line in stdout.splitlines():
        parts = line.split("\t")
        if len(parts) >= 4:
            name, cpu_str, mem_str, mem_perc = parts[:4]
            net_io = parts[4] if len(parts) > 4 else "0B / 0B"

            # mem_str looks like: "128.5MiB / 768MiB"
            used_b = 0.0
            limit_b = 0.0
            if " / " in mem_str:
                u, l = mem_str.split(" / ", 1)
                used_b = parse_bytes(u)
                limit_b = parse_bytes(l)

            stats[name] = {
                "cpu_perc": cpu_str.replace("%", "").strip(),
                "mem_used_bytes": used_b,
                "mem_limit_bytes": limit_b,
                "mem_perc": mem_perc.replace("%", "").strip(),
                "net_io": net_io
            }
    return stats


def get_container_logs(name, tail=50):
    """Retrieve last N lines of logs from container."""
    stdout, stderr, code = run_cmd(["docker", "logs", "--tail", str(tail), name], timeout=5)
    combined = stdout
    if stderr:
        combined = combined + "\n" + stderr if combined else stderr
    return combined.strip()


def get_simulator_stats():
    """Fetch live stats from BOC simulator endpoint if available."""
    try:
        req = urllib.request.Request("http://127.0.0.1:8090/api/stats", headers={"User-Agent": "BOC-Dashboard"})
        with urllib.request.urlopen(req, timeout=2) as resp:
            if resp.status == 200:
                return json.loads(resp.read().decode("utf-8"))
    except Exception:
        pass
    return None


class DashboardHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass  # Suppress console logging for fast UI polling

    def _send_json(self, data, status=200):
        body = json.dumps(data).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Cache-Control", "no-cache, no-store, must-revalidate")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        url = urlparse(self.path)
        path = url.path.rstrip("/")

        if path == "" or path == "/index.html":
            html_file = os.path.join(DASHBOARD_DIR, "index.html")
            if os.path.exists(html_file):
                with open(html_file, "rb") as f:
                    content = f.read()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)
            else:
                self.send_error(404, "Dashboard HTML not found")
            return

        if path == "/api/status" or path == "/api/containers":
            with _STATUS_LOCK:
                now = time.time()
                if _STATUS_CACHE["payload"] is not None and (now - _STATUS_CACHE["ts"]) < 1.5:
                    self._send_json(_STATUS_CACHE["payload"])
                    return

                containers = get_docker_containers()
                stats = get_docker_stats()
                sim_stats = get_simulator_stats()

                total_used_bytes = 0.0
                total_limit_bytes = 0.0
                running_count = 0
                healthy_count = 0
                unhealthy_count = 0
                error_count = 0

                merged = []
                known_names = set(containers.keys()) | set(SERVICE_METADATA.keys())

                for name in sorted(known_names):
                    c_info = containers.get(name, {})
                    s_info = stats.get(name, {})
                    meta = SERVICE_METADATA.get(name, {
                        "tier": "other",
                        "title": name.replace("lakehouse-", "").replace("boc-", "").replace("-1", "").title(),
                        "port": None,
                        "url": None,
                        "description": ""
                    })

                    state = c_info.get("state", "stopped")
                    health = c_info.get("health", "none")
                    exit_code = c_info.get("exit_code", 0)

                    used_b = s_info.get("mem_used_bytes", 0.0)
                    limit_b = s_info.get("mem_limit_bytes", 0.0)
                    cpu_perc = s_info.get("cpu_perc", "0.0")
                    net_io = s_info.get("net_io", "0B / 0B")

                    if state == "running":
                        running_count += 1
                        total_used_bytes += used_b
                        total_limit_bytes += limit_b

                    if health == "healthy":
                        healthy_count += 1
                    elif health == "unhealthy":
                        unhealthy_count += 1
                    elif state == "exited" and exit_code != 0:
                        error_count += 1

                    tier = meta.get("tier", "other")
                    title = meta.get("title", name)
                    port = meta.get("port")
                    url_link = meta.get("url")

                    merged.append({
                        "name": name,
                        "title": title,
                        "tier": tier,
                        "port": port,
                        "url": url_link,
                        "description": meta.get("description", ""),
                        "state": state,
                        "health": health,
                        "exit_code": exit_code,
                        "cpu_perc": cpu_perc,
                        "mem_used_bytes": used_b,
                        "mem_used_mb": round(used_b / (1024 * 1024), 1),
                        "mem_limit_bytes": limit_b,
                        "mem_limit_mb": round(limit_b / (1024 * 1024), 1),
                        "mem_perc": s_info.get("mem_perc", "0.0"),
                        "net_io": net_io,
                        "status_str": c_info.get("status_str", "Not running")
                    })

                resp = {
                    "timestamp": time.time(),
                    "docker_ram_limit_bytes": DOCKER_RAM_LIMIT_BYTES,
                    "docker_ram_limit_gb": DOCKER_RAM_LIMIT_GB,
                    "total_mem_used_bytes": total_used_bytes,
                    "total_mem_used_mb": round(total_used_bytes / (1024 * 1024), 1),
                    "total_mem_used_gb": round(total_used_bytes / (1024 * 1024 * 1024), 2),
                    "cluster_mem_perc": round((total_used_bytes / DOCKER_RAM_LIMIT_BYTES) * 100, 1),
                    "summary": {
                        "total": len(merged),
                        "running": running_count,
                        "healthy": healthy_count,
                        "unhealthy": unhealthy_count,
                        "error": error_count,
                    },
                    "containers": merged,
                    "simulator": sim_stats
                }
                _STATUS_CACHE["ts"] = time.time()
                _STATUS_CACHE["payload"] = resp

            self._send_json(resp)
            return

        if path.startswith("/api/logs/"):
            container_name = unquote(path[len("/api/logs/"):])
            logs = get_container_logs(container_name, tail=75)
            self._send_json({"container": container_name, "logs": logs})
            return

        self.send_error(404, "Endpoint not found")


def run_server():
    server_address = (HOST, PORT)
    httpd = ThreadingHTTPServer(server_address, DashboardHandler)
    print(f"\n" + "="*60)
    print(f"  BOC Lakehouse Real-time Architecture Dashboard")
    print(f"  Listening on: http://localhost:{PORT}")
    print(f"  Docker RAM Ceiling: {DOCKER_RAM_LIMIT_GB} GB")
    print(f"="*60 + "\n")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down dashboard server...")
        httpd.server_close()


if __name__ == "__main__":
    run_server()

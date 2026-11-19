#!/usr/bin/env python3
"""
BOC Data Source Simulator - engine + API + dashboard host (stdlib only, no installs needed).

  python3 server.py [--host 127.0.0.1] [--port 8080] [--lake ./data_lake]

* Every simulated BOC system streams micro-batches (NDJSON) and runs scheduled batch uploads.
* Each system has its own endpoint (HTTP POST or local landing-zone folder), editable in the dashboard.
* A built-in sink at /sink/<system_id> writes Hive-partitioned files into the lake landing zone,
  so the prototype works end-to-end before you plug in Kafka REST / S3 gateway / NiFi / Spark.
All data is synthetic.
"""
import argparse
import copy
import csv
import io
import json
import os
import queue
import shutil
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import generators as G

BASE = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(BASE, "config.json")
CATALOG = {s["id"]: s for s in G.SYSTEMS}
DIURNAL = [.15, .10, .08, .08, .10, .20, .40, .70, 1.0, 1.3, 1.4, 1.4, 1.3, 1.2, 1.2, 1.3, 1.4, 1.3, 1.1, .9, .7, .5, .35, .2]


# ----------------------------------------------------------------------------- config
def default_system_cfg(meta, base_url):
    sid = meta["id"]
    datasets = list(G.BATCH.get(sid, {"": None}))
    return {
        "enabled": True,
        "stream": {"enabled": meta["rate"] > 0, "rate": meta["rate"], "flush_ms": 1000, "max_batch": 500},
        "batch": {"enabled": True, "schedule_type": "interval", "interval_sec": 180, "daily_at": "23:30",
                  "dataset": datasets[0], "size": meta["size"], "format": "ndjson"},
        "endpoint": {"type": "http", "url": f"{base_url}/sink/{sid}", "batch_url": "", "auth_header": "", "auth_value": "",
                     "headers": {}, "file_dir": ""},
        "quality": {"malformed_pct": 0.3, "duplicate_pct": 0.3, "late_pct": 1.0, "late_max_min": 30},
        "weights": {k: v[0] for k, v in G.EVENTS.get(sid, {}).items()},
    }


def default_config(base_url):
    return {"global": {"running": True, "rate_multiplier": 1.0, "diurnal": False, "seed": 42, "pool_size": 5000,
                       "landing_cap_mb": 5120, "base_url": base_url},
            "systems": {s["id"]: default_system_cfg(s, base_url) for s in G.SYSTEMS}}


def merge(dst, src):
    """Recursive merge that only accepts known keys and coerces to the existing type."""
    for k, v in src.items():
        if k not in dst:
            if isinstance(dst, dict) and dst is not None and k in ("headers",):
                dst[k] = v
            continue
        cur = dst[k]
        if isinstance(cur, dict) and isinstance(v, dict):
            if k in ("headers",):
                dst[k] = {str(a): str(b) for a, b in v.items()}
            elif k == "weights":
                for a, b in v.items():
                    if a in cur:
                        cur[a] = max(0.0, float(b))
            else:
                merge(cur, v)
        elif isinstance(cur, bool):
            dst[k] = bool(v)
        elif isinstance(cur, int):
            dst[k] = int(float(v))
        elif isinstance(cur, float):
            dst[k] = float(v)
        elif isinstance(cur, str):
            dst[k] = "" if v is None else str(v)


def clamp_system(cfg):
    s, b, q = cfg["stream"], cfg["batch"], cfg["quality"]
    s["rate"] = min(max(float(s["rate"]), 0.0), 3000.0)
    s["flush_ms"] = min(max(int(s["flush_ms"]), 100), 60000)
    s["max_batch"] = min(max(int(s["max_batch"]), 1), 5000)
    b["size"] = min(max(int(b["size"]), 1), 200000)
    b["interval_sec"] = min(max(int(b["interval_sec"]), 5), 7 * 86400)
    if b["format"] not in ("json", "ndjson", "csv"):
        b["format"] = "ndjson"
    if b["schedule_type"] not in ("interval", "daily", "manual"):
        b["schedule_type"] = "interval"
    for k in ("malformed_pct", "duplicate_pct", "late_pct"):
        q[k] = min(max(float(q[k]), 0.0), 100.0)
    q["late_max_min"] = min(max(int(q["late_max_min"]), 1), 1440)
    if cfg["endpoint"]["type"] not in ("http", "file"):
        cfg["endpoint"]["type"] = "http"


# ----------------------------------------------------------------------------- landing zone / sink
class Landing:
    def __init__(self, root):
        self.root = os.path.abspath(root)
        self.lock = threading.Lock()
        self.sink = {}  # sid -> stats received by the built-in sink
        self.bytes = 0
        self.rescan()

    def rescan(self):
        total = 0
        base = os.path.join(self.root, "landing")
        for dp, _, fs in os.walk(base):
            for f in fs:
                try:
                    total += os.path.getsize(os.path.join(dp, f))
                except OSError:
                    pass
        self.bytes = total

    def write(self, sid, mode, dataset, ext, data, nrec, root=None, max_bytes=None):
        t = G.now()
        root = os.path.abspath(root) if root else self.root
        parts = [root, "landing", sid, mode] + ([dataset] if mode == "batch" and dataset else []) + [f"dt={t:%Y-%m-%d}", f"hh={t:%H}"]
        d = os.path.join(*parts)
        with self.lock:
            if root == self.root and max_bytes is not None and self.bytes + len(data) > max_bytes:
                raise LandingCapacityError
            os.makedirs(d, exist_ok=True)
            if mode == "stream":
                path = os.path.join(d, f"mm{t:%M}.ndjson")
                with open(path, "ab") as f:
                    f.write(data)
            else:
                path = os.path.join(d, f"{dataset or 'data'}-{t:%Y%m%dT%H%M%S%f}.{ext}")
                with open(path, "wb") as f:
                    f.write(data)
            if root == self.root:
                self.bytes += len(data)
            st = self.sink.setdefault(sid, {"messages": 0, "records": 0, "bytes": 0, "last": None, "last_file": None})
            st["messages"] += 1
            st["records"] += nrec
            st["bytes"] += len(data)
            st["last"] = G.iso(t)
            st["last_file"] = os.path.relpath(path, root)
        return path

class LandingCapacityError(Exception):
    pass


    def summary(self):
        out = {}
        base = os.path.join(self.root, "landing")
        if not os.path.isdir(base):
            return out
        for sid in os.listdir(base):
            files = size = 0
            for dp, _, fs in os.walk(os.path.join(base, sid)):
                for f in fs:
                    files += 1
                    try:
                        size += os.path.getsize(os.path.join(dp, f))
                    except OSError:
                        pass
            out[sid] = {"files": files, "bytes": size}
        return out

    def clear(self):
        with self.lock:
            shutil.rmtree(os.path.join(self.root, "landing"), ignore_errors=True)
            self.bytes = 0
            self.sink = {}


# ----------------------------------------------------------------------------- engine
class SysState:
    def __init__(self):
        self.st = dict(events=0, batches=0, batch_records=0, bytes=0, ok=0, fail=0, dropped=0, malformed=0, dups=0, late=0,
                       last_event=None, last_error=None, last_batch=None, last_batch_status=None, next_batch_ts=None)
        self.buf, self.buf_since, self.tokens = [], 0.0, 0.0
        self.rs, self.rc = [0] * 60, [0] * 60
        self.tail = deque(maxlen=100)
        self.batch_running = False

    def bump(self, n, t):
        sec = int(t)
        i = sec % 60
        if self.rs[i] != sec:
            self.rs[i], self.rc[i] = sec, 0
        self.rc[i] += n

    def series(self, t):
        out = []
        for k in range(59, -1, -1):
            sec = int(t) - k
            i = sec % 60
            out.append(self.rc[i] if self.rs[i] == sec else 0)
        return out


class Engine:
    def __init__(self, cfg, lake):
        self.cfg = cfg
        self.landing = Landing(lake)
        self.ctx = G.Ctx(cfg["global"]["seed"], cfg["global"]["pool_size"])
        self.states = {sid: SysState() for sid in cfg["systems"]}
        self.lock = threading.RLock()
        self.pool = ThreadPoolExecutor(max_workers=12, thread_name_prefix="deliver")
        self.bpool = ThreadPoolExecutor(max_workers=3, thread_name_prefix="batch")
        self.inflight = 0
        self.history = deque(maxlen=200)
        self.subs = {}
        self.alive = True
        self.started = time.time()
        for sid in self.states:
            self.reschedule(sid)
        threading.Thread(target=self.loop, daemon=True).start()

    # ---- persistence
    def save(self):
        with self.lock:
            tmp = CONFIG_PATH + ".tmp"
            with open(tmp, "w") as f:
                json.dump(self.cfg, f, indent=2)
            os.replace(tmp, CONFIG_PATH)

    # ---- scheduling
    def reschedule(self, sid):
        b = self.cfg["systems"][sid]["batch"]
        st = self.states[sid]
        t = time.time()
        if not b["enabled"] or b["schedule_type"] == "manual" or not G.BATCH.get(sid):
            st.st["next_batch_ts"] = None
        elif b["schedule_type"] == "interval":
            st.st["next_batch_ts"] = t + b["interval_sec"]
        else:
            hh, mm = (b["daily_at"] + ":0").split(":")[:2]
            n = G.now()
            nxt = n.replace(hour=int(hh) % 24, minute=int(mm) % 60, second=0, microsecond=0)
            if nxt <= n:
                nxt += timedelta(days=1)
            st.st["next_batch_ts"] = nxt.timestamp()

    def diurnal(self):
        g = self.cfg["global"]
        if not g["diurnal"]:
            return 1.0
        n = G.now()
        a, b = DIURNAL[n.hour], DIURNAL[(n.hour + 1) % 24]
        m = a + (b - a) * n.minute / 60
        if n.day >= 25 or n.day <= 2:
            m *= 1.25
        if n.weekday() >= 5:
            m *= 0.8
        return m

    # ---- record building
    def make_record(self, sid, etype, fn, mode="stream"):
        q = self.cfg["systems"][sid]["quality"]
        c, r = self.ctx, self.ctx.rng
        payload = fn(c)
        et = None
        if q["late_pct"] and r.random() * 100 < q["late_pct"]:
            et = G.now() - timedelta(minutes=r.randint(1, q["late_max_min"]))
            self.states[sid].st["late"] += 1
        rec = G.envelope(c, sid, etype, payload, mode, et)
        return self.corrupt(sid, rec, q)

    def corrupt(self, sid, rec, q):
        r, st = self.ctx.rng, self.states[sid].st
        if q["malformed_pct"] and r.random() * 100 < q["malformed_pct"]:
            p = rec["payload"]
            if p:
                k = r.choice(list(p))
                p[k] = r.choice([None, "", "N/A", -1, "NaN"])
                st["malformed"] += 1
        return rec

    def pick_event(self, sid):
        w = self.cfg["systems"][sid]["weights"]
        evs = G.EVENTS.get(sid, {})
        names = [n for n in evs if w.get(n, 0) > 0]
        if not names:
            return None
        n = self.ctx.rng.choices(names, [w[x] for x in names])[0]
        return n, evs[n][1]

    # ---- main loop
    def loop(self):
        last = time.time()
        while self.alive:
            time.sleep(0.1)
            t = time.time()
            dt, last = t - last, t
            g = self.cfg["global"]
            if not g["running"]:
                continue
            mult = g["rate_multiplier"] * self.diurnal()
            for sid, sc in self.cfg["systems"].items():
                if not sc["enabled"]:
                    continue
                stt = self.states[sid]
                s = sc["stream"]
                try:
                    if s["enabled"] and s["rate"] > 0:
                        stt.tokens += s["rate"] * mult * dt
                        n = min(int(stt.tokens), 5000)
                        stt.tokens -= int(stt.tokens)
                        for _ in range(n):
                            pe = self.pick_event(sid)
                            if not pe:
                                break
                            rec = self.make_record(sid, pe[0], pe[1])
                            self.emit(sid, stt, rec, t)
                            if self.ctx.rng.random() * 100 < sc["quality"]["duplicate_pct"]:
                                stt.st["dups"] += 1
                                stt.buf.append(rec)
                        if n:
                            stt.bump(n, t)
                        if stt.buf and (len(stt.buf) >= s["max_batch"] or t - stt.buf_since >= s["flush_ms"] / 1000):
                            self.flush(sid)
                    nb = stt.st["next_batch_ts"]
                    if nb and t >= nb and not stt.batch_running:
                        stt.st["next_batch_ts"] = None
                        self.run_batch_async(sid, manual=False)
                except Exception as e:  # keep the loop alive
                    stt.st["last_error"] = f"engine: {e!r}"

    def emit(self, sid, stt, rec, t):
        if not stt.buf:
            stt.buf_since = t
        stt.buf.append(rec)
        stt.st["events"] += 1
        stt.st["last_event"] = rec["event_time"]
        stt.tail.append(rec)
        if self.subs:
            line = None
            for key in (sid, "all"):
                for qq in self.subs.get(key, ()):
                    if line is None:
                        line = json.dumps(rec, separators=(",", ":"))
                    try:
                        qq.put_nowait(line)
                    except queue.Full:
                        pass

    def flush(self, sid):
        stt = self.states[sid]
        recs, stt.buf = stt.buf, []
        with self.lock:
            if self.inflight >= 300:
                stt.st["dropped"] += len(recs)
                stt.st["last_error"] = "backpressure: delivery queue full, dropped micro-batch"
                return
            self.inflight += 1
        body = ("\n".join(json.dumps(r, separators=(",", ":")) for r in recs) + "\n").encode()
        self.pool.submit(self._deliver_task, sid, body, "stream", "", "ndjson", len(recs))

    def _deliver_task(self, sid, body, mode, dataset, fmt, n):
        try:
            return self.deliver(sid, body, mode, dataset, fmt, n)
        finally:
            with self.lock:
                self.inflight -= 1

    # ---- delivery
    def deliver(self, sid, body, mode, dataset, fmt, nrec):
        sc = self.cfg["systems"][sid]
        ep = sc["endpoint"]
        stt = self.states[sid]
        ext = {"json": "json", "ndjson": "ndjson", "csv": "csv"}[fmt]
        ctype = {"json": "application/json", "ndjson": "application/x-ndjson", "csv": "text/csv"}[fmt]
        if ep["type"] == "file":
            try:
                cap_bytes = int(self.cfg["global"]["landing_cap_mb"] * 1_000_000)
                self.landing.write(sid, mode, dataset, ext, body, nrec, root=ep["file_dir"] or None, max_bytes=cap_bytes)
                stt.st["ok"] += 1
                stt.st["bytes"] += len(body)
                return True, "file written"
            except Exception as e:
                stt.st["fail"] += 1
                stt.st["last_error"] = f"file: {e}"
                return False, str(e)
        url = (ep["batch_url"] if mode == "batch" and ep["batch_url"] else ep["url"]).strip()
        hdr = {"Content-Type": ctype, "X-BOC-Source": sid, "X-BOC-Mode": mode, "X-BOC-Dataset": dataset or "", "X-BOC-Records": str(nrec),
               "X-BOC-Format": fmt, "User-Agent": "boc-sim/1.0"}
        hdr.update(ep["headers"])
        if ep["auth_header"]:
            hdr[ep["auth_header"]] = ep["auth_value"]
        err = "unknown"
        for attempt in range(3):
            try:
                if not url.startswith(("http://", "https://")):
                    raise ValueError("endpoint URL must start with http:// or https://")
                req = urllib.request.Request(url, data=body, headers=hdr, method="POST")
                with urllib.request.urlopen(req, timeout=8) as resp:
                    code = resp.status
                if 200 <= code < 300:
                    stt.st["ok"] += 1
                    stt.st["bytes"] += len(body)
                    return True, f"HTTP {code}"
                err = f"HTTP {code}"
            except urllib.error.HTTPError as e:
                err = f"HTTP {e.code} {e.reason}"
                e.close()
                if 400 <= e.code < 500 and e.code != 429:
                    break
            except Exception as e:
                err = f"{type(e).__name__}: {e}"
            time.sleep(0.3 * 2 ** attempt)
        stt.st["fail"] += 1
        stt.st["last_error"] = f"{G.iso()} {mode} -> {err}"
        return False, err

    # ---- batch
    def build_batch(self, sid, n=None, preview=False):
        sc = self.cfg["systems"][sid]
        b = sc["batch"]
        fn = G.BATCH.get(sid, {}).get(b["dataset"])
        if not fn:
            raise ValueError(f"no batch dataset '{b['dataset']}' for {sid}")
        payloads = fn(self.ctx, n or b["size"])
        recs = [G.envelope(self.ctx, sid, b["dataset"], p, "batch") for p in payloads]
        if not preview:
            q = sc["quality"]
            recs = [self.corrupt(sid, r, q) for r in recs]
            dup = [r for r in recs if self.ctx.rng.random() * 100 < q["duplicate_pct"]]
            self.states[sid].st["dups"] += len(dup)
            recs += dup
        return recs

    def serialize(self, recs, fmt):
        if fmt == "json":
            return json.dumps(recs, separators=(",", ":")).encode()
        if fmt == "ndjson":
            return ("\n".join(json.dumps(r, separators=(",", ":")) for r in recs) + "\n").encode()
        rows, cols = [], {}
        for r in recs:
            row = {k: r[k] for k in ("event_id", "source_system", "event_type", "event_time", "emitted_at", "ingest_mode")}
            for k, v in (r.get("payload") or {}).items():
                row["payload." + k] = json.dumps(v) if isinstance(v, (dict, list)) else v
            for k in row:
                cols[k] = 1
            rows.append(row)
        buf = io.StringIO()
        w = csv.DictWriter(buf, fieldnames=list(cols), lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
        return buf.getvalue().encode()

    def run_batch_async(self, sid, manual=True):
        stt = self.states[sid]
        if stt.batch_running:
            return False
        stt.batch_running = True
        self.bpool.submit(self.run_batch, sid, manual)
        return True

    def run_batch(self, sid, manual=False):
        stt = self.states[sid]
        sc = self.cfg["systems"][sid]
        b = sc["batch"]
        t0 = time.time()
        row = {"system": sid, "dataset": b["dataset"], "format": b["format"], "manual": manual, "started": G.iso(), "records": 0, "bytes": 0, "status": "RUNNING", "detail": ""}
        self.history.appendleft(row)
        try:
            recs = self.build_batch(sid)
            body = self.serialize(recs, b["format"])
            ok, detail = self.deliver(sid, body, "batch", b["dataset"], b["format"], len(recs))
            row.update(records=len(recs), bytes=len(body), status="OK" if ok else "FAILED", detail=detail)
            if ok:
                stt.st["batches"] += 1
                stt.st["batch_records"] += len(recs)
        except Exception as e:
            row.update(status="FAILED", detail=repr(e))
            stt.st["last_error"] = f"batch: {e!r}"
        finally:
            row["duration_ms"] = int((time.time() - t0) * 1000)
            stt.st["last_batch"] = G.iso()
            stt.st["last_batch_status"] = row["status"]
            stt.batch_running = False
            self.reschedule(sid)

    # ---- reporting
    def stats(self):
        t = time.time()
        g_series = [0] * 60
        systems = {}
        total = {"events": 0, "batches": 0, "ok": 0, "fail": 0, "dropped": 0, "batch_records": 0}
        for sid, stt in self.states.items():
            ser = stt.series(t)
            g_series = [a + b for a, b in zip(g_series, ser)]
            d = dict(stt.st)
            d["series"] = ser
            d["eps"] = round(sum(ser[-5:]) / 5, 1)
            d["batch_running"] = stt.batch_running
            d["buffered"] = len(stt.buf)
            systems[sid] = d
            for k in total:
                total[k] += stt.st[k]
        return {"now": t, "uptime_sec": int(t - self.started), "running": self.cfg["global"]["running"], "diurnal_factor": round(self.diurnal(), 3),
                "totals": total, "eps": round(sum(g_series[-5:]) / 5, 1), "series": g_series, "inflight": self.inflight,
                "landing_mb": round(self.landing.bytes / 1e6, 2), "landing_cap_mb": self.cfg["global"]["landing_cap_mb"],
                "systems": systems, "sinks": self.landing.sink, "history": list(self.history)[:40]}

    def rebuild_ctx(self):
        g = self.cfg["global"]
        self.ctx = G.Ctx(g["seed"], g["pool_size"])


# ----------------------------------------------------------------------------- HTTP
ENGINE = None


class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _send(self, code, body, ctype="application/json"):
        if not isinstance(body, (bytes, bytearray)):
            body = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(n) if n else b""

    def _json(self):
        try:
            return json.loads(self._body() or b"{}")
        except Exception:
            return {}

    # ---- routing
    def do_GET(self):
        u = urlparse(self.path)
        p, q = u.path, {k: v[0] for k, v in parse_qs(u.query).items()}
        e = ENGINE
        try:
            if p == "/favicon.ico":
                return self._send(204, b"", "image/x-icon")
            if p in ("/", "/index.html"):
                for cand in (os.path.join(BASE, "static", "index.html"), os.path.join(BASE, "index.html")):
                    if os.path.exists(cand):
                        with open(cand, "rb") as f:
                            return self._send(200, f.read(), "text/html; charset=utf-8")
                msg = ("<h2>index.html not found</h2><p>Put <code>index.html</code> in a folder named <code>static</code> next to "
                       "server.py, (or directly beside server.py), then refresh.</p><p>Looked in: " + BASE + "</p>")
                return self._send(404, msg.encode(), "text/html; charset=utf-8")
            if p == "/api/config":
                cat = [{k: v for k, v in s.items()} | {"events": {n: w[0] for n, w in G.EVENTS.get(s["id"], {}).items()}, "datasets": list(G.BATCH.get(s["id"], {}))} for s in G.SYSTEMS]
                return self._send(200, {"config": e.cfg, "catalog": cat})
            if p == "/api/stats":
                return self._send(200, e.stats())
            if p == "/api/landing":
                return self._send(200, {"root": e.landing.root, "bytes": e.landing.bytes, "systems": e.landing.summary()})
            if p == "/api/tail":
                sid = q.get("system", "")
                n = min(int(q.get("n", 50)), 100)
                return self._send(200, list(e.states[sid].tail)[-n:] if sid in e.states else [])
            if p.startswith("/api/preview/"):
                sid = p.rsplit("/", 1)[1]
                if sid not in e.states:
                    return self._send(404, {"error": "unknown system"})
                n = min(int(q.get("n", 3)), 20)
                if q.get("mode") == "batch":
                    recs = e.build_batch(sid, n, preview=True)
                else:
                    recs = []
                    for _ in range(n):
                        pe = e.pick_event(sid)
                        if pe:
                            recs.append(G.envelope(e.ctx, sid, pe[0], pe[1](e.ctx)))
                return self._send(200, recs)
            if p == "/api/stream":
                return self.sse(q.get("system", "all"))
            return self._send(404, {"error": "not found"})
        except Exception as ex:
            return self._send(500, {"error": repr(ex)})

    def do_POST(self):
        self.route_write("POST")

    def do_PUT(self):
        self.route_write("PUT")

    def route_write(self, method):
        u = urlparse(self.path)
        p = u.path
        e = ENGINE
        try:
            if p.startswith("/sink/"):
                return self.sink(p.split("/")[2])
            d = self._json()
            parts = p.strip("/").split("/")
            if p == "/api/global" and method in ("PUT", "POST"):
                g = e.cfg["global"]
                old = (g["seed"], g["pool_size"])
                merge(g, d)
                g["rate_multiplier"] = min(max(g["rate_multiplier"], 0.0), 100.0)
                g["pool_size"] = min(max(g["pool_size"], 50), 200000)
                if old != (g["seed"], g["pool_size"]):
                    e.rebuild_ctx()
                e.save()
                return self._send(200, g)
            if p == "/api/bulk":
                a = d.get("action")
                if a in ("pause", "resume"):
                    e.cfg["global"]["running"] = a == "resume"
                elif a in ("start_all", "stop_all"):
                    for sc in e.cfg["systems"].values():
                        sc["enabled"] = a == "start_all"
                e.save()
                return self._send(200, {"ok": True})
            if p == "/api/landing/clear":
                e.landing.clear()
                return self._send(200, {"ok": True})
            if p == "/api/reset":
                e.cfg.update(default_config(e.cfg["global"]["base_url"]))
                for sid in e.states:
                    e.reschedule(sid)
                e.save()
                return self._send(200, {"ok": True})
            if len(parts) == 3 and parts[:2] == ["api", "systems"] and method == "PUT":
                sid = parts[2]
                if sid not in e.cfg["systems"]:
                    return self._send(404, {"error": "unknown system"})
                sc = e.cfg["systems"][sid]
                new = copy.deepcopy(sc)
                merge(new, d)
                clamp_system(new)
                e.cfg["systems"][sid] = new
                e.reschedule(sid)
                e.save()
                return self._send(200, new)
            if len(parts) == 4 and parts[:2] == ["api", "systems"] and parts[3] == "action" and method == "POST":
                sid, a = parts[2], d.get("action")
                if sid not in e.cfg["systems"]:
                    return self._send(404, {"error": "unknown system"})
                if a in ("start", "stop"):
                    e.cfg["systems"][sid]["enabled"] = a == "start"
                    e.save()
                    return self._send(200, {"ok": True})
                if a == "run_batch":
                    return self._send(200, {"started": e.run_batch_async(sid, manual=True)})
                if a == "test_endpoint":
                    rec = G.envelope(e.ctx, sid, "connectivity_test", {"hello": "from boc-sim"}, "test")
                    ok, detail = e.deliver(sid, (json.dumps(rec) + "\n").encode(), "test", "", "ndjson", 1)
                    return self._send(200, {"ok": ok, "detail": detail})
            return self._send(404, {"error": "not found"})
        except Exception as ex:
            return self._send(500, {"error": repr(ex)})

    # ---- built-in sink (acts like a lake ingestion endpoint)
    def sink(self, sid):
        e = ENGINE
        body = self._body()
        mode = self.headers.get("X-BOC-Mode", "stream")
        if sid not in e.states:
            return self._send(404, {"error": "unknown system"})
        if mode == "test":
            return self._send(200, {"ok": True, "test": True})
        fmt = self.headers.get("X-BOC-Format", "ndjson")
        n = int(self.headers.get("X-BOC-Records") or 0)
        ds = self.headers.get("X-BOC-Dataset", "")
        cap_bytes = int(e.cfg["global"]["landing_cap_mb"] * 1_000_000)
        try:
            e.landing.write(
                sid,
                "batch" if mode == "batch" else "stream",
                ds,
                fmt if fmt in ("json", "ndjson", "csv") else "ndjson",
                body,
                n,
                max_bytes=cap_bytes,
            )
        except LandingCapacityError:
            return self._send(507, {"error": "landing zone cap reached; increase the cap to continue delivery"})
        return self._send(200, {"ok": True, "records": n})

    # ---- server-sent events: live tail
    def sse(self, sid):
        e = ENGINE
        qq = queue.Queue(maxsize=500)
        e.subs.setdefault(sid, []).append(qq)
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "keep-alive")
            self.end_headers()
            while e.alive:
                try:
                    line = qq.get(timeout=10)
                    self.wfile.write(f"data: {line}\n\n".encode())
                except queue.Empty:
                    self.wfile.write(b": ping\n\n")
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            try:
                e.subs[sid].remove(qq)
            except (KeyError, ValueError):
                pass
            self.close_connection = True


def main():
    global ENGINE
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=int(os.environ.get("PORT", 8080)))
    ap.add_argument("--lake", default=os.path.join(BASE, "data_lake"))
    ap.add_argument("--paused", action="store_true", help="start with generation paused")
    a = ap.parse_args()
    base_url = f"http://127.0.0.1:{a.port}"
    cfg = default_config(base_url)
    if os.path.exists(CONFIG_PATH):
        try:
            with open(CONFIG_PATH) as f:
                saved = json.load(f)
            merge(cfg["global"], saved.get("global", {}))
            for sid, sc in saved.get("systems", {}).items():
                if sid in cfg["systems"]:
                    merge(cfg["systems"][sid], sc)
        except Exception as ex:
            print("config.json unreadable, using defaults:", ex)
    for sc in cfg["systems"].values():
        clamp_system(sc)
    if a.paused:
        cfg["global"]["running"] = False
    cfg["global"]["base_url"] = base_url
    ENGINE = Engine(cfg, a.lake)
    ENGINE.save()
    srv = ThreadingHTTPServer((a.host, a.port), H)
    srv.daemon_threads = True
    print(f"BOC simulator running -> http://{a.host}:{a.port}   lake: {ENGINE.landing.root}   systems: {len(cfg['systems'])}")
    try:
        srv.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        print("\nShutting down...", flush=True)
        ENGINE.alive = False
        try:
            ENGINE.save()
        except Exception:
            pass
        ENGINE.pool.shutdown(wait=False, cancel_futures=True)
        ENGINE.bpool.shutdown(wait=False, cancel_futures=True)
        # Hard exit: do not wait for in-flight HTTP retries or open live-tail (SSE) connections.
        os._exit(0)


if __name__ == "__main__":
    main()

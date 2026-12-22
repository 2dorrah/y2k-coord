#!/usr/bin/env python3
"""
HOST V24 — APPROVED PEER COORDINATION
Python 3.8+, standard library only.

Standalone local monitor plus opt-in, authenticated coordination with peers
that an operator explicitly registers. No peer discovery, unsolicited contact,
self-installation, file transfer, or autonomous propagation.

Run locally:
    python host_v24_peer_coordination.py

Enable coordination only after configuring approved HTTPS peers:
    HOST_PEER_TOKEN='a-long-random-shared-secret' \
    python host_v24_peer_coordination.py --peer https://peer.example:8443

On Android/Termux, keep the service bound to 127.0.0.1 unless you deliberately
configure a trusted reverse proxy/firewall. Peer endpoints must use HTTPS.
"""
import argparse
import hashlib
import hmac
import json
import logging
import os
import platform
import secrets
import shutil
import socket
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

VERSION = "25.0"
DATA_DIR = Path.home() / ".host_engine"
STATE_FILE = DATA_DIR / "host_v25_state.json"
LOG_FILE = DATA_DIR / "host_v25.log"
MAX_BODY = 8192
PEER_INTERVAL = 30
MAX_PEERS = 12


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def cpu_percent():
    try:
        def sample():
            vals = [int(x) for x in Path("/proc/stat").read_text().splitlines()[0].split()[1:]]
            return sum(vals), vals[3] + (vals[4] if len(vals) > 4 else 0)
        a, idle_a = sample()
        time.sleep(0.08)
        b, idle_b = sample()
        return round(100 * (1 - (idle_b-idle_a)/(b-a)), 1) if b > a else None
    except (OSError, ValueError, IndexError):
        return None


def memory_percent():
    try:
        values = {}
        for line in Path("/proc/meminfo").read_text().splitlines():
            key, val = line.split(":", 1)
            values[key] = int(val.strip().split()[0])
        total = values["MemTotal"]
        available = values.get("MemAvailable", values.get("MemFree", 0))
        return round(100 * (total-available)/total, 1) if total else None
    except (OSError, ValueError, KeyError):
        return None


class Host:
    def __init__(self, interval, peers, token):
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        self.backup_dir = DATA_DIR / "approved_backups"
        self.backup_dir.mkdir(parents=True, exist_ok=True)
        logging.basicConfig(filename=str(LOG_FILE), level=logging.INFO,
                            format="%(asctime)s | %(levelname)s | %(message)s")
        self.interval = max(5, min(int(interval), 300))
        self.lock = threading.RLock()
        self.stop_event = threading.Event()
        self.events = deque(maxlen=200)
        self.cycle = 0
        self.started = time.time()
        self.health = "INITIALIZING"
        self.sample = None
        self.worker = None
        self.peer_worker = None
        self.peer_stop = threading.Event()
        self.token = token
        self.peers = self._validate_peers(peers)
        self.peer_status = {
            p: {"state": "REGISTERED", "last_seen": None, "last_error": None}
            for p in self.peers
        }
        # Safe automation: backups stay on this device in one fixed directory.
        self.auto_backup_seconds = 6 * 60 * 60
        self.last_auto_backup = 0.0
        # "Dimensional spread" is a virtual-only simulation, never real device discovery.
        self.dimension_nodes = [
            {"id": "HOST-CORE", "kind": "LOCAL", "state": "ACTIVE"}
        ]
        self.dimension_round = 0
        self.load()

    @staticmethod
    def _validate_peers(peers):
        clean = []
        for raw in peers:
            u = urlparse(raw)
            if u.scheme != "https" or not u.hostname or u.username or u.password:
                raise ValueError("Peer URLs must be HTTPS URLs without embedded credentials.")
            if u.path not in ("", "/") or u.query or u.fragment:
                raise ValueError("Peer URL must contain only scheme, host, and optional port.")
            normalized = "https://" + u.netloc
            if normalized not in clean:
                clean.append(normalized)
        if len(clean) > MAX_PEERS:
            raise ValueError("At most 12 explicitly registered peers are allowed.")
        return clean

    def event(self, kind, detail):
        item = {"time": now(), "kind": kind, "detail": str(detail)[:220]}
        with self.lock:
            self.events.append(item)
        logging.info("%s: %s", kind, detail)

    def load(self):
        try:
            if STATE_FILE.exists():
                saved = json.loads(STATE_FILE.read_text(encoding="utf-8"))
                self.cycle = max(0, int(saved.get("cycle", 0)))
                for item in saved.get("events", [])[-100:]:
                    if isinstance(item, dict):
                        self.events.append(item)
                self.event("MEMORY", "Previous local event history restored.")
        except (OSError, ValueError, TypeError) as exc:
            self.event("WARNING", "State restore skipped: " + str(exc))

    def activate(self):
        with self.lock:
            if self.worker and self.worker.is_alive():
                return False
            self.stop_event.clear()
            self.worker = threading.Thread(target=self._monitor, daemon=True)
            self.worker.start()
            if self.peers and self.token:
                self.start_peer_coordination()
        self.event("ACTIVATE", "Local HOST monitor activated.")
        return True

    def deactivate(self):
        self.stop_event.set()
        self.stop_peer_coordination()
        worker = self.worker
        if worker and worker.is_alive():
            worker.join(timeout=3)
        self.event("STOP", "Local monitor and peer coordination stopped by operator.")
        return True

    def start_peer_coordination(self):
        if not self.peers or not self.token:
            return False
        if self.peer_worker and self.peer_worker.is_alive():
            return False
        self.peer_stop.clear()
        self.peer_worker = threading.Thread(target=self._peer_loop, daemon=True)
        self.peer_worker.start()
        self.event("PEER", "Authenticated coordination started for registered peers only.")
        return True

    def stop_peer_coordination(self):
        self.peer_stop.set()
        worker = self.peer_worker
        if worker and worker.is_alive():
            worker.join(timeout=2)

    def _peer_loop(self):
        while not self.peer_stop.is_set() and not self.stop_event.is_set():
            with self.lock:
                snapshot = dict(self.sample or {})
                snapshot.update({"host": socket.gethostname(), "version": VERSION,
                                 "sent_at": now(), "cycle": self.cycle})
            body = json.dumps(snapshot, separators=(",", ":")).encode()
            signature = hmac.new(self.token.encode(), body, hashlib.sha256).hexdigest()
            for peer in list(self.peers):
                if self.peer_stop.is_set():
                    break
                req = urllib.request.Request(
                    peer + "/api/peer/heartbeat", data=body, method="POST",
                    headers={"Content-Type": "application/json",
                             "X-HOST-Signature": signature,
                             "User-Agent": "HOST-Approved-Peer/25"})
                try:
                    with urllib.request.urlopen(req, timeout=5) as response:
                        ok = 200 <= response.status < 300
                    with self.lock:
                        self.peer_status[peer] = {
                            "state": "CONNECTED" if ok else "REJECTED",
                            "last_seen": now(), "last_error": None if ok else "HTTP response rejected"}
                except (OSError, urllib.error.URLError, TimeoutError) as exc:
                    with self.lock:
                        self.peer_status[peer] = {
                            "state": "UNREACHABLE", "last_seen": self.peer_status[peer]["last_seen"],
                            "last_error": str(exc)[:160]}
            self.peer_stop.wait(PEER_INTERVAL)

    def receive_heartbeat(self, body, signature):
        if not self.token:
            return False
        expected = hmac.new(self.token.encode(), body, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected, signature or ""):
            self.event("PEER_REJECT", "Rejected heartbeat with invalid authentication.")
            return False
        try:
            payload = json.loads(body.decode("utf-8"))
            if not isinstance(payload, dict) or not isinstance(payload.get("host"), str):
                return False
        except (UnicodeDecodeError, json.JSONDecodeError):
            return False
        self.event("PEER_IN", "Authenticated status received from " + payload["host"][:80])
        return True

    def _monitor(self):
        self.event("BOOT", "HOST V25 local monitor started.")
        while not self.stop_event.is_set():
            disk = shutil.disk_usage(DATA_DIR)
            cpu, mem = cpu_percent(), memory_percent()
            free = round(100 * disk.free / disk.total, 1) if disk.total else 0
            warnings = []
            if free < 10:
                warnings.append("LOW_DISK_SPACE")
            if cpu is not None and cpu > 90:
                warnings.append("HIGH_CPU")
            if mem is not None and mem > 92:
                warnings.append("HIGH_MEMORY")
            sample = {
                "time": now(), "cpu_percent": cpu, "memory_percent": mem,
                "disk_free_percent": free, "disk_free_bytes": disk.free,
                "warnings": warnings, "uptime_seconds": int(time.time()-self.started)
            }
            with self.lock:
                self.cycle += 1
                sample["cycle"] = self.cycle
                self.sample = sample
                self.health = "ATTENTION" if warnings else "HEALTHY"
            if warnings:
                self.event("ALERT", ", ".join(warnings))
            elif self.cycle == 1 or self.cycle % 6 == 0:
                self.event("HEALTH", "Local resource thresholds normal.")
            self.advance_dimension()
            if time.time() - self.last_auto_backup >= self.auto_backup_seconds:
                try:
                    result = self.backup()
                    self.last_auto_backup = time.time()
                    self.event("AUTO_BACKUP", "Verified local backup created: " + result["file"])
                    self.prune_backups(keep=10)
                except OSError as exc:
                    self.event("BACKUP_ERROR", str(exc))
            self.save()
            self.stop_event.wait(self.interval)
        self.save()

    def save(self):
        with self.lock:
            data = {"version": VERSION, "cycle": self.cycle, "health": self.health,
                    "saved_at": now(), "events": list(self.events)[-100:]}
        tmp = STATE_FILE.with_suffix(".tmp")
        try:
            tmp.write_text(json.dumps(data, indent=2), encoding="utf-8")
            tmp.replace(STATE_FILE)
        except OSError as exc:
            logging.error("State save failed: %s", exc)

    def advance_dimension(self):
        """Grow a bounded virtual topology; does not contact or create real devices."""
        with self.lock:
            self.dimension_round += 1
            desired = min(12, 1 + self.dimension_round)
            while len(self.dimension_nodes) < desired:
                n = len(self.dimension_nodes)
                self.dimension_nodes.append({
                    "id": "SIM-NODE-{:02d}".format(n),
                    "kind": "VIRTUAL_SIMULATION",
                    "state": "SYNCHRONIZED"
                })

    def prune_backups(self, keep=10):
        files = sorted(self.backup_dir.glob("host_v25_*.py"),
                       key=lambda p: p.stat().st_mtime, reverse=True)
        for old in files[max(1, keep):]:
            try:
                old.unlink()
            except OSError:
                pass

    def backup(self):
        source = Path(__file__).resolve()
        target = self.backup_dir / ("host_v25_" + str(int(time.time())) + ".py")
        temporary = target.with_suffix(".tmp")
        shutil.copy2(source, temporary)
        digest = hashlib.sha256(temporary.read_bytes()).hexdigest()
        temporary.replace(target)
        verified = hashlib.sha256(target.read_bytes()).hexdigest()
        if not hmac.compare_digest(digest, verified):
            target.unlink(missing_ok=True)
            raise OSError("Backup integrity verification failed.")
        self.event("BACKUP", "Verified local backup sha256=" + digest[:16])
        return {"file": target.name, "sha256": digest, "verified": True}

    def status(self):
        with self.lock:
            running = bool(self.worker and self.worker.is_alive() and not self.stop_event.is_set())
            peer_running = bool(self.peer_worker and self.peer_worker.is_alive()
                                and not self.peer_stop.is_set())
            return {
                "organism": "HOST", "version": VERSION,
                "architecture": "LOCAL HOST + APPROVED PEERS + VIRTUAL DIMENSION SIMULATION",
                "hostname": socket.gethostname(), "platform": platform.platform(),
                "health": self.health, "cycle": self.cycle, "last_sample": self.sample,
                "running": running, "peer_coordination": "ACTIVE" if peer_running else "STANDBY",
                "peers": self.peer_status,
                "dimensional_simulation": {
                    "mode": "VIRTUAL_ONLY",
                    "round": self.dimension_round,
                    "node_count": len(self.dimension_nodes),
                    "nodes": list(self.dimension_nodes)
                },
                "engines": {
                    "telemetry": "ACTIVE" if running else "STANDBY",
                    "adaptive_sampling": "ACTIVE" if running else "STANDBY",
                    "event_memory": "ACTIVE", "persistent_storage": "ACTIVE",
                    "authenticated_peer_coordination": "ACTIVE" if peer_running else "STANDBY",
                    "verified_local_backup": "AUTO_EVERY_6_HOURS",
                    "virtual_dimensional_simulation": "ACTIVE",
                    "autonomous_propagation": "DISABLED"
                },
                "safety": {
                    "peer_discovery": False, "only_registered_peers": True,
                    "authenticated_heartbeats": True, "file_transfer": False,
                    "remote_installation": False, "autonomous_propagation": False,
                    "virtual_simulation_only": True,
                    "automatic_local_backup": True
                },
                "recent_events": list(self.events)[-30:]
            }


def make_handler(engine):
    class Handler(BaseHTTPRequestHandler):
        def _send(self, code, payload):
            raw = json.dumps(payload).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            if self.path == "/api/status":
                self._send(200, engine.status())
            elif self.path == "/":
                self._send(200, {"message": "HOST V25 dashboard API",
                                 "status_endpoint": "/api/status",
                                 "control_endpoint": "/api/control"})
            else:
                self._send(404, {"error": "not found"})

        def do_POST(self):
            if self.path == "/api/peer/heartbeat":
                length = int(self.headers.get("Content-Length", "0"))
                if length < 1 or length > MAX_BODY:
                    self._send(413, {"error": "invalid body size"})
                    return
                body = self.rfile.read(length)
                if not engine.receive_heartbeat(body, self.headers.get("X-HOST-Signature")):
                    self._send(401, {"error": "authentication failed"})
                else:
                    self._send(200, {"ok": True, "received_at": now()})
                return
            if self.path != "/api/control":
                self._send(404, {"error": "not found"})
                return
            # Control endpoint is loopback-only; remote peers cannot control this host.
            if self.client_address[0] not in ("127.0.0.1", "::1"):
                self._send(403, {"error": "local operator control only"})
                return
            try:
                length = min(int(self.headers.get("Content-Length", "0")), 2048)
                payload = json.loads(self.rfile.read(length) or b"{}")
                action = payload.get("action")
                if action == "activate":
                    result = engine.activate()
                elif action == "stop":
                    result = engine.deactivate()
                elif action == "backup":
                    result = engine.backup()
                elif action == "peer_start":
                    result = engine.start_peer_coordination()
                elif action == "peer_stop":
                    engine.stop_peer_coordination()
                    result = True
                else:
                    self._send(400, {"error": "unsupported action"})
                    return
                self._send(200, {"ok": True, "result": result, "status": engine.status()})
            except (ValueError, TypeError, json.JSONDecodeError) as exc:
                self._send(400, {"error": str(exc)})

        def log_message(self, fmt, *args):
            logging.info("HTTP %s - %s", self.client_address[0], fmt % args)

    return Handler


def main():
    parser = argparse.ArgumentParser(description="HOST V25 approved peer coordination")
    parser.add_argument("--host", default="127.0.0.1",
                        help="Bind address; keep 127.0.0.1 for local-only dashboard")
    parser.add_argument("--port", type=int, default=8443)
    parser.add_argument("--interval", type=int, default=10)
    parser.add_argument("--peer", action="append", default=[],
                        help="Explicit approved HTTPS peer base URL; repeat as needed")
    parser.add_argument("--no-auto-activate", action="store_true")
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("--port must be between 1 and 65535")
    token = os.environ.get("HOST_PEER_TOKEN", "")
    if args.peer and len(token) < 24:
        parser.error("Set HOST_PEER_TOKEN to a random secret of at least 24 characters before registering peers.")
    engine = Host(args.interval, args.peer, token)
    server = ThreadingHTTPServer((args.host, args.port), make_handler(engine))
    server.daemon_threads = True
    print("HOST V25 ready at http://{}:{}".format(args.host, args.port))
    print("Registered peers: {}".format(len(engine.peers)))
    print("Peer coordination: {}".format("configured" if engine.peers else "not configured"))
    print("Automatic local verified backups: every 6 hours (max 10 retained)")
    print("Dimensional spread: virtual simulation only")
    print("Unrestricted propagation / remote installation: DISABLED")
    if not args.no_auto_activate:
        engine.activate()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping HOST...")
    finally:
        engine.deactivate()
        server.server_close()


if __name__ == "__main__":
    main()

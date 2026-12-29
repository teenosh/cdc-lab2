"""One node: Part 1 (Lamport clocks) + reusable FIFO replication skeleton."""
import http.client
import json
import os
import queue
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]
RAW_PEERS = [p.strip() for p in os.environ.get("PEERS", "").split(",") if p.strip()]
PEERS = {p.rsplit(":", 1)[0]: p for p in RAW_PEERS}


def send_json(addr: str, path: str, payload: dict, timeout: float = 1.0) -> bool:
    host, port = addr.rsplit(":", 1)
    conn = None
    try:
        conn = http.client.HTTPConnection(host, int(port), timeout=timeout)
        data = json.dumps(payload).encode()
        conn.request(
            "POST",
            path,
            body=data,
            headers={"Content-Type": "application/json"},
        )
        resp = conn.getresponse()
        resp.read()
        return 200 <= resp.status < 300
    except (OSError, http.client.HTTPException):
        return False
    finally:
        if conn is not None:
            conn.close()

def vc_equal(a: dict, b: dict) -> bool:
    keys = a.keys() | b.keys()
    return all(a.get(k, 0) == b.get(k, 0) for k in keys)

def vc_happens_before(a: dict, b: dict) -> bool:
    keys = a.keys() | b.keys()
    return (
        all(a.get(k, 0) <= b.get(k, 0) for k in keys)
        and any(a.get(k, 0) < b.get(k, 0) for k in keys)
    )


class Node:
    def __init__(self, node_id: str, peers: dict[str, str]):
        self.node_id = node_id
        self.peers = peers
        self.lock = threading.RLock()

        # Part 1 & 2 & 3 state
        self.lamport = 0
        self.vc = {}
        self.delivered_counts = {}
        self.pending = []
        self.pending_ids = set()
        self.seq = 0
        self.log = []
        self.seen_ids = set()

        # Part 4 state
        self.kv = {}
        self.kv_max = {}

        # Part 6 state
        self.balance = 1000
        self.tx_seq = 0
        self.seen_tx_ids = set()
        self.snap_seq = 0
        self.snapshots = {}

        # По одной FIFO-очереди и одному фоновому воркеру на каждого пира
        self.outboxes = {pid: queue.Queue() for pid in peers}
        for pid, addr in peers.items():
            threading.Thread(
                target=self._worker,
                args=(addr, self.outboxes[pid]),
                daemon=True,
            ).start()

    def _worker(self, addr: str, q: queue.Queue):
        while True:
            path, payload = q.get()
            while not send_json(addr, path, payload):
                time.sleep(0.1)

    def _broadcast(self, path: str, payload: dict):
        # Вызывать под self.lock: queue.Queue без лимита не блокируется,
        # а порядок постановки в очередь строго совпадает с порядком событий.
        for q in self.outboxes.values():
            q.put((path, payload))

    def say(self, text: str) -> dict:
        with self.lock:
            self.lamport += 1
            self.vc[self.node_id] = self.vc.get(self.node_id, 0) + 1
            vc_copy = dict(self.vc)

            # Снимаем seen ДО добавления этого сообщения в свой лог
            seen_copy = dict(self.delivered_counts)
            self.delivered_counts[self.node_id] = self.delivered_counts.get(self.node_id, 0) + 1

            self.seq += 1
            msg = {
                "id": f"{self.node_id}-{self.seq}",
                "text": text,
                "from": self.node_id,
                "lamport": self.lamport,
                "vc": vc_copy,
                "seen": seen_copy,
            }
            self.log.append({
                "text": msg["text"],
                "from": msg["from"],
                "lamport": msg["lamport"],
                "vc": dict(vc_copy),
            })
            self.seen_ids.add(msg["id"])
            self._broadcast("/internal/chat", msg)
            return {"ok": True, "lamport": msg["lamport"], "vc": dict(vc_copy)}

    def receive_chat(self, msg: dict) -> dict:
        with self.lock:
            msg_id = msg["id"]
            if msg_id in self.seen_ids or msg_id in self.pending_ids:
                return {"ok": True, "duplicate": True}

            if not self._can_deliver(msg["seen"]):
                self.pending.append(msg)
                self.pending_ids.add(msg_id)
                return {"ok": True, "pending": True}

            self._apply_incoming(msg)

            progressed = True
            while progressed:
                progressed = False
                still_waiting = []
                for m in self.pending:
                    if self._can_deliver(m["seen"]):
                        self.pending_ids.discard(m["id"])
                        self._apply_incoming(m)
                        progressed = True
                    else:
                        still_waiting.append(m)
                self.pending = still_waiting

            return {"ok": True}

    def get_log(self) -> dict:
        with self.lock:
            return {"messages": list(self.log)}

    def _can_deliver(self, msg_seen: dict) -> bool:
        return all(self.delivered_counts.get(k, 0) >= v for k, v in msg_seen.items())

    def _apply_incoming(self, msg: dict):
        self.seen_ids.add(msg["id"])
        self.lamport = max(self.lamport, msg["lamport"]) + 1

        incoming_vc = msg["vc"]
        for k, v in incoming_vc.items():
            if v > self.vc.get(k, 0):
                self.vc[k] = v
        self.vc[self.node_id] = self.vc.get(self.node_id, 0) + 1

        sender = msg["from"]
        self.delivered_counts[sender] = self.delivered_counts.get(sender, 0) + 1
        self.log.append({
            "text": msg["text"],
            "from": sender,
            "lamport": msg["lamport"],
            "vc": dict(incoming_vc),
        })

    def _merge_kv(self, key: str, value, incoming_vc: dict):
        versions = self.kv.setdefault(key, [])
        for existing in versions:
            ex_vc = existing["vc"]
            if vc_equal(ex_vc, incoming_vc) or vc_happens_before(incoming_vc, ex_vc):
                return  # дубль или более старая версия

        # Выкидываем все версии, которые строго предшествуют входящей
        versions[:] = [
            existing for existing in versions
            if not vc_happens_before(existing["vc"], incoming_vc)
        ]
        versions.append({"value": value, "vc": dict(incoming_vc)})

        if self.node_id in incoming_vc:
            self.kv_max[key] = max(self.kv_max.get(key, 0), incoming_vc[self.node_id])

    def put_kv(self, key: str, value, context: dict | None) -> dict:
        with self.lock:
            new_vc = {k: v for k, v in (context or {}).items() if v > 0}
            next_counter = max(new_vc.get(self.node_id, 0), self.kv_max.get(key, 0)) + 1
            new_vc[self.node_id] = next_counter
            self.kv_max[key] = next_counter

            self._merge_kv(key, value, new_vc)
            self._broadcast("/internal/kv", {
                "key": key,
                "value": value,
                "vc": dict(new_vc),
            })
            return {"ok": True, "vc": dict(new_vc)}

    def receive_kv(self, payload: dict) -> dict:
        with self.lock:
            self._merge_kv(payload["key"], payload["value"], payload["vc"])
            return {"ok": True}

    def get_kv(self, key: str) -> dict:
        with self.lock:
            return {
                "versions": [
                    {"value": item["value"], "vc": dict(item["vc"])}
                    for item in self.kv.get(key, [])
                ]
            }

    def get_balance(self) -> dict:
        with self.lock:
            return {"balance": self.balance}

    def transfer(self, to: str, amount) -> dict | None:
        with self.lock:
            if to == self.node_id:
                return {"ok": True, "balance": self.balance}
            if to not in self.outboxes:
                return None

            self.balance -= amount
            self.tx_seq += 1
            tx = {
                "id": f"{self.node_id}-tx-{self.tx_seq}",
                "from": self.node_id,
                "amount": amount,
            }
            self.outboxes[to].put(("/internal/transfer", tx))
            return {"ok": True, "balance": self.balance}

    def receive_transfer(self, tx: dict) -> dict:
        with self.lock:
            tx_id = tx["id"]
            if tx_id in self.seen_tx_ids:
                return {"ok": True, "duplicate": True}

            self.seen_tx_ids.add(tx_id)
            sender = tx["from"]
            amount = tx["amount"]
            self.balance += amount

            for snap in self.snapshots.values():
                if snap["recording"].get(sender):
                    snap["in_flight"][sender].append(amount)

            return {"ok": True}

    def _start_snapshot_locked(self, snap_id: str, marker_from: str | None):
        recording = {pid: (pid != marker_from) for pid in self.peers}
        self.snapshots[snap_id] = {
            "balance": self.balance,
            "in_flight": {pid: [] for pid in self.peers},
            "recording": recording,
            "done": not any(recording.values()),
        }
        self._broadcast("/internal/marker", {
            "id": snap_id,
            "from": self.node_id,
        })

    def start_snapshot(self) -> dict:
        with self.lock:
            self.snap_seq += 1
            snap_id = f"{self.node_id}-snap-{self.snap_seq}"
            self._start_snapshot_locked(snap_id, marker_from=None)
            return {"id": snap_id}

    def receive_marker(self, marker: dict) -> dict:
        with self.lock:
            snap_id = marker["id"]
            sender = marker["from"]

            if snap_id not in self.snapshots:
                self._start_snapshot_locked(snap_id, marker_from=sender)
            else:
                snap = self.snapshots[snap_id]
                snap["recording"][sender] = False
                snap["done"] = not any(snap["recording"].values())

            return {"ok": True}

    def get_snapshot(self, snap_id: str) -> dict | None:
        with self.lock:
            snap = self.snapshots.get(snap_id)
            if snap is None:
                return None
            return {
                "done": snap["done"],
                "balance": snap["balance"],
                "in_flight": {k: list(v) for k, v in snap["in_flight"].items()},
            }


node = Node(NODE_ID, PEERS)


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if path == "/log":
            return self.reply(200, node.get_log())
        if path.startswith("/kv/"):
            key = unquote(path[4:])
            return self.reply(200, node.get_kv(key))
        if path == "/balance":
            return self.reply(200, node.get_balance())
        if path.startswith("/snapshot/"):
            snap_id = unquote(path[len("/snapshot/"):])
            snap = node.get_snapshot(snap_id)
            if snap is None:
                return self.reply(404, {"error": "snapshot not found"})
            return self.reply(200, snap)
        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        path = self.path.split("?", 1)[0]
        if path == "/say":
            data = self.body()
            return self.reply(200, node.say(data["text"]))
        if path == "/internal/chat":
            return self.reply(200, node.receive_chat(self.body()))
        if path == "/internal/kv":
            return self.reply(200, node.receive_kv(self.body()))
        if path == "/transfer":
            data = self.body()
            res = node.transfer(data["to"], data["amount"])
            if res is None:
                return self.reply(400, {"error": "unknown peer"})
            return self.reply(200, res)
        if path == "/snapshot":
            return self.reply(200, node.start_snapshot())
        if path == "/internal/transfer":
            return self.reply(200, node.receive_transfer(self.body()))
        if path == "/internal/marker":
            return self.reply(200, node.receive_marker(self.body()))
        self.reply(404, {"error": "not implemented"})
    def do_PUT(self):
        path = self.path.split("?", 1)[0]
        if path.startswith("/kv/"):
            key = unquote(path[4:])
            data = self.body()
            return self.reply(200, node.put_kv(key, data["value"], data.get("context")))
        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


server = ThreadingHTTPServer(("0.0.0.0", 8000), Handler)
server.daemon_threads = True
server.serve_forever()
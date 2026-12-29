"""One node: Part 1 (Lamport clocks) + reusable FIFO replication skeleton."""
import http.client
import json
import os
import queue
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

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


class Node:
    def __init__(self, node_id: str, peers: dict[str, str]):
        self.node_id = node_id
        self.peers = peers
        self.lock = threading.RLock()

        # Part 1 & 2 state
        self.lamport = 0
        self.vc = {}
        self.seq = 0
        self.log = []
        self.seen_ids = set()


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

            self.seq += 1
            msg = {
                "id": f"{self.node_id}-{self.seq}",
                "text": text,
                "from": self.node_id,
                "lamport": self.lamport,
                "vc": vc_copy
            }
            self.log.append({
                "text": msg["text"],
                "from": msg["from"],
                "lamport": msg["lamport"],
                "vc": dict(vc_copy)
            })
            self.seen_ids.add(msg["id"])
            self._broadcast("/internal/chat", msg)
            return {"ok": True, "lamport": msg["lamport"], "vc": dict(vc_copy)}

    def receive_chat(self, msg: dict) -> dict:
        with self.lock:
            msg_id = msg["id"]
            if msg_id in self.seen_ids:
                return {"ok": True, "duplicate": True}

            self.seen_ids.add(msg_id)
            self.lamport = max(self.lamport, msg["lamport"]) + 1

            incoming_vc = msg["vc"]
            for k, v in incoming_vc.items():
                if v > self.vc.get(k, 0):
                    self.vc[k] = v
            self.vc[self.node_id] = self.vc.get(self.node_id, 0) + 1

            self.log.append({
                "text": msg["text"],
                "from": msg["from"],
                "lamport": msg["lamport"],
                "vc": dict(incoming_vc)
            })
            return {"ok": True}

    def get_log(self) -> dict:
        with self.lock:
            return {"messages": list(self.log)}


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
        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        path = self.path.split("?", 1)[0]
        if path == "/say":
            data = self.body()
            return self.reply(200, node.say(data["text"]))
        if path == "/internal/chat":
            return self.reply(200, node.receive_chat(self.body()))
        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


server = ThreadingHTTPServer(("0.0.0.0", 8000), Handler)
server.daemon_threads = True
server.serve_forever()
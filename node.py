"""Lab 2: reliable messaging and logical clocks."""
import json
import os
import queue
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]
PEERS = {p.split(":", 1)[0]: p for p in os.environ["PEERS"].split(",") if p}


class Node:
    def __init__(self):
        self.lock = threading.RLock()
        self.lamport = 0
        self.messages = []
        self.vc = {}
        self.seen = {}
        self.pending = []
        self.store = {}
        self.write_counts = {}
        self.balance = 1000
        self.snapshots = {}
        self.outbox = {peer: queue.Queue() for peer in PEERS}
        self.sent = {peer: 0 for peer in PEERS}
        self.received = {peer: 0 for peer in PEERS}
        for peer in PEERS:
            threading.Thread(target=self.sender, args=(peer,), daemon=True).start()

    # One FIFO queue per destination. All callers hold the state lock.
    def send(self, peer, kind, payload):
        self.sent[peer] += 1
        self.outbox[peer].put({"source": NODE_ID, "seq": self.sent[peer],
                              "kind": kind, "payload": payload})

    def broadcast(self, kind, payload):
        for peer in PEERS:
            self.send(peer, kind, payload)

    def sender(self, peer):
        while True:
            item = self.outbox[peer].get()
            data = json.dumps(item).encode()
            while True:
                try:
                    request = urllib.request.Request(
                        f"http://{PEERS[peer]}/internal", data=data,
                        headers={"Content-Type": "application/json"}, method="POST")
                    with urllib.request.urlopen(request, timeout=1) as response:
                        if response.status == 200:
                            response.read()
                            break
                except (OSError, ValueError):
                    pass
                time.sleep(0.15)
            self.outbox[peer].task_done()

    def receive(self, item):
        with self.lock:
            source, seq = item["source"], item["seq"]
            if source not in self.received:
                return 400
            if seq <= self.received[source]:
                return 200  # Retry of an item already processed.
            if seq != self.received[source] + 1:
                return 409
            kind, payload = item["kind"], item["payload"]
            if kind == "chat":
                self.pending.append(payload)
                self.deliver_ready()
            elif kind == "version":
                self.add_version(payload["key"], payload["version"])
            elif kind == "money":
                amount = payload["amount"]
                for snapshot in self.snapshots.values():
                    if source in snapshot["open"]:
                        snapshot["in_flight"][source].append(amount)
                self.balance += amount
            elif kind == "marker":
                self.record_snapshot(payload["id"], source)
            else:
                return 400
            self.received[source] = seq
            return 200

    def say(self, text):
        with self.lock:
            self.lamport += 1
            self.vc[NODE_ID] = self.vc.get(NODE_ID, 0) + 1
            message = {"text": text, "from": NODE_ID, "lamport": self.lamport, "vc": self.vc.copy()}
            dependencies = self.seen.copy()
            self.messages.append(message)
            self.seen[NODE_ID] = self.seen.get(NODE_ID, 0) + 1
            self.broadcast("chat", {"message": message, "seen": dependencies})
            self.deliver_ready()
            return {"ok": True}

    def deliver(self, message):
        self.lamport = max(self.lamport, message["lamport"]) + 1
        for peer, count in message["vc"].items():
            self.vc[peer] = max(self.vc.get(peer, 0), count)
        self.vc[NODE_ID] = self.vc.get(NODE_ID, 0) + 1
        self.messages.append(message)
        source = message["from"]
        self.seen[source] = self.seen.get(source, 0) + 1

    # Show messages only after all their causal dependencies have arrived.
    def deliver_ready(self):
        while True:
            for i, item in enumerate(self.pending):
                if all(self.seen.get(peer, 0) >= count
                       for peer, count in item["seen"].items()):
                    self.pending.pop(i)
                    self.deliver(item["message"])
                    break
            else:
                return

    # Vector clocks for the store count writes, not chat events.
    @staticmethod
    def clock_le(a, b):
        return all(count <= b.get(peer, 0) for peer, count in a.items())

    def add_version(self, key, version):
        versions = self.store.get(key, [])
        vc = version["vc"]
        if any(self.clock_le(vc, old["vc"]) for old in versions):
            return
        self.store[key] = [old for old in versions
                           if not self.clock_le(old["vc"], vc)] + [version]

    def put(self, key, value, context):
        with self.lock:
            vc = dict(context)
            count = max(self.write_counts.get(key, 0), vc.get(NODE_ID, 0)) + 1
            self.write_counts[key] = count
            vc[NODE_ID] = count
            version = {"value": value, "vc": vc}
            self.add_version(key, version)
            self.broadcast("version", {"key": key, "version": version})
            return {"ok": True}

    # FIFO channels ensure that a marker separates pre- and post-snapshot money.
    def record_snapshot(self, sid, source=None):
        if sid not in self.snapshots:
            self.snapshots[sid] = {
                "balance": self.balance,
                "in_flight": {peer: [] for peer in PEERS},
                "open": set(PEERS),
            }
            self.broadcast("marker", {"id": sid})
        if source is not None:
            self.snapshots[sid]["open"].discard(source)

    def start_snapshot(self):
        with self.lock:
            sid = uuid.uuid4().hex
            self.record_snapshot(sid)
            return {"id": sid}

    def transfer(self, target, amount):
        with self.lock:
            if (target not in PEERS or type(amount) is not int
                    or amount <= 0 or amount > self.balance):
                return 400, {"error": "invalid transfer"}
            self.balance -= amount
            self.send(target, "money", {"amount": amount})
            return 200, {"ok": True}


node = Node()


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        with node.lock:
            if self.path == "/health":
                return self.reply(200, {"node": NODE_ID})
            if self.path == "/log":
                return self.reply(200, {"messages": node.messages})
            if self.path.startswith("/kv/"):
                key = unquote(self.path[4:])
                return self.reply(200, {"versions": node.store.get(key, [])})
            if self.path == "/balance":
                return self.reply(200, {"balance": node.balance})
            if self.path.startswith("/snapshot/"):
                sid = self.path.split("/", 2)[2]
                snapshot = node.snapshots.get(sid)
                if snapshot is not None:
                    return self.reply(200, {"done": not snapshot["open"],
                                            "balance": snapshot["balance"],
                                            "in_flight": snapshot["in_flight"]})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        try:
            body = self.body()
            if self.path == "/say":
                return self.reply(200, node.say(body["text"]))
            if self.path == "/internal":
                status = node.receive(body)
                return self.reply(status, {"ok": status == 200})
            if self.path == "/transfer":
                status, result = node.transfer(body["to"], body["amount"])
                return self.reply(status, result)
            if self.path == "/snapshot":
                return self.reply(200, node.start_snapshot())
        except (KeyError, TypeError, ValueError):
            return self.reply(400, {"error": "invalid request"})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            try:
                body = self.body()
                key = unquote(self.path[4:])
                return self.reply(200, node.put(key, body["value"], body.get("context", {})))
            except (KeyError, TypeError, ValueError):
                return self.reply(400, {"error": "invalid request"})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()

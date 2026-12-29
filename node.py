import json
import os
import threading
import time
import urllib.error
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlparse

NODE_ID = os.environ["NODE_ID"]
PEERS_RAW = [p.strip() for p in os.environ.get("PEERS", "").split(",") if p.strip()]
# Сопоставление "node-b" -> "node-b:8000"
PEERS = {p.split(":")[0]: p for p in PEERS_RAW}
HTTP_TIMEOUT = 0.5
RETRY_SLEEP = 0.15


def send_json_post(addr: str, path: str, payload: dict) -> bool:
    """Отправляет JSON POST пиру. Возвращает True только при HTTP 200."""
    url = f"http://{addr}{path}"
    data = json.dumps(payload).encode()
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as resp:
            return resp.status == 200
    except (urllib.error.URLError, TimeoutError, OSError):
        return False


class ReliableQueue:
    """FIFO-очередь отправки одному пиру: следующий элемент уходит только после HTTP 200."""

    def __init__(self, addr: str):
        self.addr = addr
        self._cond = threading.Condition()
        self._items: list[tuple[str, dict]] = []
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def push(self, path: str, payload: dict) -> None:
        with self._cond:
            self._items.append((path, payload))
            self._cond.notify()

    def _run(self) -> None:
        while True:
            with self._cond:
                while not self._items:
                    self._cond.wait()
                path, payload = self._items[0]

            if send_json_post(self.addr, path, payload):
                with self._cond:
                    self._items.pop(0)
            else:
                time.sleep(RETRY_SLEEP)


# ---------- Вспомогательные функции для векторных часов ----------

def norm_vc(v: dict) -> dict:
    return {k: int(val) for k, val in v.items() if val}


def vc_le(a: dict, b: dict) -> bool:
    return all(a.get(k, 0) <= b.get(k, 0) for k in a)


def vc_lt(a: dict, b: dict) -> bool:
    return vc_le(a, b) and a != b


# ---------- Состояние узла ----------

# Parts 1-3: чат, часы Лампорта, векторные часы, причинный порядок
chat_lock = threading.Lock()
lamport = 0
vc: dict[str, int] = {}
chat_seq = 0
chat_log: list[dict] = []
chat_seen_ids: set[str] = set()
chat_delivered_count: dict[str, int] = {}
chat_buffer: list[dict] = []

# Part 4: реплицированное KV-хранилище с версиями
kv_lock = threading.Lock()
kv_store: dict[str, list[dict]] = {}
kv_counters: dict[str, int] = {}

# Part 6: баланс, переводы и Chandy-Lamport snapshot
bank_lock = threading.Lock()
balance = 1000
chan_seq: dict[str, int] = {peer_id: 0 for peer_id in PEERS}
chan_recv_seq: dict[str, int] = {peer_id: 0 for peer_id in PEERS}
snapshots: dict[str, dict] = {}

# Очереди для каждого пира
repl_queues = {peer_id: ReliableQueue(addr) for peer_id, addr in PEERS.items()}
chan_queues = {peer_id: ReliableQueue(addr) for peer_id, addr in PEERS.items()}


# ---------- Логика чата (Parts 1-3) ----------

def _drain_chat_buffer() -> None:
    """Доставляет сообщения из буфера, если выполнены причинные зависимости. Вызывать под chat_lock."""
    global lamport
    changed = True
    while changed:
        changed = False
        for m in list(chat_buffer):
            sender = m["from"]
            seq = m["seq"]
            seen = m.get("seen", {})
            ready = (
                chat_delivered_count.get(sender, 0) + 1 == seq
                and all(chat_delivered_count.get(k, 0) >= v for k, v in seen.items())
            )
            if ready:
                chat_buffer.remove(m)
                chat_seen_ids.add(m["id"])
                chat_delivered_count[sender] = chat_delivered_count.get(sender, 0) + 1
                lamport = max(lamport, m["lamport"]) + 1
                for k, v in m["vc"].items():
                    vc[k] = max(vc.get(k, 0), v)
                vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
                chat_log.append(m)
                changed = True


def handle_say(text: str) -> dict:
    global lamport, chat_seq
    with chat_lock:
        chat_seq += 1
        lamport += 1
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
        msg = {
            "id": f"{NODE_ID}:{chat_seq}",
            "from": NODE_ID,
            "seq": chat_seq,
            "text": text,
            "lamport": lamport,
            "vc": dict(vc),
            "seen": dict(chat_delivered_count),
        }
        chat_log.append(msg)
        chat_seen_ids.add(msg["id"])
        chat_delivered_count[NODE_ID] = chat_delivered_count.get(NODE_ID, 0) + 1

    for q in repl_queues.values():
        q.push("/internal/chat", msg)

    return {"ok": True, "lamport": msg["lamport"], "vc": msg["vc"]}


def handle_internal_chat(msg: dict) -> None:
    with chat_lock:
        if msg["id"] in chat_seen_ids:
            return
        if any(m["id"] == msg["id"] for m in chat_buffer):
            return
        chat_buffer.append(msg)
        _drain_chat_buffer()


# ---------- Логика KV-хранилища (Part 4) ----------

def _kv_merge(key: str, value: str, new_vc: dict) -> None:
    """Слияние версии ключа. Вызывать под kv_lock."""
    nvc = norm_vc(new_vc)
    versions = kv_store.setdefault(key, [])
    # Игнорируем дубликат или запоздавшую более старую версию
    for existing in versions:
        if vc_le(nvc, existing["vc"]):
            return
    # Удаляем все строго более старые версии, конкурентные оставляем
    kept = [e for e in versions if not vc_lt(e["vc"], nvc)]
    kept.append({"value": value, "vc": nvc})
    kv_store[key] = kept


def handle_kv_put(key: str, value: str, context: dict | None) -> dict:
    with kv_lock:
        ctx = norm_vc(context or {})
        new_vc = dict(ctx)
        next_c = max(kv_counters.get(key, 0), new_vc.get(NODE_ID, 0)) + 1
        kv_counters[key] = next_c
        new_vc[NODE_ID] = next_c
        _kv_merge(key, value, new_vc)

    payload = {"key": key, "value": value, "vc": new_vc}
    for q in repl_queues.values():
        q.push("/internal/kv", payload)

    return {"ok": True, "vc": new_vc}


def handle_internal_kv(payload: dict) -> None:
    key = payload["key"]
    value = payload["value"]
    new_vc = norm_vc(payload["vc"])
    with kv_lock:
        if NODE_ID in new_vc:
            kv_counters[key] = max(kv_counters.get(key, 0), new_vc[NODE_ID])
        _kv_merge(key, value, new_vc)


# ---------- Логика переводов и Chandy-Lamport snapshot (Part 6) ----------

def _start_snapshot_locked(sid: str) -> None:
    """Начинает локальный снапшот и ставит маркеры в FIFO-очереди всех пиров. Вызывать под bank_lock."""
    if sid in snapshots:
        return
    snapshots[sid] = {
        "balance": balance,
        "closed": set(),
        "in_flight": {peer_id: [] for peer_id in PEERS},
        "done": len(PEERS) == 0,
    }
    for peer_id, q in chan_queues.items():
        chan_seq[peer_id] += 1
        q.push(
            "/internal/marker",
            {"id": sid, "from": NODE_ID, "seq": chan_seq[peer_id]},
        )


def handle_transfer(to: str, amount: int) -> dict:
    if to == NODE_ID:
        return {"ok": True}
    if to not in chan_queues:
        return {"error": f"unknown peer {to}"}
    if amount <= 0:
        return {"error": "amount must be positive"}
    with bank_lock:
        global balance
        balance -= amount
        chan_seq[to] += 1
        chan_queues[to].push(
            "/internal/transfer",
            {"from": NODE_ID, "seq": chan_seq[to], "amount": amount},
        )
    return {"ok": True}


def handle_internal_transfer(payload: dict) -> None:
    sender = payload["from"]
    seq = payload["seq"]
    amount = int(payload["amount"])
    with bank_lock:
        global balance
        # Игнорируем повторную доставку после таймаута
        if seq <= chan_recv_seq.get(sender, 0):
            return
        chan_recv_seq[sender] = seq
        balance += amount
        for snap in snapshots.values():
            if not snap["done"] and sender not in snap["closed"]:
                snap["in_flight"][sender].append(amount)


def handle_snapshot_start(sid: str) -> dict:
    with bank_lock:
        _start_snapshot_locked(sid)
    return {"id": sid}


def handle_internal_marker(payload: dict) -> None:
    sender = payload["from"]
    seq = payload["seq"]
    sid = payload["id"]
    with bank_lock:
        if seq <= chan_recv_seq.get(sender, 0):
            return
        chan_recv_seq[sender] = seq
        if sid not in snapshots:
            _start_snapshot_locked(sid)
        snap = snapshots[sid]
        snap["closed"].add(sender)
        if len(snap["closed"]) >= len(PEERS):
            snap["done"] = True


# ---------- HTTP-сервер ----------

class Handler(BaseHTTPRequestHandler):
    def send_json(self, code: int, obj: dict) -> None:
        data = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def read_json(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if length == 0:
            return {}
        return json.loads(self.rfile.read(length))

    def log_message(self, *args) -> None:
        pass

    def do_GET(self) -> None:
        path = urlparse(self.path).path

        if path == "/health":
            return self.send_json(200, {"node": NODE_ID})

        if path == "/log":
            with chat_lock:
                messages = [
                    {
                        "text": m["text"],
                        "from": m["from"],
                        "lamport": m["lamport"],
                        "vc": dict(m["vc"]),
                    }
                    for m in chat_log
                ]
            return self.send_json(200, {"messages": messages})

        if path.startswith("/kv/"):
            key = unquote(path[len("/kv/"):])
            with kv_lock:
                versions = [
                    {"value": e["value"], "vc": dict(e["vc"])}
                    for e in kv_store.get(key, [])
                ]
            return self.send_json(200, {"versions": versions})

        if path == "/balance":
            with bank_lock:
                bal = balance
            return self.send_json(200, {"balance": bal})

        if path.startswith("/snapshot/"):
            sid = unquote(path[len("/snapshot/"):])
            with bank_lock:
                snap = snapshots.get(sid)
                if snap is None:
                    return self.send_json(404, {"error": "unknown snapshot"})
                resp = {
                    "done": snap["done"],
                    "balance": snap["balance"],
                    "in_flight": {k: list(v) for k, v in snap["in_flight"].items()},
                }
            return self.send_json(200, resp)

        return self.send_json(404, {"error": "not implemented"})

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        body = self.read_json()

        if path == "/say":
            return self.send_json(200, handle_say(body["text"]))

        if path == "/internal/chat":
            handle_internal_chat(body)
            return self.send_json(200, {"ok": True})

        if path == "/internal/kv":
            handle_internal_kv(body)
            return self.send_json(200, {"ok": True})

        if path == "/transfer":
            res = handle_transfer(body["to"], int(body["amount"]))
            code = 200 if "ok" in res else 400
            return self.send_json(code, res)

        if path == "/internal/transfer":
            handle_internal_transfer(body)
            return self.send_json(200, {"ok": True})

        if path == "/snapshot":
            sid = body.get("id") or str(uuid.uuid4())
            return self.send_json(200, handle_snapshot_start(sid))

        if path == "/internal/marker":
            handle_internal_marker(body)
            return self.send_json(200, {"ok": True})

        return self.send_json(404, {"error": "not implemented"})

    def do_PUT(self) -> None:
        path = urlparse(self.path).path
        if path.startswith("/kv/"):
            key = unquote(path[len("/kv/"):])
            body = self.read_json()
            return self.send_json(200, handle_kv_put(key, body["value"], body.get("context")))

        return self.send_json(404, {"error": "not implemented"})


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", 8000), Handler)
    server.serve_forever()

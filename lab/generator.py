"""
WHATWECHAT — генератор нагрузки (v2).

Пара «отправитель — получатель» с той же логикой надёжности, что и
браузерный клиент (server/static/index.html):
- retry по таймауту ack: нет подтверждения за 3 с — повтор с ТЕМ ЖЕ
  message_id (дубликат на сервере отсечёт ON CONFLICT DO NOTHING);
- heartbeat каждые 15 с: водяная метка known_ts + оконный счётчик;
- обработка sync / idlist / fetch / win — догрузка пропущенного.

Метрики по файлу событий считает lab/metrics.py.

Запуск с хоста (нужен Python + websockets):
    python lab/generator.py --messages 100 --rate 10 --out lab/run.jsonl

Запуск в контейнере (Python на хосте не нужен):
    docker cp lab/generator.py whatwechat-chat1-1:/tmp/
    docker exec whatwechat-chat1-1 python /tmp/generator.py \
        --api http://nginx --messages 100 --rate 10 --out /tmp/run.jsonl

Отдельный эксперимент идемпотентности (в T8 НЕ входит, по умолчанию
выключен, чтобы не портить картину прогона):
    --idempotency-probe — после серии повторно отправить 5 уже
    подтверждённых message_id; в полном режиме получатель не увидит
    дубликатов, в «наивном» (NAIVE=1) — увидит.
"""
import argparse
import asyncio
import json
import time
import uuid
import urllib.request

ACK_TIMEOUT = 3.0   # как ACK_TIMEOUT_MS у браузерного клиента
HEARTBEAT = 15.0    # как HEARTBEAT_MS у браузерного клиента


def login(base: str, name: str) -> dict:
    req = urllib.request.Request(
        base + "/login", data=json.dumps({"name": name}).encode(),
        headers={"Content-Type": "application/json"})
    return json.loads(urllib.request.urlopen(req).read())


class Client:
    """Состояние и поведение одного клиента — зеркало логики index.html."""

    def __init__(self, ws, log, who):
        self.ws = ws
        self.log = lambda event, mid=None, ts=None: log(who, event, mid, ts)
        self.who = who
        self.known = {}      # chat_id -> водяная метка (максимум из увиденного)
        self.seen = {}       # chat_id -> {message_id: lamport_ts}
        self.win_min = {}    # chat_id -> нижняя граница окна сверки (из win)
        self.pending = {}    # message_id -> {"data": dict, "t": время последней отправки}
        self.own = set()     # свои message_id: эхо от сервера — не «доставка»

    # ---- состояние ----

    def note_seen(self, m):
        self.seen.setdefault(m["chat_id"], {})[m["message_id"]] = m["lamport_ts"]
        self.known[m["chat_id"]] = max(
            self.known.get(m["chat_id"], 0), m["lamport_ts"])

    def window_counts(self) -> dict:
        """Оконный счётчик как у клиента: сколько известных сообщений
        внутри окна сверки (ts >= win_min), и граница, по которой считали."""
        counts = {}
        for cid, ids in self.seen.items():
            wm = self.win_min.get(cid, 0)
            counts[str(cid)] = [sum(1 for ts in ids.values() if ts >= wm), wm]
        return counts

    # ---- фоновые задачи ----

    async def heartbeat_loop(self):
        """Периодическая сверка: водяная метка + оконный счётчик."""
        while True:
            await self.send({"type": "heartbeat",
                             "known": {str(k): v for k, v in self.known.items()},
                             "counts": self.window_counts()})
            await asyncio.sleep(HEARTBEAT)

    async def retry_loop(self):
        """Нет ack за 3 с — повтор с ТЕМ ЖЕ message_id."""
        while True:
            await asyncio.sleep(0.5)
            now = time.monotonic()
            for mid, p in list(self.pending.items()):
                if now - p["t"] >= ACK_TIMEOUT:
                    p["t"] = now
                    self.log("retry", mid)
                    await self.send(p["data"])

    # ---- приём ----

    async def send(self, data: dict):
        await self.ws.send(json.dumps(data))

    def on_ack(self, data):
        mid = data["message_id"]
        self.log("ack", mid, data.get("lamport_ts"))
        p = self.pending.pop(mid, None)
        if p is not None:
            # своё подтверждённое сообщение — тоже часть окна сверки
            self.note_seen({"chat_id": p["data"]["chat_id"],
                            "message_id": mid,
                            "lamport_ts": data.get("lamport_ts", 0)})

    def on_message(self, m):
        mid = m["message_id"]
        if mid in self.own:
            # эхо своего сообщения (сервер рассылает всем участникам чата):
            # учитываем в окне сверки, но доставкой получателю не считаем
            self.note_seen(m)
            return
        # дубликат или первое получение — решение метрике (recv повторно =
        # дубликат у получателя), состояние обновляем идемпотентно
        self.log("recv", mid, m["lamport_ts"])
        self.note_seen(m)

    def on_idlist(self, data):
        cid = data["chat_id"]
        have = self.seen.get(cid, {})
        missing = [i for i in data["ids"] if i not in have]
        self.log("idlist", None)
        if missing:
            return {"type": "fetch", "chat_id": cid, "ids": missing[:500]}
        return None

    def on_win(self, data):
        for cid, w in data["win"].items():
            self.win_min[int(cid)] = w[0]

    async def pump(self):
        """Читаем кадры и разбираем по типам — как onmessage у клиента."""
        async for raw in self.ws:
            data = json.loads(raw)
            t = data.get("type")
            if t == "ack":
                self.on_ack(data)
            elif t == "message":
                self.on_message(data["message"])
            elif t == "sync":
                for m in data["messages"]:
                    self.on_message(m)
            elif t == "idlist":
                req = self.on_idlist(data)
                if req:
                    self.log("fetch", None)
                    await self.send(req)
            elif t == "win":
                self.on_win(data)


async def run(args):
    import websockets

    base = args.api.rstrip("/")
    wsbase = base.replace("http", "ws")
    a = login(base, "Генератор-A")
    b = login(base, "Генератор-Б")

    events = []

    def log(who, event, mid=None, ts=None):
        events.append({"who": who, "event": event, "message_id": mid,
                       "t": int(time.time() * 1000), "lamport_ts": ts})

    async with websockets.connect(f"{wsbase}/ws?user_id={a['user_id']}") as wa, \
               websockets.connect(f"{wsbase}/ws?user_id={b['user_id']}") as wb:
        ca, cb = Client(wa, log, "A"), Client(wb, log, "Б")
        tasks = [
            asyncio.create_task(ca.pump()),
            asyncio.create_task(cb.pump()),
            asyncio.create_task(ca.heartbeat_loop()),
            asyncio.create_task(cb.heartbeat_loop()),
            asyncio.create_task(ca.retry_loop()),
        ]
        try:
            await asyncio.sleep(1)  # начальная сверка — догружаем историю

            interval = 1.0 / args.rate
            ids = []
            for i in range(args.messages):
                mid = str(uuid.uuid4())
                data = {"type": "send", "message_id": mid, "chat_id": 1,
                        "text": f"load #{i} {'x' * 20}"}
                ca.pending[mid] = {"data": data, "t": time.monotonic()}
                ca.own.add(mid)
                ids.append(mid)
                log("A", "send", mid)
                await ca.send(data)
                await asyncio.sleep(interval)

            await asyncio.sleep(args.tail)  # retry и сверка довозят хвост

            if args.idempotency_probe:
                # отдельный эксперимент идемпотентности: повторная отправка
                # 5 уже подтверждённых message_id. В полном режиме сервер
                # отвечает ack с исходной меткой и НЕ рассылает дубликат;
                # в «наивном» — получатель увидит сообщения повторно.
                for mid in ids[:5]:
                    if mid in ca.pending:
                        continue
                    ca.own.add(mid)
                    log("A", "probe", mid)
                    await ca.send({"type": "send", "message_id": mid,
                                   "chat_id": 1, "text": "dup probe"})
                    await asyncio.sleep(0.2)
                await asyncio.sleep(2)
        finally:
            for t in tasks:
                t.cancel()

    with open(args.out, "w", encoding="utf-8") as f:
        for e in events:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")
    print(f"записано {len(events)} событий в {args.out}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--api", default="http://localhost")
    ap.add_argument("--messages", type=int, default=100)
    ap.add_argument("--rate", type=float, default=10, help="сообщений в секунду")
    ap.add_argument("--tail", type=float, default=10,
                    help="пауза после серии на довоз retry и сверку, сек")
    ap.add_argument("--out", default="run.jsonl")
    ap.add_argument("--idempotency-probe", dest="idempotency_probe",
                    action="store_true", default=False,
                    help="отдельный эксперимент идемпотентности (в T8 не входит)")
    asyncio.run(run(ap.parse_args()))

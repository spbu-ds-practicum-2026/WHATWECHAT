"""
WHATWECHAT — генератор нагрузки.
Пара «отправитель — получатель»: отправляет серию сообщений с фиксированной
частотой и записывает события (send / ack / recv) в JSONL-файл.
Метрики по файлу считает lab/metrics.py.

Запуск с хоста (нужен Python + websockets):
    python lab/generator.py --messages 100 --rate 10 --out lab/run.jsonl

Запуск в контейнере (Python не нужен на хосте):
    docker run --rm --network whatwechat_default \
      -v ${PWD}/lab:/lab -w /lab whatwechat-chat1 \
      python generator.py --api http://nginx --messages 100 --rate 10 --out run.jsonl
"""
import argparse
import asyncio
import json
import time
import uuid
import urllib.request


def login(base: str, name: str) -> dict:
    req = urllib.request.Request(
        base + "/login", data=json.dumps({"name": name}).encode(),
        headers={"Content-Type": "application/json"})
    return json.loads(urllib.request.urlopen(req).read())


async def run(args):
    import websockets

    base = args.api.rstrip("/")
    wsbase = base.replace("http", "ws")
    a = login(base, "Генератор-A")
    b = login(base, "Генератор-Б")

    events = []

    def log(event, mid=None, ts=None):
        events.append({"event": event, "message_id": mid,
                       "t": int(time.time() * 1000), "lamport_ts": ts})

    async with websockets.connect(f"{wsbase}/ws?user_id={a['user_id']}") as wa, \
               websockets.connect(f"{wsbase}/ws?user_id={b['user_id']}") as wb:
        # начальная сверка — догружаем историю, чтобы не путать её с прогоном
        await wa.send(json.dumps({"type": "heartbeat", "known": {}}))
        await wb.send(json.dumps({"type": "heartbeat", "known": {}}))
        await asyncio.sleep(1)

        async def receiver():
            async for raw in wb:
                data = json.loads(raw)
                if data["type"] == "message":
                    m = data["message"]
                    log("recv", m["message_id"], m["lamport_ts"])

        async def acks():
            async for raw in wa:
                data = json.loads(raw)
                if data["type"] == "ack":
                    log("ack", data["message_id"], data["lamport_ts"])

        rt = asyncio.create_task(receiver())
        at = asyncio.create_task(acks())

        interval = 1.0 / args.rate
        ids = []
        for i in range(args.messages):
            mid = str(uuid.uuid4())
            ids.append(mid)
            log("send", mid)
            await wa.send(json.dumps({
                "type": "send", "message_id": mid, "chat_id": 1,
                "text": f"load #{i} {'x' * 20}"}))
            await asyncio.sleep(interval)
        await asyncio.sleep(args.tail)

        if args.dup_probe:
            # контроль идемпотентности: повторная отправка 5 уже
            # подтверждённых message_id — в полном режиме дубликатов быть
            # не должно, в «наивном» — получатель увидит их повторно
            for mid in ids[:5]:
                await wa.send(json.dumps({
                    "type": "send", "message_id": mid, "chat_id": 1,
                    "text": "dup probe"}))
                await asyncio.sleep(0.2)
            await asyncio.sleep(2)

        rt.cancel()
        at.cancel()

    with open(args.out, "w", encoding="utf-8") as f:
        for e in events:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")
    print(f"записано {len(events)} событий в {args.out}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--api", default="http://localhost")
    ap.add_argument("--messages", type=int, default=100)
    ap.add_argument("--rate", type=float, default=10, help="сообщений в секунду")
    ap.add_argument("--tail", type=float, default=3, help="пауза после серии, сек")
    ap.add_argument("--out", default="run.jsonl")
    ap.add_argument("--dup-probe", action="store_true", default=True)
    asyncio.run(run(ap.parse_args()))

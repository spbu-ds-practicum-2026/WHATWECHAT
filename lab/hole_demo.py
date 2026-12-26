#!/usr/bin/env python3
"""Демо «замаскированной дырки» и скользящего окна сверки (тест Т8).

Запуск против живого кластера с уменьшенным окном сверки:

    IDLIST_LIMIT=3 docker compose up --build     # в одном терминале
    python3 lab/hole_demo.py                     # в другом

Сценарий (повторяет примеры из ТР, п. 7.3):
1. Боря получает m1, m2.
2. Push-событие о m3 намеренно игнорируется («потеряно»).
3. m4 Боря применяет — водяная метка убегает вперёд, дырка замаскирована.
4. Перед heartbeat приходит ещё одно сообщение — окно сдвигается.
5. Heartbeat с эхом границы окна: граница клиента отстаёт от серверной,
   включается строгая сверка по id, и m3 догружается.
"""
import asyncio
import json
import time
import urllib.request
import uuid

import websockets

BASE = "http://localhost"
WS = "ws://localhost/ws?user_id="
CHAT = 1                      # общий чат
DROP_TEXT = "m3"              # сообщение, чьё push-событие «теряем»


def login(name):
    req = urllib.request.Request(
        BASE + "/login", method="POST",
        data=json.dumps({"name": name}).encode(),
        headers={"Content-Type": "application/json"})
    return json.loads(urllib.request.urlopen(req).read())


def log(text):
    print(f"[{time.strftime('%H:%M:%S')}] {text}")


async def main():
    anya = login("Демо-Аня")
    borya = login("Демо-Боря")
    wa = await websockets.connect(WS + str(anya["user_id"]))
    wb = await websockets.connect(WS + str(borya["user_id"]))
    log(f"подключены: Аня (id={anya['user_id']}), Боря (id={borya['user_id']})")

    seen = {}            # message_id -> метка — набор виденных Бори
    known = [0]          # водяная метка Бори
    win_min = [0]        # граница окна, полученная от сервера
    healed = asyncio.Event()

    def note(m):
        seen[m["message_id"]] = m["lamport_ts"]
        known[0] = max(known[0], m["lamport_ts"])

    async def send(text):
        mid = str(uuid.uuid4())
        await wa.send(json.dumps({"type": "send", "message_id": mid,
                                  "chat_id": CHAT, "text": text}))
        while True:
            d = json.loads(await asyncio.wait_for(wa.recv(), 5))
            if d.get("type") == "ack" and d.get("message_id") == mid:
                log(f"Аня: «{text}» подтверждено ack (метка {d['lamport_ts']})")
                return

    async def pump(forever=False):
        while True:
            try:
                d = json.loads(await asyncio.wait_for(wb.recv(), 0.4))
            except asyncio.TimeoutError:
                if forever:
                    continue
                return
            t = d.get("type")
            if t == "message":
                m = d["message"]
                if m["sender_name"].startswith("Демо-Аня") and m["text"] == DROP_TEXT \
                        and m["message_id"] not in seen:
                    log(f"Боря: push о «{m['text']}» (метка {m['lamport_ts']}) "
                        "НАМЕРЕННО ПРОИГНОРИРОВАН — «событие потеряно»")
                    continue
                note(m)
                if m["text"] == DROP_TEXT:
                    healed.set()
            elif t == "sync":
                for m in d["messages"]:
                    note(m)
                    log(f"Боря: sync догрузил «{m['text']}» "
                        f"(метка {m['lamport_ts']}) — вставлено на своё место")
                    if m["text"] == DROP_TEXT:
                        healed.set()
            elif t == "win":
                win_min[0] = d["win"].get(str(CHAT), [0])[0]
                log(f"сервер сообщил границу окна: win_min_ts = {win_min[0]}")
            elif t == "idlist":
                missing = [i for i in d["ids"] if i not in seen]
                log(f"РАСХОЖДЕНИЕ: сервер прислал {len(d['ids'])} id окна, "
                    f"у Бори недостаёт {len(missing)} — запрос fetch")
                if missing:
                    await wb.send(json.dumps({"type": "fetch", "chat_id": CHAT,
                                              "ids": missing[:500]}))

    async def heartbeat():
        n = sum(1 for ts in seen.values() if ts >= win_min[0])
        log(f"heartbeat: known_ts={known[0]}, оконный счётчик={n}, "
            f"моя граница win_min_ts={win_min[0]}")
        await wb.send(json.dumps({
            "type": "heartbeat", "known": {CHAT: known[0]},
            "counts": {CHAT: [n, win_min[0]]},
            "t0": int(time.time() * 1000),
            "stats": {"name": "demo", "rtt": 1, "loss": 0,
                      "jitter": 0, "net": "demo"}}))

    await send("m1"); await pump()
    await send("m2"); await pump()
    await send("m3"); await pump()          # событие 'теряется'
    await send("m4"); await pump()
    log(f"состояние Бори: видено {len(seen)} сообщения, метка={known[0]} "
        "— дырка m3 замаскирована")
    await send("m5"); await pump()          # окно сдвинулось
    log("окно сдвинулось (пришло m5) — счётчики совпали бы численно, "
        "но множества разные")

    task = asyncio.create_task(pump(forever=True))
    await heartbeat()
    try:
        await asyncio.wait_for(healed.wait(), 10)
    except asyncio.TimeoutError:
        task.cancel()
        raise SystemExit("ОШИБКА: m3 не восстановлено за 10 с")
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    log("ИТОГ: дырка обнаружена эхом границы окна и закрыта строгой сверкой — "
        "на первом же heartbeat")
    wa.transport.close()
    wb.transport.close()


asyncio.run(main())

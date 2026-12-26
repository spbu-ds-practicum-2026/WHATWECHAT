"""
WHATWECHAT — узел сервиса сообщений (v1.0, кластер из двух узлов).

Сообщение — объект: идентичность (message_id, UUID от клиента) и состояние
(жизненный цикл «создано → отправлено → подтверждено → доставлено»).

Узлы stateless: вся правда — в PostgreSQL.
Redis Pub/Sub — ускоритель доставки между узлами: потеря события допустима,
пропуск вылечит сверка по водяной метке.
Порядок сообщений — логические часы: единый счётчик (sequence) в PostgreSQL;
физические часы не используются.
"""
import asyncio
import json
import os
import time
import urllib.parse
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

import asyncpg
import redis.asyncio as aioredis
from fastapi import FastAPI, File, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://whatwechat:whatwechat@localhost:5432/whatwechat")
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
NODE_ID = os.environ.get("NODE_ID", "node")
NAIVE = os.environ.get("NAIVE") == "1"   # контрольный «наивный» режим:
                                         # без дедупликации по message_id и без сверки

async def _publish(event: dict):
    """Публикация события в Redis с таймаутом. Брокер — только ускоритель:
    его деградация (или полупустое соединение) не должна блокировать
    конвейер сообщений — пропуски лечит сверка."""
    try:
        await asyncio.wait_for(
            rds.publish(CHANNEL, json.dumps({"node": NODE_ID, **event})),
            timeout=1)
    except Exception:
        pass


async def _best_effort(coro, timeout=1.0):
    """Redis-операция, не обязательная для конвейера сообщений
    (присутствие, сводка телеметрии). Redis недоступен или «замёрз» —
    пропускаем за таймаут: система продолжает работать на сверке."""
    try:
        await asyncio.wait_for(coro, timeout)
    except Exception:
        pass


GENERAL_CHAT_ID = 1   # общий групповой чат (создаётся в init.sql)
MAX_TEXT = 4000       # ограничение длины сообщения из ТЗ
SYNC_LIMIT = 500      # сколько сообщений догружаем за одну сверку
IDLIST_LIMIT = int(os.environ.get("IDLIST_LIMIT", "5000"))  # предел истории чата для строгой сверки по id
CHANNEL = "chat_events"   # канал Redis Pub/Sub для событий между узлами
MAX_FILE = 10 * 1024 * 1024           # файлы до 10 МБ (ТЗ) — хранятся в PostgreSQL
BURN_TTL_S = int(os.environ.get("BURN_TTL_S", "60"))  # /сжечь: жизнь файла после открытия
TELEMETRY_STALE_S = int(os.environ.get("TELEMETRY_STALE_S", "45"))  # 3 интервала heartbeat: дольше — замер устарел

pool = None               # пул соединений с PostgreSQL
rds = None                # клиент Redis
connections = {}          # user_id -> WebSocket (только клиенты этого узла)
subscriber_task = None    # фоновая задача подписки на события других узлов
presence_task = None      # фоновая задача продления маркера живости узла
telemetry = {}            # user_id -> последний замер сети (latest-wins, в PostgreSQL не пишем:
                          # телеметрия эфемерна, ей не нужна надёжность трека сообщений)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool, rds, subscriber_task, presence_task
    pool = await asyncpg.create_pool(DATABASE_URL)
    rds = aioredis.from_url(REDIS_URL)
    subscriber_task = asyncio.create_task(subscriber())
    presence_task = asyncio.create_task(presence_refresher())
    yield
    subscriber_task.cancel()
    presence_task.cancel()
    await rds.aclose()
    await pool.close()


app = FastAPI(lifespan=lifespan)
app.mount("/static",
          StaticFiles(directory=os.path.join(os.path.dirname(__file__), "static")),
          name="static")


# ---------- REST ----------

class LoginIn(BaseModel):
    name: str


@app.post("/login")
async def login(data: LoginIn):
    """Вход по имени (учебное упрощение — без пароля)."""
    name = data.name.strip()
    if not name or len(name) > 64:
        return JSONResponse({"error": "bad name"}, status_code=400)
    async with pool.acquire() as con:
        row = await con.fetchrow("SELECT id FROM users WHERE name = $1", name)
        if row is None:
            row = await con.fetchrow(
                "INSERT INTO users (name) VALUES ($1) ON CONFLICT (name) DO NOTHING RETURNING id",
                name)
            if row is None:  # имя только что создал параллельный запрос
                row = await con.fetchrow("SELECT id FROM users WHERE name = $1", name)
        user_id = row["id"]
        # каждый пользователь автоматически состоит в общем чате
        await con.execute(
            "INSERT INTO chat_members (chat_id, user_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
            GENERAL_CHAT_ID, user_id)
    return {"user_id": user_id, "name": name}


@app.get("/chats")
async def list_chats(user_id: int):
    """Список чатов пользователя; личный чат называется именем собеседника."""
    async with pool.acquire() as con:
        rows = await con.fetch(
            """
            SELECT c.id,
                   CASE WHEN c.is_group THEN c.name
                        ELSE (SELECT u.name FROM chat_members cm
                              JOIN users u ON u.id = cm.user_id
                              WHERE cm.chat_id = c.id AND cm.user_id <> $1)
                   END AS name,
                   c.is_group
            FROM chats c
            JOIN chat_members cm ON cm.chat_id = c.id AND cm.user_id = $1
            ORDER BY c.is_group DESC, c.id
            """, user_id)
    return {"chats": [{"id": r["id"], "name": r["name"], "is_group": r["is_group"]}
                      for r in rows]}


class DirectChatIn(BaseModel):
    user_id: int
    with_name: str


@app.post("/chats/direct")
async def create_direct(data: DirectChatIn):
    """Личный чат с пользователем по имени; существующий переиспользуется."""
    async with pool.acquire() as con:
        other = await con.fetchrow("SELECT id FROM users WHERE name = $1",
                                   data.with_name.strip())
        if other is None:
            return JSONResponse({"error": "user not found"}, status_code=404)
        other_id = other["id"]
        if other_id == data.user_id:
            return JSONResponse({"error": "cannot chat with self"}, status_code=400)
        row = await con.fetchrow(
            """
            SELECT c.id FROM chats c
            WHERE NOT c.is_group
              AND EXISTS (SELECT 1 FROM chat_members WHERE chat_id = c.id AND user_id = $1)
              AND EXISTS (SELECT 1 FROM chat_members WHERE chat_id = c.id AND user_id = $2)
            """, data.user_id, other_id)
        if row is None:
            async with con.transaction():
                row = await con.fetchrow(
                    "INSERT INTO chats (name, is_group) VALUES ('', FALSE) RETURNING id")
                await con.executemany(
                    "INSERT INTO chat_members (chat_id, user_id) VALUES ($1, $2)",
                    [(row["id"], data.user_id), (row["id"], other_id)])
    return {"chat_id": row["id"]}


@app.get("/history")
async def history(chat_id: int, limit: int = 50, before_ts: int = 0):
    """Последние сообщения чата в едином порядке (lamport_ts, sender_id).
    before_ts — пагинация вглубь истории: вернуть сообщения СТАРШЕ этой
    метки (клиент запрашивает при прокрутке вверх, см. тест T12)."""
    limit = max(1, min(limit, 200))
    async with pool.acquire() as con:
        rows = await con.fetch(
            """
            SELECT message_id::text AS message_id, chat_id, sender_id,
                   sender_name, text, lamport_ts
            FROM messages
            WHERE chat_id = $1 AND ($2 = 0 OR lamport_ts < $2)
            ORDER BY lamport_ts DESC, sender_id DESC
            LIMIT $3
            """, chat_id, before_ts, limit)
    return {"messages": [dict(r) for r in reversed(rows)]}


# ---------- Файлы: /секрет, /сжечь, /печать ----------
#
# Команды прикрепляют к файлу дополнительное поведение:
#   /секрет (secret) — отправитель получает уведомление об открытии;
#   /сжечь  (burn)   — через BURN_TTL_S после открытия файл удаляется из хранилища;
#   /печать (seal)   — при скачивании в файл встраивается невидимый водяной знак
#                      с id получателя (чтобы найти источник утечки).
# Сами события («открыл», «уничтожен») ходят как обычные сообщения —
# через тот же конвейер ack / идемпотентность / сверка (см. handle_send).

@app.post("/files")
async def upload_file(user_id: int, chat_id: int, kind: str,
                      file: UploadFile = File(...)):
    """Загрузка файла в PostgreSQL; возвращает file_id для сообщения-карточки."""
    if kind not in ("secret", "burn", "seal"):
        return JSONResponse({"error": "bad kind"}, status_code=400)
    data = await file.read()
    if not data or len(data) > MAX_FILE:
        return JSONResponse({"error": "file empty or larger than 10 MB"},
                            status_code=400)
    name = (file.filename or "file")[:255]
    mime = file.content_type or "application/octet-stream"
    file_id = uuid.uuid4()
    async with pool.acquire() as con:
        member = await con.fetchval(
            "SELECT 1 FROM chat_members WHERE chat_id = $1 AND user_id = $2",
            chat_id, user_id)
        if not member:
            return JSONResponse({"error": "not a chat member"}, status_code=403)
        await con.execute(
            """
            INSERT INTO files (file_id, chat_id, sender_id, name, mime, data, kind)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            """, file_id, chat_id, user_id, name, mime, data, kind)
    return {"file_id": str(file_id), "name": name, "size": len(data)}


def apply_watermark(data: bytes, user_id: int) -> bytes:
    """/печать: невидимый водяной знак — id получателя в виде 32 бит,
    закодированных символами нулевой ширины (U+200B = 0, U+200C = 1).
    Текстовым файлам дописываем метку в конец между U+2060; бинарным —
    ascii-хвост (PNG/JPEG/ZIP/PDF терпимо относятся к данным после конца)."""
    bits = f"{user_id & 0xFFFFFFFF:032b}"
    zw = "".join("​" if b == "0" else "‌" for b in bits)
    try:
        text = data.decode("utf-8")
        return (text + "\n⁠" + zw + "⁠").encode("utf-8")
    except UnicodeDecodeError:
        return data + f"\nWWC-SEAL-UID:{user_id}\n".encode()


@app.get("/files/{file_id}")
async def download_file(file_id: str, user_id: int):
    """Скачивание = «открытие»: фиксирует opened_at, запускает таймер /сжечь."""
    try:
        fid = uuid.UUID(file_id)
    except ValueError:
        return JSONResponse({"error": "bad id"}, status_code=400)
    async with pool.acquire() as con:
        row = await con.fetchrow("SELECT * FROM files WHERE file_id = $1", fid)
        if row is None:
            return JSONResponse({"error": "file burned or not found"},
                                status_code=410)
        member = await con.fetchval(
            "SELECT 1 FROM chat_members WHERE chat_id = $1 AND user_id = $2",
            row["chat_id"], user_id)
        if not member:
            return JSONResponse({"error": "not a chat member"}, status_code=403)
        # ленивая проверка самоуничтожения: время вышло — файл сгорает здесь
        if row["kind"] == "burn" and row["opened_at"] is not None:
            deadline = row["opened_at"] + timedelta(seconds=BURN_TTL_S)
            if datetime.now(timezone.utc) > deadline:
                await con.execute("DELETE FROM files WHERE file_id = $1", fid)
                return JSONResponse({"error": "file burned"}, status_code=410)
        # первое открытие получателем (не отправителем) — фиксируем момент
        if user_id != row["sender_id"] and row["opened_at"] is None:
            await con.execute(
                "UPDATE files SET state = 'opened', opened_by = $2, opened_at = now()"
                " WHERE file_id = $1", fid, user_id)
    payload = bytes(row["data"])
    if row["kind"] == "seal" and user_id != row["sender_id"]:
        payload = apply_watermark(payload, user_id)
    disposition = ("attachment; filename*=UTF-8''"
                   + urllib.parse.quote(row["name"]))
    return Response(
        content=payload, media_type=row["mime"],
        headers={"Content-Disposition": disposition,
                 "X-Burn-Ttl": str(BURN_TTL_S if row["kind"] == "burn" else 0)})


@app.get("/")
async def index():
    return FileResponse(os.path.join(os.path.dirname(__file__), "static", "index.html"))


# ---------- WebSocket ----------

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket, user_id: int):
    await ws.accept()
    connections[user_id] = ws
    # присутствие — best-effort: недоступный Redis не должен мешать
    # клиенту начать обмен сообщениями (раздел 6.3 ТР)
    await _best_effort(presence_changed())
    try:
        while True:
            data = await ws.receive_json()
            t = data.get("type")
            if t == "send":
                await handle_send(ws, user_id, data)
            elif t == "fetch":
                await handle_fetch(ws, user_id, data)
            elif t == "typing":
                await relay_typing(user_id, data)
            elif t == "heartbeat":
                # 1) мгновенный ответ — клиент измеряет RTT по паре heartbeat/hb_ack
                await ws.send_json({"type": "hb_ack", "t0": data.get("t0")})
                # 2) замер качества сети от клиента (latest-wins)
                stats = data.get("stats")
                if stats:
                    await update_telemetry(user_id, stats)
                # 3) сверка (в «наивном» режиме отключена:
                # потерянное push-событие уже ничем не восстановить)
                if not NAIVE:
                    known = {int(k): int(v) for k, v in data.get("known", {}).items()}
                    # counts: chat_id -> (оконный счётчик, win_min_ts, который
                    # использовал клиент при подсчёте). Совместимость: голое
                    # число трактуем как счётчик без границы окна (0).
                    counts = {}
                    for k, v in data.get("counts", {}).items():
                        if isinstance(v, (list, tuple)):
                            counts[int(k)] = (int(v[0]), int(v[1]))
                        else:
                            counts[int(k)] = (int(v), 0)
                    await sync_user(ws, user_id, known, counts)
    except (WebSocketDisconnect, Exception):
        pass
    finally:
        if connections.get(user_id) is ws:
            del connections[user_id]
            await _best_effort(presence_changed())


# ---------- Присутствие (кто онлайн) ----------
# Эфемерные данные, как телеметрия и трансляция ввода: latest-wins,
# в PostgreSQL не пишем. Каждый узел публикует список СВОИХ клиентов
# в Redis-хэш «presence» и шлёт сигнал; узлы пересылают объединённый
# список своим вкладкам.

async def presence_refresher():
    """Маркер живости узла: продлеваем ключ с TTL.
    Узел умер — его запись в списке присутствия исчезает сама,
    без протокола очистки (эфемерные данные, latest-wins)."""
    while True:
        try:
            await rds.set(f"presence_alive:{NODE_ID}", "1", ex=40)
        except Exception:
            pass
        await asyncio.sleep(15)


async def presence_changed():
    """Список клиентов ЭТОГО узла изменился — публикуем и рассылаем."""
    async with pool.acquire() as con:
        rows = await con.fetch(
            "SELECT id, name FROM users WHERE id = ANY($1::int[])",
            list(connections.keys()))
    local = [{"user_id": r["id"], "name": r["name"]} for r in rows]
    await rds.set(f"presence_alive:{NODE_ID}", "1", ex=40)
    await rds.hset("presence", NODE_ID, json.dumps(local))
    await _publish({"presence": "update"})
    await broadcast_presence()


async def broadcast_presence():
    """Объединённый список онлайн-пользователей кластера — своим клиентам.
    Учитываем только узлы с живым маркером (TTL)."""
    users = {}
    async for key in rds.scan_iter("presence_alive:*"):
        if isinstance(key, bytes):
            key = key.decode()
        node = key.rsplit(":", 1)[-1]
        raw = await rds.hget("presence", node)
        try:
            for u in json.loads(raw or "[]"):
                users[u["user_id"]] = u["name"]   # дедупликация по user_id
        except (TypeError, json.JSONDecodeError, KeyError):
            continue
    payload = {"type": "presence",
               "users": [{"user_id": uid, "name": name}
                         for uid, name in sorted(users.items())]}
    for peer in list(connections.values()):
        try:
            await peer.send_json(payload)
        except Exception:
            pass


async def handle_send(ws: WebSocket, user_id: int, data: dict):
    """Приём сообщения: идемпотентная запись, логическая метка, ack, доставка."""
    try:
        mid = uuid.UUID(str(data.get("message_id", "")))
        chat_id = int(data.get("chat_id"))
    except (ValueError, TypeError):
        return
    text = str(data.get("text", ""))[:MAX_TEXT]
    if not text:
        return

    # самоуничтожение ТЕКСТА (/сжечь): клиент прочитал сообщение, выждал
    # TTL и просит его сжечь. Запрос не храним: удаляем целевое сообщение
    # и рассылаем событие del, чтобы все клиенты убрали его с экрана.
    if text.startswith("\x01BDEL|"):
        try:
            target = uuid.UUID(text[6:].split("|")[0])
        except (ValueError, IndexError):
            target = None
        if target is not None:
            async with pool.acquire() as con:
                row = await con.fetchrow(
                    "DELETE FROM messages WHERE message_id = $1 AND chat_id = $2 "
                    "RETURNING chat_id", target, chat_id)
            if row:
                ev = {"chat_id": chat_id, "message_id": str(target)}
                await _publish({"del": ev})
                await deliver_del_local(ev)
        await ws.send_json({"type": "ack", "message_id": str(mid),
                            "lamport_ts": 0})
        return

    async with pool.acquire() as con:
        sender = await con.fetchval("SELECT name FROM users WHERE id = $1", user_id)
        if sender is None:
            return
        # Дубликат? Сообщение уже в базе (клиент повторил после потери ack,
        # возможно — через другой узел). Новую метку НЕ выдаём.
        # В «наивном» режиме проверка пропускается — дубликат доставляется повторно.
        ts = None if NAIVE else await con.fetchval(
            "SELECT lamport_ts FROM messages WHERE message_id = $1", mid)
        duplicate = ts is not None
        if not duplicate:
            # Логические часы кластера: единый счётчик в PostgreSQL.
            # Метки глобально уникальны и не зависят от физических часов узлов;
            # порядок присвоения меток совпадает с порядком коммитов.
            ts = await con.fetchval("SELECT nextval('lamport_seq')")
            row = await con.fetchrow(
                """
                INSERT INTO messages (message_id, chat_id, sender_id, sender_name, text, lamport_ts)
                VALUES ($1, $2, $3, $4, $5, $6)
                ON CONFLICT (message_id) DO NOTHING
                RETURNING lamport_ts
                """, mid, chat_id, user_id, sender, text, ts)
            if row is None:
                # гонка двух узлов: тот же message_id только что вставил другой узел
                ts = await con.fetchval(
                    "SELECT lamport_ts FROM messages WHERE message_id = $1", mid)
                duplicate = not NAIVE   # в наивном режиме дубликат не подавляем

    # ack отправителю — в любом случае (это и есть идемпотентность)
    await ws.send_json({"type": "ack", "message_id": str(mid), "lamport_ts": ts})
    if duplicate:
        return

    msg = {"message_id": str(mid), "chat_id": chat_id, "sender_id": user_id,
           "sender_name": sender, "text": text, "lamport_ts": ts}
    # 1) событие другим узлам — ускоритель доставки (потеря лечится сверкой).
    #    Redis недоступен? Сообщение уже в PostgreSQL — деградируем до сверки,
    #    соединение с клиентом не рвём.
    await _publish({"msg": msg})
    # 2) доставка своим локальным клиентам
    await deliver_local(msg)
    # 3) служебное событие «файл уничтожен» — пришло как обычное сообщение
    #    через тот же конвейер; сервер удаляет файл из хранилища
    if text.startswith("\x01B|"):
        try:
            fid = uuid.UUID(text[3:].split("|")[0])
            async with pool.acquire() as con:
                await con.execute(
                    "DELETE FROM files WHERE file_id = $1 AND chat_id = $2",
                    fid, chat_id)
        except (ValueError, IndexError):
            pass


async def handle_fetch(ws: WebSocket, user_id: int, data: dict):
    """Догрузка конкретных сообщений по id — ответ на разность множеств
    при строгой сверке (клиент запросил то, чего у него нет)."""
    try:
        chat_id = int(data.get("chat_id"))
        ids = [uuid.UUID(str(x)) for x in data.get("ids", [])][:SYNC_LIMIT]
    except (ValueError, TypeError):
        return
    if not ids:
        return
    async with pool.acquire() as con:
        member = await con.fetchval(
            "SELECT 1 FROM chat_members WHERE chat_id = $1 AND user_id = $2",
            chat_id, user_id)
        if not member:
            return
        rows = await con.fetch(
            """
            SELECT message_id::text AS message_id, chat_id, sender_id,
                   sender_name, text, lamport_ts
            FROM messages
            WHERE chat_id = $1 AND message_id = ANY($2::uuid[])
            ORDER BY lamport_ts, sender_id
            """, chat_id, ids)
    if rows:
        await ws.send_json({"type": "sync", "chat_id": chat_id,
                            "messages": [dict(r) for r in rows]})


async def deliver_local(msg: dict):
    """Доставка сообщения онлайн-участникам чата, подключённым к ЭТОМУ узлу
    (включая отправителя — клиент сам отсекает известные message_id)."""
    async with pool.acquire() as con:
        member_ids = [r["user_id"] for r in await con.fetch(
            "SELECT user_id FROM chat_members WHERE chat_id = $1", msg["chat_id"])]
    for uid in member_ids:
        peer = connections.get(uid)
        if peer is not None:
            try:
                await peer.send_json({"type": "message", "message": msg})
            except Exception:
                pass


async def deliver_del_local(ev: dict):
    """Событие «сообщение сгорело» — локальным клиентам этого узла."""
    for peer in list(connections.values()):
        try:
            await peer.send_json({"type": "del", **ev})
        except Exception:
            pass


# ---------- Телеметрия (сетевой трек) ----------

async def update_telemetry(user_id: int, stats: dict):
    """Замер от клиента: latest-wins, хранится только последнее значение.
    Потеря отдельного замера допустима — следующий heartbeat принесёт новый.
    Узел ставит отметку времени приёма: по ней сводка помечает устаревшие данные."""
    stats = {**stats, "t": time.time()}
    telemetry[user_id] = stats
    await _publish({"telemetry": {"user_id": user_id, "stats": stats}})
    await broadcast_summary()


async def broadcast_summary():
    """Сетевая сводка всем локальным клиентам.

    Замеры старше TELEMETRY_STALE_S помечаются stale: например, при
    недоступном Redis замеры участников с других узлов не обновляются
    (Redis — единственный канал телеметрии между узлами), и сводка
    честно показывает их устаревшими, а не свежими."""
    if not connections:
        return
    now = time.time()
    rows = [{"user_id": uid, "stale": now - st.get("t", now) > TELEMETRY_STALE_S, **st}
            for uid, st in telemetry.items()]
    for peer in list(connections.values()):
        try:
            await peer.send_json({"type": "netsummary", "rows": rows})
        except Exception:
            pass


# ---------- Трансляция ввода (эфемерный поток) ----------

async def relay_typing(user_id: int, data: dict):
    """Буфер ввода участника — остальным членам чата.
    Без хранения и подтверждений: latest-wins, как у телеметрии.
    Для китайского ввода передаётся и буфер пиньиня (composition events)."""
    chat_id = int(data.get("chat_id", 0))
    text = str(data.get("text", ""))[:200]
    async with pool.acquire() as con:
        name = await con.fetchval("SELECT name FROM users WHERE id = $1", user_id)
    event = {"chat_id": chat_id, "user_id": user_id, "name": name, "text": text}
    await _publish({"typing": event})
    await deliver_typing_local(event)


async def deliver_typing_local(event: dict):
    async with pool.acquire() as con:
        member_ids = [r["user_id"] for r in await con.fetch(
            "SELECT user_id FROM chat_members WHERE chat_id = $1", event["chat_id"])]
    for uid in member_ids:
        if uid == event["user_id"]:
            continue
        peer = connections.get(uid)
        if peer is not None:
            try:
                await peer.send_json({"type": "typing", **event})
            except Exception:
                pass


async def subscriber():
    """Подписка на события других узлов: пересылаем сообщения своим клиентам.
    Свои события пропускаем — локальным клиентам уже доставлено.
    Обрыв соединения с Redis не должен убивать канал навсегда:
    переподписываемся в цикле с паузой (пропущенное догонит сверка)."""
    while True:
        pubsub = rds.pubsub()
        try:
            await pubsub.subscribe(CHANNEL)
            async for raw in pubsub.listen():
                try:
                    event = json.loads(raw["data"])
                except (TypeError, json.JSONDecodeError):
                    continue  # служебные кадры subscribe/unsubscribe
                if event.get("node") == NODE_ID:
                    continue
                if "msg" in event:
                    await deliver_local(event["msg"])
                elif "del" in event:         # сообщение сгорело (текст /сжечь)
                    await deliver_del_local(event["del"])
                elif "telemetry" in event:   # замер клиента другого узла
                    te = event["telemetry"]
                    telemetry[te["user_id"]] = te["stats"]
                    await broadcast_summary()
                elif "typing" in event:      # эфемерный поток ввода
                    await deliver_typing_local(event["typing"])
                elif "presence" in event:    # онлайн-список другого узла изменился
                    await broadcast_presence()
        except asyncio.CancelledError:
            raise
        except Exception:
            # Redis недоступен/соединение оборвалось — ждём и подписываемся заново
            await asyncio.sleep(1)
        finally:
            try:
                await pubsub.unsubscribe(CHANNEL)
            except Exception:
                pass


async def sync_user(ws: WebSocket, user_id: int, known: dict, counts: dict):
    """Сверка: два независимых сигнала о пропусках.
    1) Водяная метка: max_ts чата в базе больше known_ts клиента —
       догружаем всё новее метки.
    2) Оконный счётчик: клиент сообщает, сколько сообщений он видел
       ВНУТРИ окна сверки (ts >= win_min_ts), И какую границу окна он
       использовал. Строгая сверка по id включается, если:
       - граница окна клиента отличается от серверной (окно сдвинулось:
         при непрерывном потоке сообщений равенство счётчиков в разных
         окнах могло бы вечно маскировать дырку), ИЛИ
       - счётчик клиента меньше размера окна (дырка внутри окна).
       При совпадении границы и счётчика множества сообщений совпадают
       (метки уникальны) — достаточно водяной метки."""
    win = {}
    async with pool.acquire() as con:
        rows = await con.fetch(
            """
            SELECT cm.chat_id, COALESCE(MAX(m.lamport_ts), 0) AS max_ts,
                   COUNT(m.message_id) AS cnt
            FROM chat_members cm
            LEFT JOIN messages m ON m.chat_id = cm.chat_id
            WHERE cm.user_id = $1
            GROUP BY cm.chat_id
            """, user_id)
        for r in rows:
            chat_id, max_ts, cnt = r["chat_id"], r["max_ts"], r["cnt"]
            known_ts = known.get(chat_id, 0)
            client = counts.get(chat_id)
            client_cnt, client_wm = client if client is not None else (None, 0)
            # нижняя граница окна: метка самого старого сообщения окна
            # (0 — если вся история помещается в окно)
            window_cnt = min(cnt, IDLIST_LIMIT)
            win_min_ts = 0
            if cnt > IDLIST_LIMIT:
                row = await con.fetchrow(
                    """
                    SELECT lamport_ts FROM messages
                    WHERE chat_id = $1
                    ORDER BY lamport_ts DESC, sender_id DESC
                    OFFSET $2 LIMIT 1
                    """, chat_id, IDLIST_LIMIT - 1)
                win_min_ts = row["lamport_ts"] if row else 0
            win[str(chat_id)] = [win_min_ts, window_cnt]
            if client_cnt is not None and (client_wm != win_min_ts
                                           or client_cnt < window_cnt):
                # Строгая сверка: граница окна клиента отстаёт (окно
                # сдвинулось) или счётчик меньше размера окна. Причину
                # разности (свежие сообщения или старая дырка) не
                # угадываем — отправляем ВСЕ id окна; клиент сам вычислит
                # недостающие и запросит их через fetch. Дырка любой
                # глубины закрывается (в пределах IDLIST_LIMIT).
                ids = await con.fetch(
                    """
                    SELECT message_id::text AS id
                    FROM (
                        SELECT message_id, lamport_ts, sender_id
                        FROM messages
                        WHERE chat_id = $1
                        ORDER BY lamport_ts DESC, sender_id DESC
                        LIMIT $2
                    ) t
                    ORDER BY lamport_ts, sender_id
                    """, chat_id, IDLIST_LIMIT)
                await ws.send_json({"type": "idlist", "chat_id": chat_id,
                                    "ids": [r["id"] for r in ids]})
                continue
            missed = None
            if max_ts > known_ts:
                if client_cnt is None:
                    # Первое подключение (у клиента нет оконного счётчика):
                    # не выкачиваем историю с начала времён — только окно
                    # сверки (lamport_ts >= win_min_ts). Более старые
                    # сообщения пользователь дочитает через /history
                    # (прокрутка вверх, тест T12).
                    missed = await con.fetch(
                        """
                        SELECT message_id::text AS message_id, chat_id, sender_id,
                               sender_name, text, lamport_ts
                        FROM messages
                        WHERE chat_id = $1 AND lamport_ts >= $2
                          AND lamport_ts > $3
                        ORDER BY lamport_ts, sender_id
                        LIMIT $4
                        """, chat_id, win_min_ts, known_ts, SYNC_LIMIT)
                else:
                    missed = await con.fetch(
                        """
                        SELECT message_id::text AS message_id, chat_id, sender_id,
                               sender_name, text, lamport_ts
                        FROM messages
                        WHERE chat_id = $1 AND lamport_ts > $2
                        ORDER BY lamport_ts, sender_id
                        LIMIT $3
                        """, chat_id, known_ts, SYNC_LIMIT)
            if missed:
                await ws.send_json({"type": "sync", "chat_id": chat_id,
                                    "messages": [dict(m) for m in missed]})
    # параметры окон сверки — клиент считает по ним оконный счётчик
    # к следующему heartbeat (лаг в одну сверку укладывается в гарантию
    # «пропуск обнаружен не позже двух heartbeat»)
    if win:
        await ws.send_json({"type": "win", "win": win})

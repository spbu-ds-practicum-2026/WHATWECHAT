-- WHATWECHAT: схема базы данных (PostgreSQL — единственный источник истины)

CREATE TABLE IF NOT EXISTS users (
    id   SERIAL PRIMARY KEY,
    name TEXT UNIQUE NOT NULL
);

CREATE TABLE IF NOT EXISTS chats (
    id       SERIAL PRIMARY KEY,
    name     TEXT NOT NULL,
    is_group BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS chat_members (
    chat_id INT NOT NULL REFERENCES chats (id),
    user_id INT NOT NULL REFERENCES users (id),
    PRIMARY KEY (chat_id, user_id)
);

-- Сообщение — объект: идентичность (message_id) + состояние (метка порядка).
-- message_id генерирует клиент; PRIMARY KEY гарантирует идемпотентность:
-- повторная вставка отсекается через ON CONFLICT DO NOTHING.
CREATE TABLE IF NOT EXISTS messages (
    message_id  UUID PRIMARY KEY,
    chat_id     INT  NOT NULL REFERENCES chats (id),
    sender_id   INT  NOT NULL REFERENCES users (id),
    sender_name TEXT NOT NULL,
    text        TEXT NOT NULL CHECK (char_length(text) <= 4000),
    lamport_ts  BIGINT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- догрузка пропущенного и история: WHERE chat_id = ? AND lamport_ts > ?
CREATE INDEX IF NOT EXISTS messages_chat_ts ON messages (chat_id, lamport_ts, sender_id);

-- Файлы команд /секрет, /сжечь, /печать (до 10 МБ — прямо в PostgreSQL).
-- Файл — тоже объект: идентичность (file_id) + состояние (state) + поведение (kind).
-- kind: secret — уведомление об открытии; burn — самоуничтожение после открытия;
--       seal — невидимый водяной знак получателя при скачивании.
CREATE TABLE IF NOT EXISTS files (
    file_id    UUID PRIMARY KEY,
    chat_id    INT  NOT NULL REFERENCES chats (id),
    sender_id  INT  NOT NULL REFERENCES users (id),
    name       TEXT NOT NULL,
    mime       TEXT NOT NULL,
    data       BYTEA NOT NULL,
    kind       TEXT NOT NULL CHECK (kind IN ('secret', 'burn', 'seal')),
    state      TEXT NOT NULL DEFAULT 'stored' CHECK (state IN ('stored', 'opened')),
    opened_by  INT,
    opened_at  TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (octet_length(data) <= 10485760)
);

-- Метки порядка: единый счётчик, общий для всех узлов (это НЕ часы Лэмпорта —
-- у узлов нет собственных счётчиков; имя lamport_seq историческое).
-- Метки глобально уникальны (иначе два узла могли бы выдать одну метку
-- разным сообщениям, и сверка по водяной метке пропустила бы сообщение).
CREATE SEQUENCE IF NOT EXISTS lamport_seq START 1;

-- общий групповой чат, в который попадает каждый пользователь при входе
INSERT INTO chats (id, name, is_group) VALUES (1, 'Общий чат', TRUE)
ON CONFLICT (id) DO NOTHING;

-- после вставки с явным id = 1 счётчик SERIAL остаётся на месте и первый
-- личный чат упал бы с конфликтом первичного ключа — двигаем последовательность
SELECT setval(pg_get_serial_sequence('chats', 'id'),
              (SELECT MAX(id) FROM chats));

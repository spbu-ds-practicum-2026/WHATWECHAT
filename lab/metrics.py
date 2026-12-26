"""
WHATWECHAT — расчёт метрик по JSONL-файлу генератора нагрузки.

    python lab/metrics.py lab/run.jsonl

Метрики (по разделу 7.7 ТР):
- доля доставленных ПОДТВЕРЖДЁННЫХ сообщений: сопоставляем события
  send / ack / recv по message_id; знаменатель — только подтверждённые
  сообщения этого прогона (пример: отправлено 100, подтверждено 90,
  все 90 доставлены → 100 %, а не 90 %);
- дубликаты у получателя (повторные recv с тем же message_id);
- повторные отправки (retry по таймауту ack — с тем же message_id);
- P50/P95 подтверждения (ack) и доставки (по подтверждённым).
"""
import argparse
import json


def pct(values, p):
    """Перцентиль без внешних библиотек."""
    if not values:
        return 0.0
    values = sorted(values)
    k = (len(values) - 1) * p / 100
    f = int(k)
    if f >= len(values) - 1:
        return float(values[-1])
    return values[f] + (values[f + 1] - values[f]) * (k - f)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("file")
    args = ap.parse_args()

    sends, acks = {}, {}
    recvs = {}           # (who, message_id) -> t первого получения
    recv_first = {}      # message_id -> t первого получения (любым клиентом)
    dup_recv = 0
    retries = 0
    with open(args.file, encoding="utf-8") as f:
        for line in f:
            e = json.loads(line)
            mid = e.get("message_id")
            if e["event"] == "send":
                sends.setdefault(mid, e["t"])
            elif e["event"] == "retry":
                retries += 1
            elif e["event"] == "ack":
                acks.setdefault(mid, e["t"])
            elif e["event"] == "recv":
                # дубликат — повторное получение ТЕМ ЖЕ клиентом;
                # одно и то же сообщение у разных клиентов — не дубликат
                key = (e.get("who"), mid)
                if key in recvs:
                    dup_recv += 1
                else:
                    recvs[key] = e["t"]
                    recv_first.setdefault(mid, e["t"])

    n = len(sends)
    if n == 0:
        print("в файле нет событий send")
        return

    # сопоставление по message_id: метрика доставки — только по
    # подтверждённым сообщениям ЭТОГО прогона
    acked = [m for m in sends if m in acks]
    delivered_acked = [m for m in acked if m in recv_first]

    ack_lat = [acks[m] - sends[m] for m in acked]
    dlv_lat = [recv_first[m] - sends[m] for m in delivered_acked]

    print(f"отправлено:                      {n}")
    print(f"повторных отправок (retry):      {retries}")
    print(f"подтверждено (ack):              {len(acked)} ({len(acked) / n * 100:.1f}%)")
    if acked:
        share = len(delivered_acked) / len(acked) * 100
        print(f"доставлено из подтверждённых:    {len(delivered_acked)} / {len(acked)} ({share:.1f}%)")
    else:
        print("доставлено из подтверждённых:    N/A (подтверждений нет)")
    print(f"дубликатов у получателя:         {dup_recv}")
    print(f"ack P50 / P95:                   {pct(ack_lat, 50):.0f} / {pct(ack_lat, 95):.0f} ms")
    print(f"доставка P50 / P95:              {pct(dlv_lat, 50):.0f} / {pct(dlv_lat, 95):.0f} ms")


if __name__ == "__main__":
    main()

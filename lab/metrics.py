"""
WHATWECHAT — расчёт метрик по JSONL-файлу генератора нагрузки.

    python lab/metrics.py lab/run.jsonl

Метрики: доля доставленных, дубликаты, P50/P95 подтверждения и доставки.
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

    sends, acks, recvs = {}, {}, {}
    dup_recv = 0
    with open(args.file, encoding="utf-8") as f:
        for line in f:
            e = json.loads(line)
            mid = e.get("message_id")
            if e["event"] == "send":
                sends.setdefault(mid, e["t"])
            elif e["event"] == "ack":
                acks.setdefault(mid, e["t"])
            elif e["event"] == "recv":
                if mid in recvs:
                    dup_recv += 1
                recvs.setdefault(mid, e["t"])

    n = len(sends)
    if n == 0:
        print("в файле нет событий send")
        return

    ack_lat = [acks[m] - sends[m] for m in acks if m in sends]
    dlv_lat = [recvs[m] - sends[m] for m in recvs if m in sends]

    print(f"отправлено:            {n}")
    print(f"подтверждено (ack):    {len(acks)} ({len(acks) / n * 100:.1f}%)")
    print(f"доставлено получателю: {len(recvs)} ({len(recvs) / n * 100:.1f}%)")
    print(f"дубликатов у получателя: {dup_recv}")
    print(f"ack P50 / P95:         {pct(ack_lat, 50):.0f} / {pct(ack_lat, 95):.0f} ms")
    print(f"доставка P50 / P95:    {pct(dlv_lat, 50):.0f} / {pct(dlv_lat, 95):.0f} ms")


if __name__ == "__main__":
    main()

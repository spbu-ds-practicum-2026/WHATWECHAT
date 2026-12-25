#!/usr/bin/env bash
# WHATWECHAT — лаборатория деградации сети.
# Накладывает/снимает tc netem на интерфейсах узлов chat1 и chat2.
#
# Использование (из корня проекта):
#   ./lab/netem.sh 10 150    # потери 10%, задержка 150 мс
#   ./lab/netem.sh 20 300    # потери 20%, задержка 300 мс
#   ./lab/netem.sh off       # снять деградацию
set -u

NODES="whatwechat-chat1-1 whatwechat-chat2-1"

if [ "${1:-}" = "off" ]; then
  for c in $NODES; do
    docker exec "$c" tc qdisc del dev eth0 root 2>/dev/null || true
  done
  echo "netem: деградация снята"
else
  LOSS="${1:-0}"
  DELAY="${2:-0}"
  for c in $NODES; do
    docker exec "$c" tc qdisc replace dev eth0 root netem loss "${LOSS}%" delay "${DELAY}ms"
  done
  echo "netem: потери ${LOSS}%, задержка ${DELAY} мс — применено на узлах"
  echo "(проверить: docker exec whatwechat-chat1-1 tc qdisc show)"
fi

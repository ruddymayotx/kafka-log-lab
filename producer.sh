#!/usr/bin/env bash
set -euo pipefail
batch=${1:-initial}
count=${2:-300}
topic=${3:-${KAFKA_TOPIC:-orders}}

case "$batch" in initial|offline|ordered) ;; *) exit 2 ;; esac
[[ "$count" =~ ^[1-9][0-9]*$ ]] || exit 2

input=$(mktemp)
remote="/tmp/orders-${input##*/}"
trap 'rm -f -- "$input"; docker compose exec -T kafka rm -f -- "$remote" >/dev/null 2>&1 || true' EXIT
for ((seq=1; seq<=count; seq++)); do
  key=NULL
  if [[ "$batch" == ordered ]]; then
    key=order-fixed
  elif (( seq % 2 == 0 )); then
    key="order-$seq"
  fi
  printf '%s|{"type":"order_created","batch":"%s","seq":%d}\n' "$key" "$batch" "$seq"
done > "$input"

docker compose cp "$input" "kafka:$remote"
docker compose exec -T kafka bash -c '
  exec /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server kafka:9092 --topic "$1" --sync \
    --producer-property acks=all --producer-property max.block.ms=15000 \
    --property parse.key=true --property "key.separator=|" \
    --property null.marker=NULL < "$2"
' _ "$topic" "$remote"
printf 'producer batch=%s sent=%s\n' "$batch" "$count"

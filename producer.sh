#!/usr/bin/env bash
set -euo pipefail
batch=${1:-initial}
count=${2:-300}
topic=${3:-${KAFKA_TOPIC:-orders}}

case "$batch" in initial|offline|ordered) ;; *) exit 2 ;; esac
[[ "$count" =~ ^[1-9][0-9]*$ ]] || exit 2

{
  for ((seq=1; seq<=count; seq++)); do
    key=NULL
    if [[ "$batch" == ordered ]]; then
      key=order-fixed
    elif (( seq % 2 == 0 )); then
      key="order-$seq"
    fi
    printf '%s|{"type":"order_created","batch":"%s","seq":%d}\n' "$key" "$batch" "$seq"
  done
} | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:9092 --topic "$topic" --sync \
  --producer-property acks=all --property parse.key=true \
  --property 'key.separator=|' --property null.marker=NULL

printf 'producer batch=%s sent=%s\n' "$batch" "$count"

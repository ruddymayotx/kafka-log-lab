#!/usr/bin/env bash
set -euo pipefail
group=${1:?Usage: consumer.sh GROUP COUNT [TOPIC]}
count=${2:?Expected message count}
topic=${3:-${KAFKA_TOPIC:-orders}}
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic "$topic" --group "$group" \
  --consumer-property auto.offset.reset=earliest \
  --consumer-property enable.auto.commit=true \
  --max-messages "$count" --timeout-ms 30000 \
  --property print.partition=true --property print.offset=true \
  --property print.key=true --property print.value=true \
  --property 'key.separator=|' --property null.literal=NULL

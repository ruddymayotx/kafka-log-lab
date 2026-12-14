#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
topic="orders-lab-$(date +%s)-$$"
tmp=$(mktemp -d)
trap 'rm -f -- "$tmp/"*.txt; rmdir -- "$tmp"' EXIT

docker compose up -d
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --create --topic "$topic" \
  --partitions 3 --replication-factor 1
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --describe --topic "$topic"

bash producer.sh initial 300 "$topic"
bash consumer.sh "$topic-resume" 300 "$topic" > "$tmp/initial.txt"
test "$(wc -l < "$tmp/initial.txt")" -eq 300
test "$(grep -cF '|NULL|' "$tmp/initial.txt")" -eq 150
printf 'reader stopped after 300 records (150 with null key)\n'
head -n 2 "$tmp/initial.txt"
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --describe --group "$topic-resume" > "$tmp/offsets.txt"
awk -v topic="$topic" '$2 == topic && $3 ~ /^[0-9]+$/ { if ($4 != $5 || $6 != 0) exit 1; count++ } END { if (count != 3) exit 1 }' "$tmp/offsets.txt"
cat "$tmp/offsets.txt"

bash producer.sh offline 10 "$topic"
bash consumer.sh "$topic-resume" 10 "$topic" > "$tmp/offline.txt"
test "$(grep -cF '"batch":"offline"' "$tmp/offline.txt")" -eq 10
printf '\nResumed group: 10 records produced while the reader was stopped\n'
cat "$tmp/offline.txt"

bash producer.sh ordered 20 "$topic"
bash consumer.sh "$topic-resume" 20 "$topic" > "$tmp/ordered.txt"
awk -F'|' '
  $3 != "order-fixed" || $4 !~ /"batch":"ordered"/ { exit 1 }
  NR == 1 { partition = $1; previous = substr($2, 8) - 1 }
  $1 != partition || substr($2, 8) != previous + 1 || $4 !~ ("\"seq\":" NR "}$") { exit 1 }
  { previous = substr($2, 8) }
  END { if (NR != 20) exit 1 }
' "$tmp/ordered.txt"
printf '\nSame key: one partition, contiguous offsets, seq 1..20\n'
cat "$tmp/ordered.txt"

bash consumer.sh "$topic-a" 330 "$topic" > "$tmp/a.txt" &
reader_a=$!
bash consumer.sh "$topic-b" 330 "$topic" > "$tmp/b.txt" &
reader_b=$!
wait "$reader_a"
wait "$reader_b"
for reader in a b; do
  test "$(wc -l < "$tmp/$reader.txt")" -eq 330
  sort "$tmp/$reader.txt" > "$tmp/$reader.sorted.txt"
  test "$(sort -u "$tmp/$reader.txt" | wc -l)" -eq 330
  printf 'group=%s-%s records=330\n' "$topic" "$reader"
done
cmp "$tmp/a.sorted.txt" "$tmp/b.sorted.txt"
printf 'Both groups read the same 330 distinct partition/offset/key/value records\n'

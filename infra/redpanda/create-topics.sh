#!/usr/bin/env bash
# Idempotently create the usage-event topics (architecture §6) and (re)apply retention.
set -euo pipefail

BROKERS="${RPK_BROKERS:-redpanda:9092}"
RPK=(rpk -X "brokers=${BROKERS}")

DAYS_7_MS=$((7 * 24 * 60 * 60 * 1000))
DAYS_30_MS=$((30 * 24 * 60 * 60 * 1000))

ensure_topic() {
  local name="$1" partitions="$2" retention_ms="$3"
  if "${RPK[@]}" topic describe "${name}" >/dev/null 2>&1; then
    echo "topic ${name} already exists"
  else
    "${RPK[@]}" topic create "${name}" -p "${partitions}" -r 1 -c "retention.ms=${retention_ms}"
  fi
  "${RPK[@]}" topic alter-config "${name}" --set "retention.ms=${retention_ms}"
}

ensure_topic llm.usage.events 6 "${DAYS_7_MS}"
ensure_topic llm.usage.dlq 3 "${DAYS_30_MS}"

"${RPK[@]}" topic list

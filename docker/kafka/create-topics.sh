#!/bin/bash
# Creates every topic listed in topics.csv. Safe to re-run: existing topics are left as they are.
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP_SERVERS:-kafka-1:19092,kafka-2:19092,kafka-3:19092}"
TOPICS_FILE="${TOPICS_FILE:-/topics/topics.csv}"
KAFKA_BIN=/opt/kafka/bin

echo "Waiting for the cluster at ${BOOTSTRAP}..."
until "${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP}" --list >/dev/null 2>&1; do
  sleep 2
done

while IFS=, read -r name partitions configs; do
  [[ -z "${name}" || "${name}" == \#* ]] && continue

  config_args=()
  IFS=';' read -ra pairs <<< "${configs}"
  for pair in "${pairs[@]}"; do
    [[ -n "${pair}" ]] && config_args+=(--config "${pair}")
  done

  "${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP}" \
    --create --if-not-exists \
    --topic "${name}" \
    --partitions "${partitions}" \
    --replication-factor 3 \
    "${config_args[@]}"
done < "${TOPICS_FILE}"

echo "Topics in the cluster:"
"${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP}" --describe --exclude-internal \
  | grep -E '^Topic:' | awk '{printf "  %-24s partitions=%s replicas=%s\n", $2, $6, $8}'

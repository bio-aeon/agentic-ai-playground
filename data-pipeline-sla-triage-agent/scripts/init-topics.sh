#!/usr/bin/env bash
set -euo pipefail

BROKER="${KAFKA_BOOTSTRAP_SERVERS:-redpanda:9092}"

echo "Waiting for Redpanda to be ready..."
until rpk cluster health --brokers "$BROKER" 2>/dev/null; do
  sleep 2
done

echo "Creating topics..."
rpk topic create pipeline_events     --partitions 4 --brokers "$BROKER" 2>/dev/null || true
rpk topic create pipeline_configs    --partitions 1 --brokers "$BROKER" -c cleanup.policy=compact 2>/dev/null || true
rpk topic create pipeline_context    --partitions 4 --brokers "$BROKER" 2>/dev/null || true
rpk topic create agent_decisions_raw --partitions 4 --brokers "$BROKER" 2>/dev/null || true
rpk topic create final_actions       --partitions 4 --brokers "$BROKER" 2>/dev/null || true
rpk topic create operator_alerts     --partitions 4 --brokers "$BROKER" 2>/dev/null || true

echo "All topics created."

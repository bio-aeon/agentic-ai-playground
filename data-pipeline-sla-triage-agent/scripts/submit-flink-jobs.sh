#!/usr/bin/env bash
set -euo pipefail

FLINK_JM="${FLINK_JOBMANAGER_URL:-http://flink-jobmanager:8081}"
JAR_PATH="${FLINK_JAR:-/opt/flink/usrlib/sla-triage-flink-jobs.jar}"

echo "Waiting for Flink JobManager to be ready..."
until curl -sf "$FLINK_JM/overview" >/dev/null 2>&1; do
  sleep 3
done

echo "Uploading JAR..."
UPLOAD_RESPONSE=$(curl -sf -X POST "$FLINK_JM/jars/upload" \
  -H "Expect:" \
  -F "jarfile=@$JAR_PATH")

# Extract JAR ID: the filename field looks like "/path/to/<uuid>_name.jar"
JAR_ID=$(echo "$UPLOAD_RESPONSE" | grep -o '"filename":"[^"]*"' | grep -o '[^"/]*\.jar' | tail -1)
echo "Uploaded JAR: $JAR_ID"

echo "Submitting Context Builder job..."
curl -sf -X POST "$FLINK_JM/jars/$JAR_ID/run" \
  -H "Content-Type: application/json" \
  -d '{"entryClass": "st.btu.agentic.ai.playground.sla.contextbuilder.ContextBuilderJob"}'
echo " -> Context Builder submitted"

echo "Submitting Policy Gate job..."
curl -sf -X POST "$FLINK_JM/jars/$JAR_ID/run" \
  -H "Content-Type: application/json" \
  -d '{"entryClass": "st.btu.agentic.ai.playground.sla.policygate.PolicyGateJob"}'
echo " -> Policy Gate submitted"

echo "Both Flink jobs submitted."

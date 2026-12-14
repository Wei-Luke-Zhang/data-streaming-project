#!/usr/bin/env bash
# Live demo: Kafka (Docker) -> Spark Structured Streaming -> live/state.json -> replay_demo.html?live
# Usage: ./run_live.sh [SPEED]   (simulated seconds per real second; default 600 => 72 h in ~7 min)
set -euo pipefail
cd "$(dirname "$0")"
SPEED="${1:-600}"
[ -f .env ] && { set -a; . ./.env; set +a; }  # local settings, see .env.example
PY="${PY:-python3}"
DOCKER="${DOCKER:-$(command -v docker || echo /Applications/Docker.app/Contents/Resources/bin/docker)}"
export JAVA_HOME="${JAVA_HOME:-/opt/homebrew/opt/openjdk@17}"
PORT=8765

"$DOCKER" compose up -d --wait
for t in bili.comments bili.danmaku bili.dead_letter; do
  "$DOCKER" exec bili-radar-broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9094 \
    --create --if-not-exists --topic "$t" --partitions 3 --replication-factor 1 >/dev/null
done

[ -f replay_demo.html ] || "$PY" build_replay_demo.py
mkdir -p live && rm -f live/state.json
"$PY" -m http.server "$PORT" --bind 127.0.0.1 >/dev/null 2>&1 & HTTP=$!
# RECORD=path saves one frame per Spark batch and stops Spark 30 s after the stream goes quiet
"$PY" spark_job.py ${RECORD:+--record "$RECORD" --idle-exit 30} & SPARK=$!
trap 'kill $SPARK $HTTP 2>/dev/null; wait $SPARK 2>/dev/null' EXIT INT TERM

until [ -f live/state.json ]; do sleep 1; done
echo "Dashboard: http://127.0.0.1:$PORT/replay_demo.html?live"
[ -n "${NO_OPEN:-}" ] || open "http://127.0.0.1:$PORT/replay_demo.html?live" 2>/dev/null || true
sleep 3
"$PY" producer.py --speed "$SPEED"
echo "Producer finished. Spark keeps running; press Ctrl-C to stop everything."
wait $SPARK

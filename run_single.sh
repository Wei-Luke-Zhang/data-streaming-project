#!/usr/bin/env bash
# One-video live demo: Kafka (Docker) -> Spark Structured Streaming -> out/live/state.json -> replay_demo.html?live
# Usage: ./run_single.sh [SPEED]   (simulated seconds per real second; default 600 => 72 h in ~7 min)
set -euo pipefail
cd "$(dirname "$0")"
SPEED="${1:-600}"
[ -f .env ] && { set -a; . ./.env; set +a; }  # local settings, see .env.example
PY="${PY:-python3}"
export PYTHONPATH="$PWD/src"  # modules live in src/
DOCKER="${DOCKER:-$(command -v docker || echo /Applications/Docker.app/Contents/Resources/bin/docker)}"
export JAVA_HOME="${JAVA_HOME:-/opt/homebrew/opt/openjdk@17}"
PORT=8765

"$DOCKER" compose up -d --wait
for t in bili.comments bili.danmaku bili.dead_letter; do
  "$DOCKER" exec bili-radar-broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9094 \
    --create --if-not-exists --topic "$t" --partitions 3 --replication-factor 1 >/dev/null
done

[ -f out/replay_demo.html ] || "$PY" src/page_single.py
mkdir -p out/live && rm -f out/live/state.json
"$PY" -m http.server "$PORT" --bind 127.0.0.1 --directory out >/dev/null 2>&1 & HTTP=$!
# RECORD=path saves one frame per Spark batch and stops Spark 30 s after the stream goes quiet
"$PY" src/spark_single.py ${RECORD:+--record "$RECORD" --idle-exit 30} & SPARK=$!
trap 'kill $SPARK $HTTP 2>/dev/null; wait $SPARK 2>/dev/null' EXIT INT TERM

until [ -f out/live/state.json ]; do sleep 1; done
echo "Dashboard: http://127.0.0.1:$PORT/replay_demo.html?live"
[ -n "${NO_OPEN:-}" ] || open "http://127.0.0.1:$PORT/replay_demo.html?live" 2>/dev/null || true
sleep 3
"$PY" src/producer_single.py --speed "$SPEED"
echo "Producer finished. Spark keeps running; press Ctrl-C to stop everything."
wait $SPARK

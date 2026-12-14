#!/usr/bin/env bash
# Multi-video live demo: Kafka (Docker) -> Spark Structured Streaming -> out/live/multi/ -> radar_multi.html?live
# Usage: ./run_multi.sh [SPEED]   (simulated seconds per real second; default 2400 => 14 days in ~8.5 min)
set -euo pipefail
cd "$(dirname "$0")"
SPEED="${1:-2400}"
[ -f .env ] && { set -a; . ./.env; set +a; }  # local settings, see .env.example
PY="${PY:-python3}"
export PYTHONPATH="$PWD/src"  # modules live in src/
DOCKER="${DOCKER:-$(command -v docker || echo /Applications/Docker.app/Contents/Resources/bin/docker)}"
export JAVA_HOME="${JAVA_HOME:-/opt/homebrew/opt/openjdk@17}"
PORT=8766  # the one-video demo uses 8765

# batch layer (once): stream set, baselines, training data, model, offline page
"$PY" -c "import sys, paths; f = paths.DATA / 'videos.json'; f.exists() or sys.exit(f'missing {f}: shared data folder not found')"
[ -f out/cache/model.json ] || "$PY" src/train_predictor.py
[ -f out/radar_multi.html ] || "$PY" src/page_multi.py

"$DOCKER" compose up -d --wait
for t in bili.multi.comments bili.multi.danmaku bili.multi.dead_letter; do
  "$DOCKER" exec bili-radar-broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9094 \
    --create --if-not-exists --topic "$t" --partitions 3 --replication-factor 1 >/dev/null
done

rm -rf out/live/multi && mkdir -p out/live/multi
"$PY" -m http.server "$PORT" --bind 127.0.0.1 --directory out >/dev/null 2>&1 & HTTP=$!
"$PY" src/spark_multi.py & SPARK=$!
trap 'kill $SPARK $HTTP 2>/dev/null; wait $SPARK 2>/dev/null' EXIT INT TERM

until [ -f out/live/multi/state.json ]; do sleep 1; done
echo "Dashboard: http://127.0.0.1:$PORT/radar_multi.html?live"
[ -n "${NO_OPEN:-}" ] || open "http://127.0.0.1:$PORT/radar_multi.html?live" 2>/dev/null || true
sleep 3
"$PY" src/producer_multi.py --speed "$SPEED"
echo "Producer finished. Spark keeps running; press Ctrl-C to stop everything."
wait $SPARK

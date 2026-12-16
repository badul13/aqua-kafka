#!/usr/bin/env bash
# 진짜 Kafka(Docker)와 aqua-kafka 를 띄워 응답 대조 후 정리 - Docker, Java 21, Python 3 필요
set -euo pipefail
cd "$(dirname "$0")/../.."

KAFKA_PORT=19092
AQUA_PORT=19192
CONTAINER=aqua-kafka-compare
# 윈도우는 py, 그 밖은 python3
PYTHON=$(command -v py || command -v python3)
AQUA_PID=
DATA=$(mktemp -d)

cleanup() {
    if [ -n "$AQUA_PID" ]; then
        kill "$AQUA_PID" 2>/dev/null || true
        wait "$AQUA_PID" 2>/dev/null || true
    fi
    rm -rf "$DATA"
    docker rm -f -v "$CONTAINER" >/dev/null 2>&1 || true
}
trap cleanup EXIT

./gradlew --no-daemon -q installDist

# 읽기 세션 끄기 - aqua-kafka 에 없는 기능, 자리가 꽉 찬 Kafka 와 같은 동작
docker run -d --name "$CONTAINER" --memory 700m -p "127.0.0.1:$KAFKA_PORT:$KAFKA_PORT" \
    -e KAFKA_HEAP_OPTS="-Xmx256m -Xms128m" \
    -e KAFKA_NODE_ID=1 \
    -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS="PLAINTEXT://:$KAFKA_PORT,CONTROLLER://:9093" \
    -e KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://127.0.0.1:$KAFKA_PORT" \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_MAX_INCREMENTAL_FETCH_SESSION_CACHE_SLOTS=0 \
    apache/kafka:4.3.0 >/dev/null
JAVA_OPTS=-Xmx128m build/install/aqua-kafka/bin/aqua-kafka --port "$AQUA_PORT" --log-dir "$DATA" --no-dashboard &
AQUA_PID=$!

for _ in $(seq 60); do
    docker logs "$CONTAINER" 2>&1 | grep -c 'Kafka Server started' >/dev/null && break
    sleep 1
done
PYTHONUTF8=1 "$PYTHON" tools/compare/compare.py "$KAFKA_PORT" "$AQUA_PORT"

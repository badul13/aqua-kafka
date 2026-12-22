#!/usr/bin/env bash
# 진짜 Kafka 와 aqua-kafka 를 Docker 에 띄워 대조 후 정리 - Docker, Java 21, Python 3 필요
# 응답 → 정상 종료한 데이터 폴더 → 다시 켠 뒤의 응답 순서
set -euo pipefail
cd "$(dirname "$0")/../.."

KAFKA_PORT=19092
AQUA_PORT=19192
KAFKA=aqua-kafka-compare
AQUA=aqua-kafka-compare-ours
# aqua-kafka 도 같은 이미지의 자바로
IMAGE=apache/kafka:4.3.0
DATA_DIR=/var/lib/kafka/data
# 윈도우는 py, 그 밖은 python3
PYTHON=$(command -v py || command -v python3)
export PYTHONUTF8=1
OUT=$(mktemp -d)
# 토픽과 그룹 이름에 붙는 번호 - 메시지와 그룹을 동시에 비교하므로 따로
RUN=$(printf '%x' $((100000 + $(date +%s) % 100000)))
GROUPS_RUN=$(printf '%x' $((200000 + $(date +%s) % 100000)))

# Git Bash 가 컨테이너 안 경로까지 윈도우 경로로 바꾸지 않게 - 이 PC 의 경로는 host 로
docker() {
    MSYS_NO_PATHCONV=1 command docker "$@"
}
host() {
    cygpath -m "$1" 2>/dev/null || echo "$1"
}

cleanup() {
    docker rm -f -v "$KAFKA" "$AQUA" >/dev/null 2>&1 || true
    docker volume rm "$KAFKA" "$AQUA" >/dev/null 2>&1 || true
    rm -rf "$OUT"
}
trap cleanup EXIT

wait_for() {
    for _ in $(seq 240); do
        docker logs "$1" 2>&1 | grep -c "$2" >/dev/null && return
        sleep 0.25
    done
    echo "$1 기동 실패" >&2
    docker logs "$1" 2>&1 | tail -20 >&2
    return 1
}

# 인자: 보관 크기, 보관 시간, 그룹의 최대 멤버 수, 오프셋 만료 확인 간격
start() {
    # 읽기 세션 끄기 - aqua-kafka 에 없는 기능, 자리가 꽉 찬 Kafka 와 같은 동작
    docker run -d --name "$KAFKA" --memory 700m -p "127.0.0.1:$KAFKA_PORT:$KAFKA_PORT" \
        -v "$KAFKA:$DATA_DIR" \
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
        -e KAFKA_LOG_DIRS="$DATA_DIR" \
        -e KAFKA_LOG_SEGMENT_BYTES=1048576 \
        -e KAFKA_LOG_RETENTION_BYTES="$1" \
        -e KAFKA_LOG_RETENTION_MS="$2" \
        -e KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS=1000 \
        -e KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS=5 \
        -e KAFKA_OFFSETS_RETENTION_CHECK_INTERVAL_MS="$4" \
        -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=500 \
        -e KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS=100 \
        -e KAFKA_GROUP_MAX_SIZE="$3" \
        "$IMAGE" >/dev/null
    docker run -d --name "$AQUA" --memory 300m -p "127.0.0.1:$AQUA_PORT:$AQUA_PORT" \
        -v "$AQUA:$DATA_DIR" -v "$(host "$PWD")/build/install/aqua-kafka/lib:/app:ro" \
        --entrypoint java "$IMAGE" -Xmx128m -Dstdout.encoding=UTF-8 -Dstderr.encoding=UTF-8 \
        -cp '/app/*' aquakafka.Main --port "$AQUA_PORT" --bind 0.0.0.0 --advertised-host 127.0.0.1 \
        --log-dir "$DATA_DIR" --no-dashboard --log-segment-bytes 1048576 --log-retention-bytes "$1" \
        --log-retention-ms "$2" --log-retention-check-interval-ms 1000 \
        --offsets-topic-num-partitions 5 --offsets-retention-check-interval-ms "$4" \
        --group-initial-rebalance-delay-ms 500 --group-min-session-timeout-ms 100 --group-max-size "$3" >/dev/null
    wait_for "$KAFKA" 'Kafka Server started'
    wait_for "$AQUA" '브로커'
}

# 메시지와 그룹을 동시에 비교 - 인자는 스크립트 이름 둘
compare() {
    local failed=0
    "$PYTHON" "tools/compare/$1" "$KAFKA_PORT" "$AQUA_PORT" "$RUN" &
    "$PYTHON" "tools/compare/$2" "$KAFKA_PORT" "$AQUA_PORT" "$GROUPS_RUN" || failed=1
    wait $! || failed=1
    return $failed
}

./gradlew --no-daemon -q installDist

start 3000000 -1 4 600000
compare compare.py groups.py

docker stop -t 60 "$KAFKA" "$AQUA" >/dev/null
docker cp "$KAFKA:$DATA_DIR" "$(host "$OUT")/kafka" >/dev/null
docker cp "$AQUA:$DATA_DIR" "$(host "$OUT")/aqua" >/dev/null
"$PYTHON" tools/compare/files.py "$OUT/kafka" "$OUT/aqua" "$RUN" "$GROUPS_RUN"

docker rm "$KAFKA" "$AQUA" >/dev/null
start -1 3600000 2 3000
compare restart.py restart_groups.py

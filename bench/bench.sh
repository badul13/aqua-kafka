#!/usr/bin/env bash
# README 의 fsync 표 재현 - Kafka 4.3.0 과 aqua-kafka 를 같은 조건으로, 약 40분
#
# - 속도: 파티션 하나, 100바이트 메시지, acks=all, 서버와 클라이언트 각각 --cpus 2, 서버 힙 256MB
#   처리량은 최대로 보낼 때, 응답 시간은 초당 10개씩 하나하나 보낼 때 - 둘 다 예열 1회 빼고 3회의 중앙값
#   디스크 속도가 때마다 달라 두 브로커를 같이 띄워 놓고 한 번씩 번갈아 측정
# - 유실: 초당 1000개씩 쓰는 중에 꺼서 응답받고도 사라진 메시지, 3회 중 가장 많이 잃은 것 (crash.sh)
#
# 사용: Docker, Java 21 필요 - 유실은 --privileged 컨테이너로 가상 디스크를 붙임
#   bench/bench.sh                                          전부
#   bench/bench.sh speed os|second|message                  속도 하나, 3분 이내
#   bench/bench.sh crash os|second|message kafka|aqua power|kill   유실 한 번, 2분 이내
set -euo pipefail
cd "$(dirname "$0")/.."

RUNS=3
IMAGE=apache/kafka:4.3.0
# 디스크를 만들고 붙이는 도구가 있는 이미지 - Kafka 는 볼륨으로
DISK_IMAGE=eclipse-temurin:21-jre
NAME=aqua-kafka-bench
BROKERS=(kafka aqua)
MODES=(os second message)

# Git Bash 가 컨테이너 안 경로까지 윈도우 경로로 바꾸지 않게 - 이 PC 의 경로는 host 로
docker() {
    MSYS_NO_PATHCONV=1 command docker "$@"
}
host() {
    cygpath -m "$1" 2>/dev/null || echo "$1"
}
LIB="$(host "$PWD")/build/install/aqua-kafka/lib"

stop_servers() {
    docker rm -f -v "$NAME-client" "$NAME-kafka" "$NAME-aqua" >/dev/null 2>&1 || true
}

cleanup() {
    # crash.sh 가 가상 디스크를 떼고 끝나게 rm 보다 stop 먼저
    docker stop -t 20 "$NAME-crash" >/dev/null 2>&1 || true
    stop_servers
    docker network rm "$NAME" >/dev/null 2>&1 || true
    docker volume rm "$NAME" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# 방식마다 Kafka 설정 - 시간 기준은 확인하는 간격까지 정해야 동작
config() {
    case $1 in
        os) ;;
        second) echo log.flush.interval.ms=1000 log.flush.scheduler.interval.ms=1000 ;;
        message) echo log.flush.interval.messages=1 ;;
    esac
}

# 처리량을 5초쯤 재는 메시지 수
records() {
    [[ $1 == message ]] && echo 60000 || echo 600000
}

# 끄기 전에 쓰는 시간 - 리눅스가 알아서 내리는 데 30초쯤, 1초마다는 켜고 30초 뒤부터
write_seconds() {
    case $1-$2 in
        os-power) echo 65 ;;
        second-power) echo 45 ;;
        *) echo 15 ;;
    esac
}

median() {
    sort -n "$1" | awk '{ v[NR] = $1 } END { print v[int((NR + 1) / 2)] }'
}

# ── 속도 ─────────────────────────────────────────────

start_servers() {
    local one name kafka=() aqua=()
    for one in $(config "$1"); do
        name=${one%%=*}
        aqua+=("--${name//./-}" "${one#*=}")
        name=${name^^}
        kafka+=(-e "KAFKA_${name//./_}=${one#*=}")
    done
    stop_servers
    docker run -d --name "$NAME-kafka" --network "$NAME" --cpus 2 --memory 700m -v /data --user root \
        -e KAFKA_HEAP_OPTS="-Xmx256m -Xms256m" \
        -e KAFKA_NODE_ID=1 \
        -e KAFKA_PROCESS_ROLES=broker,controller \
        -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
        -e KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://$NAME-kafka:9092" \
        -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
        -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
        -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
        -e KAFKA_LOG_DIRS=/data/kafka \
        "${kafka[@]}" "$IMAGE" >/dev/null
    docker run -d --name "$NAME-aqua" --network "$NAME" --cpus 2 --memory 700m -v /data -v "$LIB:/app:ro" --user root \
        --entrypoint java "$IMAGE" -Xmx256m -Xms256m -cp '/app/*' aquakafka.Main \
        --bind 0.0.0.0 --advertised-host "$NAME-aqua" --log-dir /data/aqua --no-dashboard "${aqua[@]}" >/dev/null
    # 시간 기준은 켜고 30초 뒤부터 (log.initial.task.delay.ms)
    [[ $1 == second ]] && sleep 35 || sleep 10
    for one in "${BROKERS[@]}"; do
        client "$one" kafka-topics.sh --create --topic t --partitions 1 >/dev/null
    done
}

client() {
    docker run --rm --name "$NAME-client" --network "$NAME" --cpus 2 --memory 500m \
        -e KAFKA_HEAP_OPTS=-Xmx256m --entrypoint "/opt/kafka/bin/$2" "$IMAGE" --bootstrap-server "$NAME-$1:9092" "${@:3}"
}

# 인자: 브로커, 메시지 수, 초당 개수(-1 은 최대로), linger.ms
send() {
    client "$1" kafka-producer-perf-test.sh --topic t --record-size 100 --num-records "$2" --throughput "$3" \
        --command-property acks=all linger.ms="$4" | tail -1
}

throughput() {
    send "$1" "$2" -1 5 | sed -E 's/.* ([0-9]+)(\.[0-9]+)? records\/sec.*/\1/'
}

latency() {
    send "$1" 50 10 0 | sed -E 's/.* ([0-9]+) ms 50th.*/\1/'
}

speed() {
    local broker
    start_servers "$1"
    for broker in "${BROKERS[@]}"; do
        throughput "$broker" "$(records "$1")" >/dev/null
    done
    for _ in $(seq "$RUNS"); do
        for broker in "${BROKERS[@]}"; do
            throughput "$broker" "$(records "$1")" >> "$OUT/$broker-rate"
            latency "$broker" >> "$OUT/$broker-latency"
        done
    done
    for broker in "${BROKERS[@]}"; do
        echo "속도 $1 $broker | 초당 $(median "$OUT/$broker-rate")개 | 응답 $(median "$OUT/$broker-latency")ms |" \
            "$(paste -sd' ' "$OUT/$broker-rate") | $(paste -sd' ' "$OUT/$broker-latency")"
        rm "$OUT/$broker-rate" "$OUT/$broker-latency"
    done
    stop_servers
}

# ── 유실 ─────────────────────────────────────────────

# 인자: 방식, 브로커, power|kill
crash() {
    local result
    # 끄는 시각은 매번 조금씩 다르게, 설정은 띄어쓰기로 나눠 전달
    # shellcheck disable=SC2046
    result=$(docker run --rm --name "$NAME-crash" --privileged --memory 1200m -e KAFKA_HEAP_OPTS=-Xmx128m \
        -e LOG_DIR=/tmp/logs -v "$NAME:/opt/kafka:ro" -v "$LIB:/app:ro" -v "$(host "$PWD")/bench:/bench:ro" \
        "$DISK_IMAGE" bash /bench/crash.sh "$2" "$3" "$(($(write_seconds "$1" "$3") + RANDOM % 8)).$((RANDOM % 10))" \
        $(config "$1"))
    awk -v what="$*" '{ printf "유실 %s | 응답 %d개 | 유실 %d개 | 마지막 %.1f초치\n", what, $1, $2, $3 / 1000 }' <<<"$result"
}

# ── 실행 ─────────────────────────────────────────────

OUT=$(mktemp -d)
trap 'cleanup; rm -rf "$OUT"' EXIT

[[ -d $LIB ]] || ./gradlew --no-daemon -q installDist
docker network create "$NAME" >/dev/null
# 이미지에 든 Kafka 가 빈 볼륨에 복사됨
docker run --rm -v "$NAME:/opt/kafka" --entrypoint true "$IMAGE"

if [[ $# -gt 0 ]]; then
    "$@"
    exit
fi
for mode in "${MODES[@]}"; do
    speed "$mode"
done
for _ in $(seq "$RUNS"); do
    for broker in "${BROKERS[@]}"; do
        for mode in "${MODES[@]}"; do
            crash "$mode" "$broker" power
        done
        crash os "$broker" kill
    done
done

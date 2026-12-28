#!/usr/bin/env bash
# 쓰는 중에 브로커를 갑자기 끄고, 응답받은 메시지가 남아 있는지 확인 - bench.sh 가 컨테이너 안에서 실행
#
# 전원 차단 - ext4 를 저널까지 버리며 멈추는 것으로 대신함 (EXT4_IOC_SHUTDOWN), 디스크까지 안 내려간 내용은 사라짐
# 강제 종료 - 브로커 프로세스만 kill -9
#
# 인자: kafka|aqua  power|kill  <쓰는 시간(초)>  [Kafka 설정=값 ...]
# 출력: <응답받은 수> <그중 사라진 수> <사라진 구간(ms)>
set -euo pipefail

BROKER=$1 CRASH=$2 WRITE_SECONDS=$3
CONFIG=("${@:4}")
RATE=1000
DISK=/disk.img
DATA=/data
KAFKA=/opt/kafka/bin
SERVER=(--bootstrap-server localhost:9092)
LOOP=

stop_all() {
    pkill -9 java || true
    while pgrep java >/dev/null; do sleep 0.1; done
}

cleanup() {
    stop_all
    umount "$DATA" 2>/dev/null || true
    [[ -z $LOOP ]] || losetup -d "$LOOP"
}
trap cleanup EXIT

prepare_disk() {
    truncate -s 1G "$DISK"
    mkfs.ext4 -q -F "$DISK"
    LOOP=$(losetup -f --show "$DISK")
    mkdir -p "$DATA"
    mount "$LOOP" "$DATA"
}

prepare_kafka() {
    cp /opt/kafka/config/server.properties /tmp/server.properties
    printf '%s\n' "log.dirs=$DATA/kafka" "${CONFIG[@]}" >> /tmp/server.properties
    "$KAFKA/kafka-storage.sh" format --standalone -t "$("$KAFKA/kafka-storage.sh" random-uuid)" \
        -c /tmp/server.properties >/dev/null
}

# aqua-kafka 의 옵션 이름은 Kafka 설정에서 '.' 만 '-' 로
start() {
    if [[ $BROKER == kafka ]]; then
        KAFKA_HEAP_OPTS="-Xmx256m -Xms128m" "$KAFKA/kafka-server-start.sh" /tmp/server.properties \
            >/tmp/broker.log 2>&1 &
    else
        local options=() one name
        for one in "${CONFIG[@]}"; do
            name=${one%%=*}
            options+=("--${name//./-}" "${one#*=}")
        done
        java -Xmx128m -cp '/app/*' aquakafka.Main --log-dir "$DATA/aqua" --no-dashboard "${options[@]}" \
            >/tmp/broker.log 2>&1 &
    fi
    disown
    for _ in $(seq 60); do
        "$KAFKA/kafka-topics.sh" "${SERVER[@]}" --list >/dev/null 2>&1 && return
        sleep 0.5
    done
    echo "$BROKER 기동 실패" >&2
    tail -20 /tmp/broker.log >&2
    return 1
}

write() {
    "$KAFKA/kafka-topics.sh" "${SERVER[@]}" --create --topic t --partitions 1 >/dev/null
    # 오래 켜 둔 브로커처럼 - 막 만든 설정 파일까지 사라지면 Kafka 는 다시 켜지지 않음
    sync -f "$DATA"
    "$KAFKA/kafka-verifiable-producer.sh" "${SERVER[@]}" --topic t --throughput "$RATE" --acks -1 \
        >/tmp/producer.log 2>&1 &
    disown
    sleep "$WRITE_SECONDS"
}

crash() {
    if [[ $CRASH == power ]]; then
        # 2 = 저널도 내리지 않음 (EXT4_GOING_FLAGS_NOLOGFLUSH)
        perl -MFcntl -e 'sysopen(D, $ARGV[0], O_RDONLY) or die "$!";
            my $flags = pack("L", 2); defined(ioctl(D, 0x8004587D, $flags)) or die "$!"' "$DATA"
        stop_all
        umount "$DATA"
        mount "$LOOP" "$DATA"
    else
        stop_all
    fi
}

# 응답받은 메시지마다 같은 오프셋에 같은 값이 있는지
compare() {
    "$KAFKA/kafka-console-consumer.sh" "${SERVER[@]}" --topic t --partition 0 --offset earliest --timeout-ms 5000 \
        --formatter-property print.offset=true 2>/dev/null >/tmp/left || true
    perl -e '
        open(LEFT, "/tmp/left"); open(SENT, "/tmp/producer.log");
        while (<LEFT>) { $left{$1} = $2 if /^Offset:(\d+)\t(\d+)$/ }
        while (<SENT>) {
            next unless /"timestamp":(\d+),"name":"producer_send_success",.*"value":"(\d+)","offset":(\d+)/;
            $acked++; $last = $1; $kept //= $1;
            if (($left{$3} // -1) == $2) { $kept = $1 } else { $lost++ }
        }
        printf "%d %d %d\n", $acked, $lost, $lost ? $last - $kept : 0'
}

prepare_disk
[[ $BROKER == aqua ]] || prepare_kafka
start
write
crash
start
compare

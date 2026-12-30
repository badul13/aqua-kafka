# aqua-kafka

Kafka 브로커를 Java로 직접 구현해 **클라이언트와 브로커가 주고받는 것을 그대로 들여다보는** 프로젝트.

Java로 만든 Kafka 4.3.0 호환 브로커로, `kcat` 이나 `kafka-console-consumer.sh` 같은 Kafka 클라이언트가 그대로 접속되고 메시지도 Kafka 와 같은 형식의 파일로 저장합니다.<br>
브로커 여러 대로 클러스터를 구성할 수 있고, 리더가 죽으면 다른 브로커가 이어받습니다.

![대시보드](docs/dashboard.gif)

브로커 3대 중 1대를 강제 종료했다가 다시 켜는 화면

- 왼쪽: 접속한 클라이언트와 보낸 요청
- 가운데: 선택한 요청과 응답의 필드, 값, 바이트
- 오른쪽: 브로커별 리더 파티션, 컨슈머 그룹의 담당 파티션, 토픽에 쌓인 메시지와 읽은 위치

## 실행

```bash
docker build -t aqua-kafka .
docker run -p 9092:9092 -p 8080:8080 aqua-kafka
```

대시보드: http://localhost:8080<br>
Docker 없이 실행하려면 Java 21 이상과 Node 에서 `./gradlew run` 을 사용하세요.

다른 터미널에서 접속:

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders --partitions 3
kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --group billing --from-beginning
```

같은 그룹으로 컨슈머를 하나 더 띄우면 파티션을 나눠 맡고, 하나를 끄면 남은 컨슈머가 이어받습니다.

### 클러스터

브로커 3대 실행 예시. `--node-id`, `--log-dir`, `--dashboard-port` 는 브로커마다 다르게 지정합니다.

```bash
./gradlew installDist
build/install/aqua-kafka/bin/aqua-kafka --node-id 1 --log-dir data/1 --dashboard-port 8081 \
  --controller-quorum-voters 1@localhost:9092,2@localhost:9093,3@localhost:9094
```

`--replication-factor 3` 으로 토픽을 만들고 브로커 하나를 끄면 바뀐 리더가 대시보드에 표시됩니다.

## 지원하는 것

토픽 생성·조회·삭제와 파티션 추가, 메시지 쓰기와 읽기, 멱등 프로듀서, 컨슈머 그룹, 보관 기간이 지난 로그 삭제, 복제와 리더 선출을 지원합니다. 전체 요청은 [Api](src/main/java/aquakafka/protocol/Api.java) 에 있습니다.

트랜잭션, compaction, 인증은 없습니다. 토픽별 설정은 조회만 지원합니다. 컨슈머 그룹은 `classic` 프로토콜만 지원하고, snappy·lz4·zstd 로 압축한 메시지는 내용 검사 없이 저장합니다.

Kafka 4.3.0 과 응답·저장 파일 비교: `bash tools/compare/run.sh`

## 동작 방식

### 요청 처리

스레드는 접속 수락 1개, 네트워크 3개, 요청 처리 8개로 Kafka 기본값과 같습니다. 같은 접속의 요청은 한 번에 하나씩 순서대로 처리합니다.

코드: [SocketServer](src/main/java/aquakafka/network/SocketServer.java), [Processor](src/main/java/aquakafka/network/Processor.java)

### 메시지 저장

메시지는 파티션마다 로그 파일 끝에 이어 쓰고, 파일이 1GB 를 넘으면 새 파일을 만듭니다. 오프셋으로 위치를 찾는 인덱스는 4KB 마다 하나씩 기록합니다.

비정상 종료 후 다시 켜면 마지막으로 `fsync` 한 위치부터 검사하고, 깨진 메시지가 나오면 그 뒤를 잘라 냅니다.

코드: [PartitionLog](src/main/java/aquakafka/storage/PartitionLog.java), [LogLoader](src/main/java/aquakafka/storage/LogLoader.java)

### 컨슈머 그룹

그룹마다 코디네이터 브로커가 하나씩 있습니다. 멤버가 들어오거나 나가면 리밸런싱을 시작하고, 리더로 뽑힌 컨슈머가 파티션을 나누면 코디네이터가 그 결과를 멤버들에게 전달합니다.

그룹 정보와 오프셋은 `__consumer_offsets` 토픽에 저장합니다. 코디네이터가 바뀌면 새 브로커가 이 토픽을 읽어 그룹을 복구합니다.

코드: [GroupCoordinator](src/main/java/aquakafka/group/GroupCoordinator.java), [GroupShard](src/main/java/aquakafka/group/GroupShard.java)

### 복제와 리더 선출

팔로워는 컨슈머처럼 리더에게 Fetch 요청을 보내 메시지를 복제합니다. ISR 전체에 복제된 메시지만 컨슈머가 읽을 수 있고, `acks=all` 요청에도 그때 응답합니다.

토픽과 브로커 상태는 KRaft 투표로 뽑힌 컨트롤러가 관리합니다. 리더가 죽으면 컨트롤러가 ISR 에서 새 리더를 고르고, 죽었던 브로커가 돌아오면 복제되지 않은 메시지를 버리고 새 리더를 따라갑니다.

ISR 이 전부 죽으면 마지막까지 남아 있던 브로커가 돌아올 때까지 리더가 없습니다. ELR 은 지원하지 않습니다.

코드: [Replica](src/main/java/aquakafka/replica/Replica.java), [Quorum](src/main/java/aquakafka/raft/Quorum.java), [Controller](src/main/java/aquakafka/cluster/Controller.java)

## fsync

`fsync` 설정별 처리량과 전원 차단 시 유실. 기본값은 Kafka 와 같이 OS 에 맡깁니다.

| 설정 | | 초당 메시지 | 응답 시간 | 전원 차단 시 유실 |
|---|---|---:|---:|---:|
| 기본값 | Kafka | 18.6만 | 3ms | 27.5초 |
| | aqua-kafka | 21.0만 | 3ms | 25.7초 |
| `log.flush.interval.ms=1000` | Kafka | 19.8만 | 4ms | 1.7초 |
| | aqua-kafka | 19.7만 | 3ms | 1.8초 |
| `log.flush.interval.messages=1` | Kafka | 2.2만 | 9ms | 없음 |
| | aqua-kafka | 2.4만 | 7ms | 없음 |

`log.flush.interval.ms` 는 `log.flush.scheduler.interval.ms` 도 설정해야 동작하고, 둘 다 1000 이면 `fsync` 는 2초에 한 번 실행됩니다.<br>
브로커 프로세스만 강제 종료하면 기본값에서도 유실이 없습니다.

i5-1240P 에서 브로커와 클라이언트를 각각 Docker `--cpus 2` 로 띄우고, 100바이트 메시지를 파티션 하나에 `acks=all` 로 전송.<br>
처리량은 최대 속도로, 응답 시간은 초당 10개씩 보내 3회의 중앙값으로, 유실은 초당 1,000개씩 쓰는 중에 끊어 3회 중 최댓값으로 측정.<br>
전원 차단은 가상 디스크의 파일시스템을 강제로 중단시켜 재현. `bash bench/bench.sh` 로 다시 잴 수 있습니다.

코드: [FlushConfig](src/main/java/aquakafka/storage/FlushConfig.java), [PartitionLog](src/main/java/aquakafka/storage/PartitionLog.java)

## 옵션

Kafka 에 있는 설정은 이름의 `.` 을 `-` 로 바꿔 씁니다. `docker run` 에서는 이미지 이름 뒤에, Gradle 에서는 `--args` 안에 적습니다.

```bash
docker run -p 9092:9092 -p 8080:8080 -v aqua-data:/data aqua-kafka --topic orders:3
./gradlew run --args="--topic orders:3 --topic payments:6"
```

<details>
<summary>전체 옵션</summary>

- 서버: `--port` `--bind` `--advertised-host` `--dashboard-port` `--dashboard-bind` `--no-dashboard` `--help`
- 토픽: `--topic` `--num-partitions` `--auto-create-topics-enable`
- 저장: `--log-dir` `--log-segment-bytes` `--log-roll-ms` `--log-retention-bytes` `--log-retention-ms` `--log-retention-check-interval-ms`
- fsync: `--log-flush-interval-messages` `--log-flush-interval-ms` `--log-flush-scheduler-interval-ms`
- 컨슈머 그룹: `--offsets-topic-num-partitions` `--offsets-topic-replication-factor` `--offsets-retention-minutes` `--offsets-retention-check-interval-ms` `--group-initial-rebalance-delay-ms` `--group-min-session-timeout-ms` `--group-max-session-timeout-ms` `--group-max-size`
- 클러스터: `--node-id` `--controller-quorum-voters` `--cluster-id` `--broker-heartbeat-interval-ms` `--broker-session-timeout-ms` `--leader-imbalance-check-interval-seconds`
- 복제: `--default-replication-factor` `--min-insync-replicas` `--replica-lag-time-max-ms`

</details>

## 라이선스

MIT

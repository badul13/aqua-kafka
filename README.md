# aqua-kafka

Kafka 브로커를 Java로 직접 구현해 **클라이언트와 브로커가 주고받는 것을 그대로 들여다보는** 프로젝트.

![대시보드](docs/dashboard.gif)

`kafka-topics.sh` 로 토픽을 만들고 `kcat` 으로 조회하는 화면

- 왼쪽: 접속한 클라이언트와 보낸 요청
- 가운데: 고른 요청과 응답을 필드·값·바이트로 풀어 놓은 것
- 오른쪽: 컨슈머 그룹의 멤버마다 맡은 파티션, 토픽에 쌓이는 메시지와 읽은 위치

## 현재 상태

- `kcat`, `kafka-topics.sh` 같은 Kafka 클라이언트가 그대로 접속
- 토픽 조회·생성·자동 생성
- 메시지 쓰기·읽기, 새 메시지가 올 때까지 기다리는 읽기, 재전송된 중복 걸러내기
- 메시지는 Kafka 와 같은 형식의 파일로 저장, 파일이 차면 새 파일로 나누고 색인으로 위치 찾기
- 강제 종료 후 다시 켜면 디스크에 다 못 쓴 부분만 검사해 깨진 끝을 잘라 냄
- 보관 기간이나 크기를 넘긴 오래된 파일 삭제
- 컨슈머 그룹 - 파티션 나눠 갖기, 하나가 끊기면 나머지가 이어받기, 읽은 위치 저장
- 그룹과 읽은 위치도 Kafka 와 같은 형식으로 `__consumer_offsets` 에 저장, 다시 켜도 이어서
- 파티션을 다시 나누는 과정과 이유, 소비자마다 남은 메시지 수를 대시보드에 표시
- Kafka 4.3.0 기준, 같은 요청을 양쪽에 보내 응답과 저장된 파일을 대조하며 진행
- 스레드 구조는 Kafka 와 같은 접속 수락 · 통신 · 요청 처리 분리
- 새 그룹 방식(`group.protocol=consumer`)은 아직 - 기본값인 `classic` 만
- 같은 키의 옛 메시지를 지우는 기능(compaction) 없음 - `__consumer_offsets` 는 계속 커짐

## 빌드 / 실행

Java 21 이상, 대시보드 빌드에는 Node 필요

```bash
./gradlew build        # 빌드와 테스트
./gradlew run          # 실행 (브로커 9092, 대시보드 http://localhost:8080)
```

토픽을 미리 만들어 두고 실행:

```bash
./gradlew run --args="--topic orders:3 --topic payments:6"
```

다른 터미널에서 접속:

```bash
kcat -b localhost:9092 -L
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic invoices --partitions 4
kafka-console-producer.sh --bootstrap-server localhost:9092 --topic invoices
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic invoices --group billing --from-beginning
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group billing
```

같은 그룹으로 소비자를 하나 더 띄우면 파티션을 나눠 갖고, 하나를 끄면 남은 쪽이 이어받음

옵션: `--port` `--bind` `--advertised-host` `--topic` `--num-partitions` `--auto-create-topics-enable` `--offsets-topic-num-partitions` `--offsets-retention-minutes` `--offsets-retention-check-interval-ms` `--group-initial-rebalance-delay-ms` `--group-min-session-timeout-ms` `--group-max-session-timeout-ms` `--group-max-size` `--node-id` `--log-dir` `--log-segment-bytes` `--log-roll-ms` `--log-retention-bytes` `--log-retention-ms` `--log-retention-check-interval-ms` `--dashboard-port` `--dashboard-bind` `--no-dashboard` `--help`

## 라이선스

MIT

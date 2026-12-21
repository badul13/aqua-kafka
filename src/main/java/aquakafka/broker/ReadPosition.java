package aquakafka.broker;

/**
 * 소비자가 읽고 있는 자리
 *
 * @param offset 다음에 읽을 오프셋 - 그 앞까지는 받아 감
 */
public record ReadPosition(String topic, int partition, long offset) {
}

package aquakafka.protocol;

/** 레코드 배치의 고정된 크기와 비트 - 저장과 화면이 같이 사용 (DefaultRecordBatch) */
public final class BatchFormat {

    public static final int HEADER_SIZE = 61;
    /** BatchLength 에 들어가지 않는 앞부분 - BaseOffset 과 BatchLength 자신 */
    public static final int PREFIX_SIZE = 12;
    public static final int COMPRESSION_MASK = 0x07;

    private BatchFormat() {
    }
}

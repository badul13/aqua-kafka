package aquakafka.group;

/** 파티션을 다시 나누게 된 이유 */
public enum Cause {
    /** 새 멤버, 껐다 켠 고정 멤버 */
    JOINED,
    /** 있던 멤버의 재참가 - 구독·나누는 방식·맡은 파티션 중 하나가 바뀜, 리더는 바뀐 것이 없어도 */
    REJOINED,
    /** 스스로 나감 */
    LEFT,
    /** 하트비트가 끊김 */
    EXPIRED,
    /** 맡은 파티션을 묻지 않음 */
    UNSYNCED,
    /** 재시작하면서 최대 멤버 수가 줄어듦 */
    OVERSIZED,
    /** 배정을 저장하지 못함 */
    UNSAVED
}

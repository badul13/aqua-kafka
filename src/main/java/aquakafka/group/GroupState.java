package aquakafka.group;

/** 그룹의 단계 (ClassicGroupState) */
enum GroupState {
    /** 멤버 없음 - 커밋한 오프셋만 남아 있을 수 있음 */
    EMPTY("Empty"),
    /** 멤버들이 다시 참가하기를 기다림 */
    PREPARING_REBALANCE("PreparingRebalance"),
    /** 다 모임 - 리더가 파티션을 나눠 오기를 기다림 */
    COMPLETING_REBALANCE("CompletingRebalance"),
    /** 각자 맡은 파티션을 읽는 중 */
    STABLE("Stable");

    private final String label;

    GroupState(String label) {
        this.label = label;
    }

    /** 응답에 적는 이름 */
    @Override
    public String toString() {
        return label;
    }
}

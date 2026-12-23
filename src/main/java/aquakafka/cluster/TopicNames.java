package aquakafka.cluster;

import java.util.Set;

/** 토픽 이름 규칙 - Topic.java 그대로 */
public final class TopicNames {

    /** KRaft 내부 로그 이름 - 생성 금지 */
    public static final String CLUSTER_METADATA = "__cluster_metadata";

    /** 그룹과 커밋한 오프셋이 저장되는 곳 */
    public static final String CONSUMER_OFFSETS = "__consumer_offsets";

    private static final Set<String> INTERNAL =
            Set.of(CONSUMER_OFFSETS, "__transaction_state", "__share_group_state");
    private static final int MAX_LENGTH = 249;

    private TopicNames() {
    }

    /** 문제없으면 null */
    public static String problem(String name) {
        String reason = null;
        if (name.isEmpty()) {
            reason = "the empty string is not allowed";
        } else if (name.equals(".")) {
            reason = "'.' is not allowed";
        } else if (name.equals("..")) {
            reason = "'..' is not allowed";
        } else if (name.length() > MAX_LENGTH) {
            reason = "the length of '" + name + "' is longer than the max allowed length " + MAX_LENGTH;
        } else if (!name.chars().allMatch(TopicNames::legal)) {
            reason = "'" + name + "' contains one or more characters other than ASCII alphanumerics, '.', '_' and '-'";
        }
        return reason == null ? null : "Topic name is invalid: " + reason;
    }

    private static boolean legal(int c) {
        return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-';
    }

    public static boolean internal(String name) {
        return INTERNAL.contains(name);
    }

    /** '.' 과 '_' 만 다른 이름은 지표 이름에서 겹침 - 동시 존재 금지 */
    static String unified(String name) {
        return name.replace('.', '_');
    }
}

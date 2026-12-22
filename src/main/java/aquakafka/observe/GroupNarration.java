package aquakafka.observe;

import aquakafka.protocol.ConsumerProtocol;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** 컨슈머 그룹 요청의 설명 */
final class GroupNarration {

    /** 번호를 모두 적을 파티션 수 - 넘으면 개수만 */
    private static final int LISTED = 5;

    private GroupNarration() {
    }

    private static Narration about(String group, String question, String answer, boolean refused) {
        return about(group, List.of(), question, answer, refused);
    }

    private static Narration about(String group, List<String> topics, String question, String answer,
                                   boolean refused) {
        return new Narration(question, answer, group, topics.stream().limit(Narration.MAX_TOPICS).toList(), false,
                refused);
    }

    static Narration findCoordinator(Struct request, Struct response) {
        String question = request.int8("KeyType") == 0 ? "그룹 담당 브로커 조회" : "담당 브로커 조회";
        List<Struct> found = response.has("Coordinators") ? response.structs("Coordinators") : List.of(response);
        if (found.size() != 1) {
            return tally(found, question, "모두 찾음", "찾지 못함");
        }
        Struct one = found.getFirst();
        String key = one.has("Key") ? one.string("Key") : request.string("Key");
        int error = one.int16("ErrorCode");
        return about(key, question, error == 0 ? "브로커 " + one.int32("NodeId") : Narration.reason(error), error != 0);
    }

    /** 여러 개를 한꺼번에 물은 요청 */
    private static Narration tally(List<Struct> results, String question, String allDone, String failing) {
        long failed = results.stream().filter(result -> result.int16("ErrorCode") != 0).count();
        return about(null, question, results.isEmpty() ? "대상 없음" : failed == 0 ? allDone
                : failed + "개 " + failing, failed > 0);
    }

    static Narration join(Struct request, Struct response) {
        String group = request.string("GroupId");
        int error = response.int16("ErrorCode");
        if (error == ErrorCode.MEMBER_ID_REQUIRED.code()) {
            // 처음 온 클라이언트의 정상 순서 - 거절 아님
            return about(group, "그룹 참가", "멤버 번호 발급", false);
        }
        if (error != 0) {
            return about(group, "그룹 참가", Narration.reason(error), true);
        }
        boolean leads = response.string("MemberId").equals(response.string("Leader"));
        return about(group, "그룹 참가", "세대 " + response.int32("GenerationId")
                + (leads ? " · 리더로 참가" : " · 참가 완료"), false);
    }

    static Narration sync(Struct request, Struct response) {
        String question = request.structs("Assignments").isEmpty() ? "맡을 파티션 조회" : "나눈 파티션 전달";
        String group = request.string("GroupId");
        int error = response.int16("ErrorCode");
        if (error != 0) {
            return about(group, question, Narration.reason(error), true);
        }
        List<Struct> assigned = ConsumerProtocol.assigned(response.bytes("Assignment"));
        List<String> topics = assigned.stream().map(topic -> topic.string("Topic")).distinct().toList();
        List<Integer> partitions = assigned.stream().flatMap(topic -> topic.int32s("Partitions").stream()).toList();
        String answer = partitions.isEmpty() ? "맡은 파티션 없음"
                : topics.size() == 1 && partitions.size() <= LISTED ? "파티션 " + listed(partitions) + " 담당"
                : "파티션 " + partitions.size() + "곳 담당";
        return about(group, topics, question, answer, false);
    }

    private static String listed(List<Integer> partitions) {
        return partitions.stream().sorted().map(String::valueOf).collect(Collectors.joining(", "));
    }

    static Narration heartbeat(Struct request, Struct response) {
        int error = response.int16("ErrorCode");
        boolean rebalancing = error == ErrorCode.REBALANCE_IN_PROGRESS.code();
        String answer = error == 0 ? "정상" : rebalancing ? "다시 나누는 중 · 재참가 필요" : Narration.reason(error);
        return about(request.string("GroupId"), "그룹 연결 유지", answer, error != 0 && !rebalancing);
    }

    static Narration leave(Struct request, Struct response) {
        String group = request.string("GroupId");
        int error = response.int16("ErrorCode");
        List<Struct> members = response.has("Members") ? response.structs("Members") : List.of();
        if (error == 0 && members.size() > 1) {
            Narration all = tally(members, "멤버 " + members.size() + "명 제외", "완료", "제외 실패");
            return about(group, all.question(), all.answer(), all.refused());
        }
        int first = response.firstError();
        return about(group, "그룹 탈퇴", first == 0 ? "완료" : Narration.reason(first), first != 0);
    }

    /** @param unchanged 지난번 커밋과 같은 내용 */
    static Narration commit(Struct request, Struct response, boolean unchanged) {
        Map<List<Object>, Long> asked = new HashMap<>();
        for (Struct topic : request.structs("Topics")) {
            for (Struct partition : topic.structs("Partitions")) {
                asked.put(List.of(topic.string("Name"), topic.uuid("TopicId"), partition.int32("PartitionIndex")),
                        partition.int64("CommittedOffset"));
            }
        }
        String group = request.string("GroupId");
        List<Struct> topics = response.structs("Topics");
        String question = "읽은 위치 저장";
        List<Struct> partitions = partitions(topics);
        List<String> names = names(topics);
        if (partitions.stream().anyMatch(partition -> partition.int16("ErrorCode") != 0)) {
            return about(group, names, question, failure(partitions), true);
        }
        String answer = "대상 없음";
        if (unchanged) {
            answer = "지난번과 같음";
        } else if (partitions.size() == 1) {
            int index = partitions.getFirst().int32("PartitionIndex");
            answer = "파티션 " + index + " · 오프셋 " + asked.values().iterator().next();
        } else if (!partitions.isEmpty()) {
            answer = "파티션 " + partitions.size() + "곳 완료";
        }
        return about(group, names, question, answer, false);
    }

    private static List<Struct> partitions(List<Struct> topics) {
        return topics.stream().flatMap(topic -> topic.structs("Partitions").stream()).toList();
    }

    /** 번호로만 물은 모르는 토픽은 이름 없음 */
    private static List<String> names(List<Struct> topics) {
        return topics.stream().map(topic -> topic.string("Name")).filter(name -> name != null && !name.isEmpty())
                .distinct().toList();
    }

    /** 모두 같은 이유면 그 이유, 아니면 실패한 수 */
    private static String failure(List<Struct> partitions) {
        List<Integer> errors = partitions.stream().map(partition -> partition.int16("ErrorCode")).distinct().toList();
        if (errors.size() == 1) {
            return Narration.reason(errors.getFirst());
        }
        long failed = partitions.stream().filter(partition -> partition.int16("ErrorCode") != 0).count();
        return "파티션 " + partitions.size() + "곳 중 " + failed + "곳 실패";
    }

    static Narration fetch(Struct request, Struct response) {
        String question = "읽은 위치 조회";
        List<Struct> groups = response.has("Groups") ? response.structs("Groups") : List.of(response);
        Struct only = groups.size() == 1 ? groups.getFirst() : null;
        String group = only == null ? null : only.has("GroupId") ? only.string("GroupId") : request.string("GroupId");
        int error = response.firstError();
        List<Struct> topics = new ArrayList<>();
        for (Struct one : groups) {
            if (one.has("Topics")) {
                topics.addAll(one.structs("Topics"));
            }
        }
        List<Struct> partitions = partitions(topics);
        if (error != 0) {
            return about(group, names(topics), question,
                    partitions.isEmpty() ? Narration.reason(error) : failure(partitions), true);
        }
        List<Struct> saved = partitions.stream().filter(partition -> partition.int64("CommittedOffset") >= 0).toList();
        String answer;
        if (saved.isEmpty()) {
            answer = "저장한 위치 없음";
        } else if (partitions.size() == 1) {
            answer = "파티션 " + saved.getFirst().int32("PartitionIndex") + " · 오프셋 "
                    + saved.getFirst().int64("CommittedOffset");
        } else {
            answer = "파티션 " + partitions.size() + "곳" + (saved.size() == partitions.size() ? ""
                    : " 중 " + saved.size() + "곳에 저장됨");
        }
        return about(group, names(topics), question, answer, false);
    }

    static Narration deleteOffsets(Struct request, Struct response) {
        String question = "읽은 위치 삭제";
        String group = request.string("GroupId");
        int error = response.int16("ErrorCode");
        if (error != 0) {
            return about(group, question, Narration.reason(error), true);
        }
        List<Struct> topics = response.structs("Topics");
        List<Struct> partitions = partitions(topics);
        boolean failed = response.firstError() != 0;
        return about(group, names(topics), question, failed ? failure(partitions)
                : "파티션 " + partitions.size() + "곳 완료", failed);
    }

    static Narration describe(Struct response) {
        List<Struct> groups = response.structs("Groups");
        if (groups.size() != 1) {
            return tally(groups, "그룹 " + groups.size() + "개 조회", "모두 있음", "조회 실패");
        }
        Struct group = groups.getFirst();
        int error = group.int16("ErrorCode");
        // 옛 버전은 없는 그룹도 오류 없이 답함
        boolean missing = error == 0 && group.string("GroupState").equals("Dead");
        return about(group.string("GroupId"), "그룹 조회", missing ? Narration.reason(ErrorCode.GROUP_ID_NOT_FOUND.code())
                : error != 0 ? Narration.reason(error)
                : group.string("GroupState") + " · 멤버 " + group.structs("Members").size() + "명", missing || error != 0);
    }

    static Narration list(Struct response) {
        return about(null, "전체 그룹 조회", "그룹 " + response.structs("Groups").size() + "개", false);
    }

    static Narration delete(Struct response) {
        List<Struct> results = response.structs("Results");
        if (results.size() != 1) {
            return tally(results, "그룹 " + results.size() + "개 삭제", "모두 완료", "거절");
        }
        int error = results.getFirst().int16("ErrorCode");
        return about(results.getFirst().string("GroupId"), "그룹 삭제", error == 0 ? "완료" : Narration.reason(error),
                error != 0);
    }
}

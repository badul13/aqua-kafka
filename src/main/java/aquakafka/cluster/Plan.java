package aquakafka.cluster;

import aquakafka.protocol.Struct;
import aquakafka.storage.KeyValue;

import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * 요청 하나를 어떻게 할지 - 컨트롤러가 records 를 저장한 뒤에 response 로 답함 (ControllerResult)
 *
 * @param records 저장할 기록 - 바꿀 것이 없으면 빈 목록
 */
record Plan(Struct response, List<KeyValue> records) {

    /** 두 번 이상 적힌 것 - 어느 쪽이 맞는지 알 수 없어 모두 거절할 대상 */
    static <T> Set<T> repeated(Collection<T> asked) {
        Set<T> seen = new HashSet<>();
        Set<T> repeated = new LinkedHashSet<>();
        for (T one : asked) {
            if (!seen.add(one)) {
                repeated.add(one);
            }
        }
        return repeated;
    }
}

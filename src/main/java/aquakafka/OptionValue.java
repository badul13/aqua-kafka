package aquakafka;

import aquakafka.Options.Invalid;
import aquakafka.raft.Voter;

import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

/** 옵션 하나에 적힌 값 - 잘못 적혔으면 옵션 이름과 함께 알림 */
record OptionValue(String option, String text) {

    int number(int min, int max) {
        return (int) between(min, max);
    }

    int atLeast(int min) {
        return number(min, Integer.MAX_VALUE);
    }

    long longAtLeast(long min) {
        return between(min, Long.MAX_VALUE);
    }

    private long between(long min, long max) {
        try {
            long number = Long.parseLong(text);
            if (number >= min && number <= max) {
                return number;
            }
        } catch (NumberFormatException e) {
            // 아래에서 같은 문구로
        }
        throw new Invalid(option + " 범위 " + min + "~" + max + ": " + text);
    }

    /** -1 은 무제한, 0 은 Kafka 도 거절 */
    long retentionMillis() {
        long millis = longAtLeast(-1);
        if (millis == 0) {
            throw new Invalid(option + " 값은 -1 또는 1 이상: " + text);
        }
        return millis;
    }

    boolean bool() {
        return switch (text) {
            case "true" -> true;
            case "false" -> false;
            default -> throw new Invalid(option + " 값은 true 또는 false: " + text);
        };
    }

    Path path() {
        try {
            return Path.of(text);
        } catch (InvalidPathException e) {
            throw new Invalid(option + " 경로 오류: " + text);
        }
    }

    /** 번호순 - 브로커마다 다른 순서로 적어도 같은 클러스터 */
    List<Voter> voters() {
        try {
            List<Voter> voters = Arrays.stream(text.split(",")).map(Voter::parse)
                    .sorted(Comparator.comparingInt(Voter::id)).toList();
            if (voters.stream().map(Voter::id).distinct().count() == voters.size()) {
                return voters;
            }
        } catch (IllegalArgumentException e) {
            // 아래에서 같은 문구로
        }
        throw new Invalid(option + " 모양은 번호@주소:포트,번호@주소:포트: " + text);
    }
}

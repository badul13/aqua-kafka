package aquakafka.raft;

import aquakafka.storage.Disk;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 껐다 켜도 지켜야 하는 투표 기록 - 같은 선거에서 두 번 투표하지 않게 (quorum-state 파일)
 *
 * @param epoch 몇 번째 선거인지
 * @param voted 그 선거에서 표를 준 브로커 - 없으면 -1
 */
record QuorumState(int epoch, int leader, int voted) {

    static final int NOBODY = -1;
    private static final String FILE = "quorum-state";
    private static final Pattern FIELD = Pattern.compile("\"(leaderEpoch|leaderId|votedId)\":(-?\\d+)");

    static QuorumState load(Path directory) throws IOException {
        Path file = directory.resolve(FILE);
        int epoch = 0;
        int leader = NOBODY;
        int voted = NOBODY;
        if (Files.exists(file)) {
            Matcher fields = FIELD.matcher(Files.readString(file));
            while (fields.find()) {
                int value = Integer.parseInt(fields.group(2));
                switch (fields.group(1)) {
                    case "leaderEpoch" -> epoch = value;
                    case "leaderId" -> leader = value;
                    default -> voted = value;
                }
            }
        }
        return new QuorumState(epoch, leader, voted);
    }

    /** 같은 임기면 준 표도 그대로 */
    QuorumState with(int epoch, int leader) {
        return new QuorumState(epoch, leader, epoch == this.epoch ? voted : NOBODY);
    }

    QuorumState leaderless() {
        return with(epoch, NOBODY);
    }

    void save(Path directory) throws IOException {
        Files.createDirectories(directory);
        Disk.replace(directory.resolve(FILE), ("{\"leaderId\":" + leader + ",\"leaderEpoch\":" + epoch
                + ",\"votedId\":" + voted + ",\"data_version\":0}").getBytes(StandardCharsets.UTF_8));
    }
}

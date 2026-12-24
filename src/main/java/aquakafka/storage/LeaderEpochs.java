package aquakafka.storage;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;

/**
 * 리더가 바뀐 횟수(epoch)마다 첫 메시지의 오프셋 - 사본끼리 어디까지 같은지 찾는 기준 (LeaderEpochFileCache)
 * 바뀔 때마다 leader-epoch-checkpoint 에 저장 - 첫 메시지 전에는 폴더가 없어 기억만
 */
final class LeaderEpochs {

    static final String CHECKPOINT = "leader-epoch-checkpoint";
    private static final int CHECKPOINT_VERSION = 0;

    private final Path directory;
    /** 횟수 → 첫 오프셋 - 둘 다 뒤로 갈수록 커짐 */
    private final TreeMap<Integer, Long> starts = new TreeMap<>();

    LeaderEpochs(Path directory) {
        this.directory = directory;
    }

    /** @return 저장된 것이 없거나 못 읽으면 false - 메시지에서 다시 만들어야 함 */
    synchronized boolean load() throws IOException {
        Path file = directory.resolve(CHECKPOINT);
        if (!Files.exists(file)) {
            return false;
        }
        try {
            for (String line : Files.readAllLines(file).stream().skip(2).toList()) {
                String[] words = line.split(" ");
                starts.put(Integer.parseInt(words[0]), Long.parseLong(words[1]));
            }
            return true;
        } catch (RuntimeException e) {
            starts.clear();
            return false;
        }
    }

    /** 처음 보는 횟수면 기록 - 같은 자리부터 시작한 앞의 횟수는 메시지가 없던 것이라 제거 */
    synchronized void assign(int epoch, long startOffset) throws IOException {
        if (epoch < 0 || !starts.isEmpty() && starts.lastKey() >= epoch) {
            return;
        }
        starts.values().removeIf(start -> start >= startOffset);
        starts.put(epoch, startOffset);
        save();
    }

    /** 기록이 없으면 -1 */
    synchronized int latest() {
        return starts.isEmpty() ? -1 : starts.lastKey();
    }

    /** offset 에 있는 메시지의 횟수 - 모르면 -1 */
    synchronized int at(long offset) {
        int found = -1;
        for (Map.Entry<Integer, Long> start : starts.entrySet()) {
            if (start.getValue() > offset) {
                break;
            }
            found = start.getKey();
        }
        return found;
    }

    /**
     * asked 이하의 가장 큰 횟수와 그 끝 (endOffsetFor)
     *
     * @param asked  -1 이면 모름, 기록보다 앞선 횟수면 남은 첫 메시지까지는 같다고 봄
     * @param logEnd 마지막 횟수의 끝
     */
    synchronized PartitionLog.EpochEnd endOf(int asked, long logEnd) {
        if (asked == -1 || starts.isEmpty() || asked > starts.lastKey()) {
            return PartitionLog.EpochEnd.UNKNOWN;
        }
        if (asked == starts.lastKey()) {
            return new PartitionLog.EpochEnd(asked, logEnd);
        }
        long next = starts.higherEntry(asked).getValue();
        boolean older = asked < starts.firstKey();
        return new PartitionLog.EpochEnd(older ? asked : starts.floorKey(asked), next);
    }

    /** offset 부터 뒤를 잘라 낸 로그에 맞춤 */
    synchronized void truncateFromEnd(long offset) throws IOException {
        if (starts.values().removeIf(start -> start >= offset)) {
            save();
        }
    }

    /** offset 앞을 지운 로그에 맞춤 - 걸쳐 있는 횟수는 offset 부터로 */
    synchronized void truncateFromStart(long offset) throws IOException {
        int first = at(offset);
        if (first >= 0 && starts.firstEntry().getValue() < offset) {
            starts.headMap(first, false).clear();
            starts.put(first, offset);
            save();
        }
    }

    synchronized void clear() throws IOException {
        starts.clear();
        save();
    }

    synchronized void save() throws IOException {
        if (!Files.isDirectory(directory)) {
            return;
        }
        StringBuilder out = new StringBuilder().append(CHECKPOINT_VERSION).append('\n').append(starts.size())
                .append('\n');
        starts.forEach((epoch, start) -> out.append(epoch).append(' ').append(start).append('\n'));
        Disk.replace(directory.resolve(CHECKPOINT), out.toString().getBytes(StandardCharsets.UTF_8));
    }
}

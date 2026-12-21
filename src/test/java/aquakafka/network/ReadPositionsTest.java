package aquakafka.network;

import aquakafka.broker.ReadPosition;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ReadPositionsTest {

    private static final ReadPosition FIRST = new ReadPosition("t", 0, 5);
    private static final ReadPosition SECOND = new ReadPosition("t", 1, 7);

    private final ReadPositions positions = new ReadPositions();

    @Test
    void 잠시_빠진_파티션은_유지() {
        positions.asked(List.of(FIRST, SECOND), 0);
        positions.asked(List.of(new ReadPosition("t", 0, 6)), ReadPositions.FORGET_NANOS);
        assertEquals(Set.of(new ReadPosition("t", 0, 6), SECOND), Set.copyOf(positions.all()));
    }

    @Test
    void 다른_파티션만_계속_읽으면_제외() {
        positions.asked(List.of(FIRST, SECOND), 0);
        positions.asked(List.of(FIRST), ReadPositions.FORGET_NANOS + 1);
        assertEquals(List.of(FIRST), positions.all());
    }
}

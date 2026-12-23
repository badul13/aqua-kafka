package aquakafka.raft;

/** 투표하는 브로커 하나 - --controller-quorum-voters 의 "번호@주소:포트" */
public record Voter(int id, String host, int port) {

    /** @throws IllegalArgumentException 모양이 다름 - NumberFormatException 포함 */
    public static Voter parse(String text) {
        int at = text.indexOf('@');
        int colon = text.lastIndexOf(':');
        if (at < 1 || colon < at + 2) {
            throw new IllegalArgumentException(text);
        }
        int id = Integer.parseInt(text.substring(0, at));
        int port = Integer.parseInt(text.substring(colon + 1));
        if (id < 0 || port < 1 || port > 65535) {
            throw new IllegalArgumentException(text);
        }
        return new Voter(id, text.substring(at + 1, colon), port);
    }

    @Override
    public String toString() {
        return id + "@" + host + ":" + port;
    }
}

package aquakafka.protocol;

/** 버전 범위 - 메시지 정의의 "0+", "8-10", "none" 표기 */
public record Versions(int min, int max) {

    public static final Versions NONE = new Versions(1, 0);

    public static Versions of(String text) {
        if (text.equals("none")) {
            return NONE;
        }
        if (text.endsWith("+")) {
            return new Versions(Integer.parseInt(text.substring(0, text.length() - 1)), Short.MAX_VALUE);
        }
        int dash = text.indexOf('-');
        return dash < 0 ? new Versions(Integer.parseInt(text), Integer.parseInt(text))
                : new Versions(Integer.parseInt(text.substring(0, dash)), Integer.parseInt(text.substring(dash + 1)));
    }

    public boolean contains(int version) {
        return version >= min && version <= max;
    }
}

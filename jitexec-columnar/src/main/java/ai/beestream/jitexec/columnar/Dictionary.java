package ai.beestream.jitexec.columnar;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The codes of one string column. Codes are dense, from 0, in order of first sight. A dictionary is filled
 * before a query is planned (from the files' dictionary pages) and then frozen, so plans can use its codes
 * as constants and its size as the number of groups.
 */
public final class Dictionary {
    private final Map<String, Integer> codes = new ConcurrentHashMap<>();
    private final List<String> values = new ArrayList<>();
    private volatile boolean frozen;

    /** The code of {@code s}, adding it if new. */
    public synchronized int add(String s) {
        if (frozen) {
            throw new IllegalStateException("dictionary is frozen");
        }
        Integer c = codes.get(s);
        if (c != null) {
            return c;
        }
        int code = values.size();
        values.add(s);
        codes.put(s, code);
        return code;
    }

    /** The code of {@code s}, or -1 if the column has no such value. */
    public int codeOf(String s) {
        Integer c = codes.get(s);
        return c == null ? -1 : c;
    }

    /** The code of {@code s} as read from data; a value missed when the dictionary was filled is an error. */
    public int lookup(String s) {
        Integer c = codes.get(s);
        if (c == null) {
            throw new IllegalStateException("value '" + s + "' is not in the column's dictionary");
        }
        return c;
    }

    public synchronized String value(int code) {
        return values.get(code);
    }

    public synchronized int size() {
        return values.size();
    }

    public void freeze() {
        frozen = true;
    }

    public boolean frozen() {
        return frozen;
    }
}

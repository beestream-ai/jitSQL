/*
 * Copyright (c) 2026 Beestream Ltd.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package ai.beestream.jitsql.columnar;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The codes of one string column. Codes are dense, from 0. A dictionary is filled before a query is planned
 * (from the files' dictionary pages) and then frozen, so plans can use its codes as constants and its size as
 * the number of groups. Freezing renumbers the values in string order (by Unicode code point, as SQL compares
 * strings byte by byte in UTF-8), so codes compare as their strings do.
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

    /** The values in code order, as they are now. */
    public synchronized String[] values() {
        return values.toArray(String[]::new);
    }

    public synchronized int size() {
        return values.size();
    }

    /** Stops adding values and renumbers them in string order; codes handed out before this change. */
    public synchronized void freeze() {
        if (frozen) {
            return;
        }
        values.sort(Dictionary::compare);
        codes.clear();
        for (int i = 0; i < values.size(); i++) {
            codes.put(values.get(i), i);
        }
        frozen = true;
    }

    /**
     * The number of values that sort before {@code s}, or with {@code inclusive} at or before it: the code
     * bound for comparing a frozen column with a string that need not be one of its values.
     */
    public synchronized int rank(String s, boolean inclusive) {
        int lo = 0;
        int hi = values.size();
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            int c = compare(values.get(mid), s);
            if (c < 0 || (inclusive && c == 0)) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    /** Compares strings by Unicode code point, the order of their UTF-8 bytes. */
    public static int compare(String a, String b) {
        int n = Math.min(a.length(), b.length());
        for (int i = 0; i < n; i++) {
            char x = a.charAt(i);
            char y = b.charAt(i);
            if (x != y) {
                if (Character.isSurrogate(x) || Character.isSurrogate(y)) {
                    return Integer.compare(a.codePointAt(i), b.codePointAt(i));
                }
                return Character.compare(x, y);
            }
        }
        return Integer.compare(a.length(), b.length());
    }

    public boolean frozen() {
        return frozen;
    }
}

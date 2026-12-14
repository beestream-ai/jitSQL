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

/**
 * A column as it travels to the device: its logical type, its wire width, the range of its device values
 * ({@code [lo, hi]}, from the files' statistics) and, for strings, its dictionary.
 *
 * <p>A {@code nullable} column stores SQL NULL as {@code hi}, one above its largest value (for a string, the
 * dictionary's size), so the range covers it: a group key's null forms a group of its own, and arrays indexed
 * by the column have a slot for it. {@link #valueHi} is the largest value that is not null.
 */
public record Column(String table, String name, SqlType type, WireType wire, long lo, long hi, Dictionary dictionary, boolean nullable) {
    public Column {
        if (!wire.holds(lo, hi)) {
            throw new IllegalArgumentException(name + ": range [" + lo + ", " + hi + "] does not fit " + wire);
        }
        if ((type.kind() == SqlType.Kind.STRING) != (dictionary != null)) {
            throw new IllegalArgumentException(name + ": a string column needs a dictionary, and only it");
        }
    }

    /** A column without nulls. */
    public Column(String table, String name, SqlType type, WireType wire, long lo, long hi, Dictionary dictionary) {
        this(table, name, type, wire, lo, hi, dictionary, false);
    }

    /** The stored value of NULL; only for a nullable column. */
    public long nullValue() {
        if (!nullable) {
            throw new IllegalStateException(name + " has no nulls");
        }
        return hi;
    }

    /** The largest value that is not null. */
    public long valueHi() {
        return nullable ? hi - 1 : hi;
    }

    /** True if {@code v}, a stored value, is NULL. */
    public boolean isNull(long v) {
        return nullable && v == hi;
    }
}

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

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.api.types.arrays.ShortArray;
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray;

/**
 * The signed integer width a column takes on the device. A column gets the narrowest width that holds its
 * value range, so fewer bytes cross PCIe.
 */
public enum WireType {
    I8(1, Byte.MIN_VALUE, Byte.MAX_VALUE, "ByteArray"),
    I16(2, Short.MIN_VALUE, Short.MAX_VALUE, "ShortArray"),
    I32(4, Integer.MIN_VALUE, Integer.MAX_VALUE, "IntArray"),
    I64(8, Long.MIN_VALUE, Long.MAX_VALUE, "LongArray");

    public final int bytes;
    public final long min;
    public final long max;
    /** The TornadoVM array class that holds a column of this width. */
    public final String arrayClass;

    WireType(int bytes, long min, long max, String arrayClass) {
        this.bytes = bytes;
        this.min = min;
        this.max = max;
        this.arrayClass = arrayClass;
    }

    public boolean holds(long lo, long hi) {
        return lo >= min && hi <= max;
    }

    /** The narrowest width that holds every value in {@code [lo, hi]}. */
    public static WireType narrowest(long lo, long hi) {
        for (WireType w : values()) {
            if (w.holds(lo, hi)) {
                return w;
            }
        }
        throw new IllegalStateException("unreachable");
    }

    /** A new zeroed array of {@code n} values. */
    public TornadoNativeArray allocate(int n) {
        int size = Math.max(1, n);
        return switch (this) {
            case I8 -> new ByteArray(size);
            case I16 -> new ShortArray(size);
            case I32 -> new IntArray(size);
            case I64 -> new LongArray(size);
        };
    }

    /** Stores {@code v} (already checked to fit) at index {@code i} of an array's segment. */
    public void set(MemorySegment seg, long i, long v) {
        switch (this) {
            case I8 -> seg.set(ValueLayout.JAVA_BYTE, i, (byte) v);
            case I16 -> seg.setAtIndex(ValueLayout.JAVA_SHORT, i, (short) v);
            case I32 -> seg.setAtIndex(ValueLayout.JAVA_INT, i, (int) v);
            case I64 -> seg.setAtIndex(ValueLayout.JAVA_LONG, i, v);
        }
    }

    public long get(MemorySegment seg, long i) {
        return switch (this) {
            case I8 -> seg.get(ValueLayout.JAVA_BYTE, i);
            case I16 -> seg.getAtIndex(ValueLayout.JAVA_SHORT, i);
            case I32 -> seg.getAtIndex(ValueLayout.JAVA_INT, i);
            case I64 -> seg.getAtIndex(ValueLayout.JAVA_LONG, i);
        };
    }
}

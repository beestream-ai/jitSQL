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
package ai.beestream.jitsql.parquet;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.WireType;
import jdk.incubator.vector.DoubleVector;
import jdk.incubator.vector.IntVector;
import jdk.incubator.vector.LongVector;
import jdk.incubator.vector.VectorMask;
import jdk.incubator.vector.VectorOperators;
import jdk.incubator.vector.VectorSpecies;

/**
 * Checks decoded values against their column and stores them at the column's device width, a vector of values
 * at a time: range checks as lane-wise compares, the narrowing into a reused Java array of the target width,
 * then one bulk copy into the column's segment. A value that fails a check is found again by the scalar path,
 * which names it in the error.
 */
final class Narrow {
    private static final VectorSpecies<Integer> INT = IntVector.SPECIES_PREFERRED;
    private static final VectorSpecies<Double> DOUBLE = DoubleVector.SPECIES_PREFERRED;
    private static final VectorSpecies<Long> LONG = LongVector.SPECIES_PREFERRED;

    private static final ThreadLocal<Buffers> BUFFERS = ThreadLocal.withInitial(Buffers::new);

    private static final class Buffers {
        byte[] bytes = new byte[0];
        short[] shorts = new short[0];
        long[] longs = new long[0];
        int[] ints = new int[0];

        int[] ints(int n) {
            if (ints.length < n) {
                ints = new int[n];
            }
            return ints;
        }
    }

    private Narrow() {
    }

    /** Stores {@code v[0, n)}, each within {@code [c.lo(), c.hi()]}, at {@code seg[off, off + n)}. */
    /**
     * The NULL of an integer column whose values reach {@code Integer.MAX_VALUE}: one above, so it does not fit the
     * {@code int[]} integers decode through. There it is {@code Integer.MIN_VALUE}, which such a column never holds
     * (its smallest value is above it), and becomes this value when stored.
     */
    static final long HIGH_NULL = 1L << 31;

    static boolean highNull(Column c) {
        return c.nullable() && c.hi() == HIGH_NULL && c.type().kind() != ai.beestream.jitsql.columnar.SqlType.Kind.DECIMAL;
    }

    static void ints(Column c, int[] v, int n, MemorySegment seg, long off) {
        if (highNull(c)) {
            WireType w = c.wire();
            for (int i = 0; i < n; i++) {
                long x = v[i] == Integer.MIN_VALUE ? HIGH_NULL : v[i];
                if (x < c.lo() || x > c.hi()) {
                    throw new IllegalStateException(c.table() + "." + c.name() + " value " + x + " outside [" + c.lo() + ", " + c.hi() + "]");
                }
                w.set(seg, off + i, x);
            }
            return;
        }
        long lo = c.lo();
        long hi = c.hi();
        int ilo = (int) Math.max(Integer.MIN_VALUE, lo);
        int ihi = (int) Math.min(Integer.MAX_VALUE, hi);
        int i = 0;
        int bound = INT.loopBound(n);
        boolean bad = false;
        for (; i < bound; i += INT.length()) {
            IntVector x = IntVector.fromArray(INT, v, i);
            VectorMask<Integer> out = x.compare(VectorOperators.LT, ilo).or(x.compare(VectorOperators.GT, ihi));
            bad |= out.anyTrue();
        }
        for (; i < n; i++) {
            bad |= v[i] < lo || v[i] > hi;
        }
        if (bad) {
            for (int j = 0; j < n; j++) {
                if (v[j] < lo || v[j] > hi) {
                    throw new IllegalStateException(c.table() + "." + c.name() + " value " + v[j] + " outside [" + lo + ", " + hi + "]");
                }
            }
        }
        store(c.wire(), v, n, seg, off);
    }

    /**
     * Scales {@code v[0, n)} by {@code 10^scale} to exact integers, checks each is exact and within the column's
     * range, and stores them at {@code seg[off, off + n)}.
     */
    static void decimals(Column c, double[] v, int n, MemorySegment seg, long off) {
        int scale = c.type().scale();
        double pow = Math.pow(10, scale);
        Buffers b = BUFFERS.get();
        if (b.longs.length < n) {
            b.longs = new long[n];
        }
        long[] x = b.longs;
        int i = 0;
        int lanes = Math.min(DOUBLE.length(), LONG.length());
        int bound = n - n % lanes;
        boolean bad = false;
        if (DOUBLE.length() == LONG.length()) {
            for (; i < bound; i += lanes) {
                DoubleVector d = DoubleVector.fromArray(DOUBLE, v, i);
                DoubleVector s = d.mul(pow);
                if (s.compare(VectorOperators.LT, 0.0).anyTrue()) {
                    // Math.round below zero: these lanes take the scalar path.
                    for (int j = i; j < i + lanes; j++) {
                        x[j] = Math.round(v[j] * pow);
                        bad |= x[j] / pow != v[j] || x[j] < c.lo() || x[j] > c.hi();
                    }
                    continue;
                }
                LongVector r = (LongVector) s.add(0.5).convertShape(VectorOperators.D2L, LONG, 0);
                DoubleVector back = ((DoubleVector) r.convertShape(VectorOperators.L2D, DOUBLE, 0)).div(pow);
                bad |= back.compare(VectorOperators.NE, d).anyTrue();
                bad |= r.compare(VectorOperators.LT, c.lo()).anyTrue() || r.compare(VectorOperators.GT, c.hi()).anyTrue();
                r.intoArray(x, i);
            }
        }
        if (bad) {
            i = 0;
        }
        for (; i < n; i++) {
            long y = Math.round(v[i] * pow);
            if (y / pow != v[i]) {
                throw new IllegalStateException(c.table() + "." + c.name() + " value " + v[i] + " is not exact at scale " + scale);
            }
            if (y < c.lo() || y > c.hi()) {
                throw new IllegalStateException(c.table() + "." + c.name() + " value " + y + " outside [" + c.lo() + ", " + c.hi() + "]");
            }
            x[i] = y;
        }
        store(c.wire(), x, n, seg, off);
    }

    /**
     * The unscaled decimal {@code x} brought to its column's scale: times {@code factor} when it is positive,
     * divided exactly by {@code -factor} when it is negative. {@code Long.MIN_VALUE} (a value no column holds) if
     * that overflows or the division leaves a remainder.
     */
    static long rescale(long x, long factor) {
        if (factor == 1) {
            return x;
        }
        if (factor < 0) {
            long d = -factor;
            return x % d != 0 ? Long.MIN_VALUE : x / d;
        }
        long hi = Math.multiplyHigh(x, factor);
        long lo = x * factor;
        return (hi == 0 && lo >= 0) || (hi == -1 && lo < 0) ? lo : Long.MIN_VALUE;
    }

    /**
     * Brings the unscaled decimals {@code v[0, n)} to the column's scale (see {@link #rescale}), checks each is
     * within the column's range, and stores them at {@code seg[off, off + n)}. Exact: no value is rounded.
     */
    static void longs(Column c, long[] v, int n, long mul, MemorySegment seg, long off) {
        long lo = c.lo();
        long hi = c.hi();
        Buffers b = BUFFERS.get();
        if (b.longs.length < n) {
            b.longs = new long[n];
        }
        long[] x = b.longs;
        for (int i = 0; i < n; i++) {
            long y = rescale(v[i], mul);
            if (y == Long.MIN_VALUE || y < lo || y > hi) {
                throw new IllegalStateException(c.table() + "." + c.name() + " unscaled value " + v[i] + (y == Long.MIN_VALUE ? " is not exact at scale " + c.type().scale() + " or overflows 64 bits"
                        : " is " + y + " at scale " + c.type().scale() + ", outside [" + lo + ", " + hi + "]"));
            }
            x[i] = y;
        }
        store(c.wire(), x, n, seg, off);
    }

    /**
     * As {@link #longs}, for the rows of {@code [off, off + n)} set in {@code sel} only (every row if it is
     * null); {@code nulls} marks null rows, stored as the column's NULL (or is null).
     */
    static void selectedLongs(Column c, long[] v, boolean[] nulls, int n, long mul, MemorySegment seg, long off, long[] sel) {
        WireType w = c.wire();
        long lo = c.lo();
        long hi = c.hi();
        long end = off + n;
        for (long r = off; r < end; r = (r | 63) + 1) {
            long m = (sel == null ? -1L : sel[(int) (r >>> 6)]) >>> (r & 63);
            long left = end - r;
            if (left < 64 - (r & 63)) {
                m &= (1L << left) - 1;
            }
            while (m != 0) {
                long row = r + Long.numberOfTrailingZeros(m);
                m &= m - 1;
                int i = (int) (row - off);
                long y = nulls != null && nulls[i] ? c.nullValue() : rescale(v[i], mul);
                if (y == Long.MIN_VALUE || y < lo || y > hi) {
                    throw new IllegalStateException(c.table() + "." + c.name() + " unscaled value " + v[i] + " does not fit the column at scale " + c.type().scale());
                }
                w.set(seg, row, y);
            }
        }
    }

    /** True if any row of {@code [off, off + n)} is set in {@code sel}. */
    static boolean any(long[] sel, long off, int n) {
        long end = off + n;
        for (long r = off; r < end; r = (r | 63) + 1) {
            long m = sel[(int) (r >>> 6)] >>> (r & 63);
            long left = end - r;
            if (left < 64 - (r & 63)) {
                m &= (1L << left) - 1;
            }
            if (m != 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * As {@link #ints}, {@link #decimals} and {@link #store} together, for the rows of {@code [off, off + n)}
     * set in {@code sel} only: {@code ints} or {@code doubles} holds the decoded values, {@code check} says
     * whether to check them against the column. The other rows of {@code seg} are left as they are.
     */
    static void selected(Column c, int[] ints, double[] doubles, boolean check, int n, MemorySegment seg, long off, long[] sel) {
        WireType w = c.wire();
        long lo = c.lo();
        long hi = c.hi();
        int scale = c.type().scale();
        double pow = Math.pow(10, scale);
        long end = off + n;
        for (long r = off; r < end; r = (r | 63) + 1) {
            long m = sel[(int) (r >>> 6)] >>> (r & 63);
            long left = end - r;
            if (left < 64 - (r & 63)) {
                m &= (1L << left) - 1;
            }
            while (m != 0) {
                long row = r + Long.numberOfTrailingZeros(m);
                m &= m - 1;
                int i = (int) (row - off);
                long x;
                if (doubles != null) {
                    x = Math.round(doubles[i] * pow);
                    if (x / pow != doubles[i]) {
                        throw new IllegalStateException(c.table() + "." + c.name() + " value " + doubles[i] + " is not exact at scale " + scale);
                    }
                } else {
                    x = ints[i] == Integer.MIN_VALUE && highNull(c) ? HIGH_NULL : ints[i];
                }
                if (check && (x < lo || x > hi)) {
                    throw new IllegalStateException(c.table() + "." + c.name() + " value " + x + " outside [" + lo + ", " + hi + "]");
                }
                w.set(seg, row, x);
            }
        }
    }

    /** Stores ints already checked to fit {@code w}. */
    static void store(WireType w, int[] v, int n, MemorySegment seg, long off) {
        Buffers b = BUFFERS.get();
        switch (w) {
            case I8 -> {
                if (b.bytes.length < n) {
                    b.bytes = new byte[n];
                }
                byte[] t = b.bytes;
                for (int i = 0; i < n; i++) {
                    t[i] = (byte) v[i];
                }
                MemorySegment.copy(t, 0, seg, ValueLayout.JAVA_BYTE, off, n);
            }
            case I16 -> {
                if (b.shorts.length < n) {
                    b.shorts = new short[n];
                }
                short[] t = b.shorts;
                for (int i = 0; i < n; i++) {
                    t[i] = (short) v[i];
                }
                MemorySegment.copy(t, 0, seg, ValueLayout.JAVA_SHORT_UNALIGNED, off * 2, n);
            }
            case I32 -> MemorySegment.copy(v, 0, seg, ValueLayout.JAVA_INT_UNALIGNED, off * 4, n);
            case I64 -> {
                if (b.longs.length < n) {
                    b.longs = new long[n];
                }
                long[] t = b.longs;
                for (int i = 0; i < n; i++) {
                    t[i] = v[i];
                }
                MemorySegment.copy(t, 0, seg, ValueLayout.JAVA_LONG_UNALIGNED, off * 8, n);
            }
        }
    }

    /** Stores longs already checked to fit {@code w}. */
    static void store(WireType w, long[] v, int n, MemorySegment seg, long off) {
        Buffers b = BUFFERS.get();
        switch (w) {
            case I8 -> {
                if (b.bytes.length < n) {
                    b.bytes = new byte[n];
                }
                byte[] t = b.bytes;
                for (int i = 0; i < n; i++) {
                    t[i] = (byte) v[i];
                }
                MemorySegment.copy(t, 0, seg, ValueLayout.JAVA_BYTE, off, n);
            }
            case I16 -> {
                if (b.shorts.length < n) {
                    b.shorts = new short[n];
                }
                short[] t = b.shorts;
                for (int i = 0; i < n; i++) {
                    t[i] = (short) v[i];
                }
                MemorySegment.copy(t, 0, seg, ValueLayout.JAVA_SHORT_UNALIGNED, off * 2, n);
            }
            case I32 -> {
                int[] t = b.ints(n);
                for (int i = 0; i < n; i++) {
                    t[i] = (int) v[i];
                }
                MemorySegment.copy(t, 0, seg, ValueLayout.JAVA_INT_UNALIGNED, off * 4, n);
            }
            case I64 -> MemorySegment.copy(v, 0, seg, ValueLayout.JAVA_LONG_UNALIGNED, off * 8, n);
        }
    }
}

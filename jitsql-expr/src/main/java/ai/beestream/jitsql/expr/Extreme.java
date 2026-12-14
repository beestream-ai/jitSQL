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
package ai.beestream.jitsql.expr;

import java.math.BigInteger;
import java.util.List;

import ai.beestream.jitsql.columnar.Dictionary;

/**
 * A {@code MIN} or {@code MAX} of one value per group, kept in a slot beside the group's sums. The slot holds a
 * positive encoding of the value, {@code v - lo + 1} for {@code MAX} and {@code hi - v + 1} for {@code MIN}, so
 * that both are kept as the largest encoding seen and a slot still zero has seen no value (every value NULL,
 * or no rows). Values are integers, decimals (unscaled), dates (days) or string codes, whose dictionaries are
 * in string order.
 */
public final class Extreme {
    /** What to compute: the argument, and whether it is {@code MAX} (else {@code MIN}). */
    public record Want(Expr arg, boolean max) {
    }

    public final boolean max;
    public final Codegen.Kind kind;
    public final int scale;
    public final long lo;
    public final long hi;
    /** True if every encoding fits a 32-bit {@code int}: kept with a 32-bit atomic maximum, which GPUs have. */
    public final boolean narrow;
    /** The dictionary of a string argument, else null. */
    public final Dictionary dict;
    /** The encoding of the row's value, a {@code long} expression of at least 1. */
    String value;
    /** The test that the row's value is NULL, or null if it never is. */
    String nul;

    Extreme(Codegen cg, Want w) {
        Codegen.Code c = cg.gen(w.arg());
        if (c.kind() != Codegen.Kind.NUM && c.kind() != Codegen.Kind.DATE && c.kind() != Codegen.Kind.CODE) {
            throw new UnsupportedOperationException((w.max() ? "MAX" : "MIN") + " of " + c.kind() + ": " + w.arg());
        }
        BigInteger one = BigInteger.ONE;
        BigInteger below = c.lo().subtract(one);
        BigInteger above = c.hi().add(one);
        if (below.compareTo(Codegen.LONG_MIN) < 0 || above.compareTo(Codegen.LONG_MAX) > 0
                || c.hi().subtract(c.lo()).add(one).compareTo(Codegen.LONG_MAX) > 0) {
            throw new UnsupportedOperationException((w.max() ? "MAX" : "MIN") + " of " + w.arg() + ": its range [" + c.lo() + ", " + c.hi() + "] spans 64 bits");
        }
        this.max = w.max();
        this.kind = c.kind();
        this.scale = c.scale();
        this.lo = c.lo().longValue();
        this.hi = c.hi().longValue();
        this.dict = c.dict();
        this.narrow = c.hi().subtract(c.lo()).add(one).compareTo(BigInteger.valueOf(Integer.MAX_VALUE)) <= 0;
        String v = c.asLong();
        this.value = max ? "(" + v + " - " + literal(below.longValue()) + ")" : "(" + literal(above.longValue()) + " - " + v + ")";
        this.nul = c.nul();
    }

    /** {@code update} (which reads {@link #value}), skipped for a row whose value is NULL. */
    String guarded(String update) {
        return nul == null ? update : "if (!" + nul + ") { " + update + " }";
    }

    /** Sets the row's encoding as {@code m} and runs {@code store} if it is above {@code current}: no {@code Math.max}, for every backend. */
    String raise(String current, String store) {
        return "{ long m = " + value + "; if (m > " + current + ") { " + store + " } }";
    }

    /** Raises element {@code index} of the {@code int[]} named {@code array} to the row's encoding, atomically. */
    String raiseInt(String array, String index) {
        return guarded("ctx.atomicMax(" + array + ", " + index + ", (int) " + value + ");");
    }

    /** True if every one of {@code xs} is {@link #narrow} (and there is one). */
    public static boolean allNarrow(List<Extreme> xs) {
        return !xs.isEmpty() && xs.stream().allMatch(x -> x.narrow);
    }

    /** The value a non-zero slot encodes. */
    public long decode(long e) {
        return max ? e + lo - 1 : hi + 1 - e;
    }

    private static String literal(long v) {
        return v < 0 ? "(" + v + "L)" : v + "L";
    }
}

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
import java.util.ArrayList;
import java.util.List;

import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.WireType;
import ai.beestream.jitsql.kernels.Params;

/**
 * Sums per value of one integer key with a wide range (an order key, say): every row that passes the filter
 * adds its values atomically into arrays indexed by {@code key - lo}. Used when there are too many groups to
 * keep per thread; a top-N pass ({@link TopNKernel}) then reads the arrays.
 *
 * <p>Slot 0 counts rows when {@link #counted}; the next slots hold the sums, and the last ones minima or maxima
 * ({@link Extreme}), kept with an atomic maximum (the host's compare-and-swap; the GPU has none for 64 bits,
 * so such kernels run on the host only). When every minimum or maximum fits 32 bits ({@link #ints}) they live
 * instead in one {@code int[] ext} after the slots, extreme {@code i} of key {@code k} at {@code i * keys + k},
 * kept with the 32-bit atomic maximum every backend has. Kernel parameters: the inputs,
 * one {@code LongArray} per slot, then the {@code IntArray} parameters ({@code ROWS}, {@code GRID}).
 *
 * <p>A {@link #marked} kernel also sets a byte per key with rows, in a {@code ByteArray} before the parameters.
 * A join that finds few of its rows tests the bytes, an eighth of the counts' size, and more of them stay in
 * the GPU's cache.
 */
public final class KeyedAggregateKernel {
    public final Inputs inputs;
    public final Column key;
    public final long lo;
    /** Values of the key: the length of every slot array. */
    public final int keys;
    public final boolean counted;
    /** True if the kernel marks the keys that have rows in a {@code ByteArray}. */
    public final boolean marked;
    public final int slots;
    /** Slots that are added: the count and the sums. */
    public final int sumSlots;
    /** True if the minima and maxima are in {@code int[] ext} rather than in slots. */
    public final boolean ints;
    public final List<Extreme> extremes;
    public final int[] sumScales;
    /** The largest magnitude one row adds to any sum. */
    public final BigInteger maxAbs;
    /** Per sum: its smallest value; a sum whose every value is positive marks the keys that have rows. */
    public final BigInteger[] sumLo;
    /** Per sum: the largest magnitude one row adds to it. */
    public final BigInteger[] sumMaxAbs;
    public final Generated kernel;

    /** As below; a null {@code key} sums every row into index 0 (an aggregate without groups). */
    public KeyedAggregateKernel(Inputs inputs, Expr predicate, String key, List<Expr> sums, boolean counted) {
        this(inputs, predicate, key, sums, counted, List.of());
    }

    public KeyedAggregateKernel(Inputs inputs, Expr predicate, String key, List<Expr> sums, boolean counted, List<Extreme.Want> wants) {
        this(inputs, predicate, key, sums, counted, wants, false);
    }

    public KeyedAggregateKernel(Inputs inputs, Expr predicate, String key, List<Expr> sums, boolean counted, List<Extreme.Want> wants, boolean marked) {
        this.inputs = inputs;
        this.key = key == null ? null : inputs.column(key);
        this.lo = key == null ? 0 : this.key.lo();
        long n = key == null ? 1 : this.key.hi() - lo + 1;
        if (n > Integer.MAX_VALUE - 16) {
            throw new UnsupportedOperationException("group key " + key + " spans " + n + " values");
        }
        this.keys = (int) n;
        this.counted = counted;
        this.marked = marked;
        this.sumSlots = (counted ? 1 : 0) + sums.size();
        this.extremes = wants.stream().map(w -> new Extreme(inputs.codegen(), w)).toList();
        this.ints = Extreme.allNarrow(extremes);
        if (ints && (long) extremes.size() * keys > Integer.MAX_VALUE - 16) {
            throw new UnsupportedOperationException(extremes.size() + " minima or maxima of " + keys + " keys");
        }
        this.slots = sumSlots + (ints ? 0 : extremes.size());
        if (slots == 0 && extremes.isEmpty()) {
            throw new IllegalArgumentException("nothing to aggregate");
        }
        Codegen cg = inputs.codegen();
        Inputs.Gate gate = inputs.gate(cg, predicate);
        List<Codegen.Code> codes = sums.stream().map(cg::number).toList();
        sumScales = codes.stream().mapToInt(Codegen.Code::scale).toArray();
        sumLo = codes.stream().map(Codegen.Code::lo).toArray(BigInteger[]::new);
        sumMaxAbs = codes.stream().map(Codegen.Code::maxAbs).toArray(BigInteger[]::new);
        BigInteger m = BigInteger.ONE;
        for (Codegen.Code c : codes) {
            m = m.max(c.maxAbs());
        }
        maxAbs = m;
        String idx = key == null ? "0" : "(" + inputs.read(key) + " - " + lo + (this.key.wire() == WireType.I64 ? "L" : "") + ")";
        if (key != null && this.key.wire() == WireType.I64) {
            idx = "((int) " + idx + ")";
        }
        List<String> types = new ArrayList<>();
        List<String> names = new ArrayList<>();
        for (int i = 0; i < inputs.columns().size(); i++) {
            types.add(inputs.columns().get(i).wire().arrayClass);
            names.add("c" + i);
        }
        StringBuilder adds = new StringBuilder();
        for (int s = 0; s < slots; s++) {
            types.add("LongArray");
            names.add("s" + s);
            if (s >= sumSlots) {
                Extreme x = extremes.get(s - sumSlots);
                adds.append("                    ").append(x.guarded("ctx.atomicMax(s" + s + ", k, " + x.value + ");")).append("\n");
                continue;
            }
            String v = counted && s == 0 ? "1L" : codes.get(s - (counted ? 1 : 0)).asLong();
            adds.append("                    ctx.atomicAdd(s").append(s).append(", k, ").append(v).append(");\n");
        }
        if (ints) {
            types.add("int[]");
            names.add("ext");
            for (int i = 0; i < extremes.size(); i++) {
                adds.append("                    ").append(extremes.get(i).raiseInt("ext", (long) i * keys + " + k")).append("\n");
            }
        }
        if (marked) {
            types.add("ByteArray");
            names.add("present");
            adds.append("                    present.set(k, (byte) 1);\n");
        }
        types.add("IntArray");
        names.add("p");
        String body = "        int t = ctx.globalIdx;\n"
                + "        int threads = p.get(" + Params.GRID + ");\n"
                + "        if (t < threads) {\n"
                + "            int rows = p.get(" + Params.ROWS + ");\n"
                + "            for (int row = t; row < rows; row += threads) {\n"
                + gate.open()
                + "                    int k = " + idx + ";\n"
                + adds
                + gate.close()
                + "            }\n"
                + "        }\n";
        this.kernel = new Generated("Keyed", "aggregate", types, names, body).withPrefilter(inputs, predicate);
    }

    /** The slot whose non-zero value marks a key with rows: the count, or a sum whose every row adds a positive value; -1 if none. */
    public int presenceSlot() {
        if (counted) {
            return 0;
        }
        for (int i = 0; i < sumLo.length; i++) {
            if (sumLo[i].signum() > 0) {
                return i;
            }
        }
        return -1;
    }
}

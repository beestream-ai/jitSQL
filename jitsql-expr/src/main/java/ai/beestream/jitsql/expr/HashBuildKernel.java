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

import java.util.ArrayList;
import java.util.List;

import ai.beestream.jitsql.kernels.Params;

/**
 * The build side of a join on several integer keys (a composite key such as {@code (ps_partkey, ps_suppkey)}),
 * whose combined range is too wide for a key-indexed array: an open-addressing hash table of row ids, with
 * linear probing, {@code 2^bits} slots of an {@code IntArray} ({@code -1} for an empty slot).
 *
 * <p>The table stores only row ids: a probe compares the keys, and reads the payload, from the build table's
 * own row arrays at the id it finds.
 *
 * <p>TornadoVM's atomics on its arrays return nothing, so rows claim slots in rounds without compare-and-swap.
 * In each round, {@link #claim} has every unplaced row walk from its slot to the first empty one and write its
 * id there; rows that race for a slot all write, and the last write wins. Then {@link #verify} keeps the rows
 * that read their own id back, and the others walk on in the next round. {@link #count} counts the rows still
 * unplaced afterwards, which the host checks is zero. The kernels count the rows they see and place
 * ({@link #SEEN}, {@link #PLACED}), so the rounds after the last row is in return at once.
 *
 * <p>A row state ({@code pos}) is {@code -1} before its first round, the slot it last claimed while unplaced,
 * and {@code -2} once placed or skipped. When {@code unique} is set, a row that meets another row with the
 * same keys flags it ({@code flags[0]}): an inner join needs unique build keys. Otherwise it is skipped, as a
 * semi or anti join needs each key only once.
 *
 * <p>Kernel parameters of all three: the inputs, then the table, the row states and the flags
 * ({@code IntArray}s), then the {@code IntArray} parameters ({@code ROWS}, {@code GRID}).
 */
public final class HashBuildKernel {
    /** Flag: rows that entered the first claim. */
    static final int SEEN = 3;
    /** Flag: rows placed or skipped so far. */
    static final int PLACED = 4;
    /** Flag: set by the first verify, once {@link #SEEN} is final. */
    static final int COUNTED = 5;
    /** Elements of the flags of a build in rounds. */
    public static final int FLAGS = 6;

    /** True in a round that still has rows to place. */
    static final String PENDING = "(flags.get(" + COUNTED + ") == 0 || flags.get(" + SEEN + ") != flags.get(" + PLACED + "))";

    /** Adds the thread's count {@code n} to flag {@code flag}. */
    static String addFlag(int flag, String n) {
        return "            if (" + n + " != 0) {\n                ctx.atomicAdd(flags, " + flag + ", " + n + ");\n            }\n";
    }

    public final Inputs inputs;
    public final List<String> keys;
    public final int bits;
    public final boolean unique;
    public final Generated claim;
    public final Generated verify;
    public final Generated count;

    /**
     * The slot of a key tuple: a 64-bit mix of the keys (each a {@code long} expression), top {@code bits} bits.
     * Build and probe use the same function.
     */
    public static String hash(List<String> keyReads, int bits) {
        String x = "0L";
        for (String k : keyReads) {
            x = "((" + x + " ^ ((long) " + k + ")) * -7046029254386353131L)";
        }
        return "((int) ((" + x + " ^ (" + x + " >>> 31)) >>> " + (64 - bits) + "))";
    }

    public HashBuildKernel(Inputs inputs, Expr predicate, List<String> keys, int bits, boolean unique) {
        if (bits < 4 || bits > 30) {
            throw new IllegalArgumentException("hash table of 2^" + bits + " slots");
        }
        this.inputs = inputs;
        this.keys = List.copyOf(keys);
        this.bits = bits;
        this.unique = unique;
        Codegen cg = inputs.codegen();
        Inputs.Gate gate = inputs.gate(cg, predicate);
        List<String> types = new ArrayList<>();
        List<String> names = new ArrayList<>();
        for (int i = 0; i < inputs.columns().size(); i++) {
            types.add(inputs.columns().get(i).wire().arrayClass);
            names.add("c" + i);
        }
        for (String n : List.of("t", "pos", "flags", "p")) {
            types.add("IntArray");
            names.add(n);
        }
        List<String> own = keys.stream().map(inputs::read).toList();
        int mask = (1 << bits) - 1;
        StringBuilder same = new StringBuilder();
        for (String k : keys) {
            String other = "c" + inputs.indexOf(k) + ".get(id)";
            same.append(same.length() == 0 ? "" : " && ").append("(").append(other).append(" == ").append(inputs.read(k)).append(")");
        }
        String head = "        int tid = ctx.globalIdx;\n"
                + "        int threads = p.get(" + Params.GRID + ");\n"
                + "        if (tid < threads) {\n"
                + "            int rows = p.get(" + Params.ROWS + ");\n"
                + "            for (int row = tid; row < rows; row += threads) {\n";
        String tail = "            }\n        }\n";
        String roundHead = roundHead(head);

        // Walk from the row's slot (its hash in the first round) to an empty slot, or to its own id, and claim it.
        String claimBody = roundHead.replace("int placed = 0;", "int placed = 0;\n            int seen = 0;") + gate.open()
                + "                int s = pos.get(row);\n"
                + "                if (s != -2) {\n"
                + "                    if (s == -1) {\n"
                + "                        seen++;\n"
                + "                        s = " + hash(own, bits) + ";\n"
                + "                    }\n"
                + "                    boolean walk = true;\n"
                + "                    for (int n = 0; n <= " + mask + " && walk; n++) {\n"
                + "                        int id = t.get(s);\n"
                + "                        if (id == -1 || id == row) {\n"
                + "                            walk = false;\n"
                + "                        } else if (" + same + ") {\n"
                + (unique ? "                            flags.set(0, 1);\n" : "")
                + "                            s = -2;\n"
                + "                            walk = false;\n"
                + "                        } else {\n"
                + "                            s = (s + 1) & " + mask + ";\n"
                + "                        }\n"
                + "                    }\n"
                + "                    if (s >= 0) {\n"
                + "                        t.set(s, row);\n"
                + "                    } else {\n"
                + "                        placed++;\n"
                + "                    }\n"
                + "                    pos.set(row, s);\n"
                + "                }\n"
                + gate.close() + claimTail();
        this.claim = new Generated("HashClaim", "claim", types, names, claimBody).withPrefilter(inputs, predicate);

        // A row whose id is still in its slot owns it; the others try again from there.
        String verifyBody = roundHead
                + "                int s = pos.get(row);\n"
                + "                if (s >= 0 && t.get(s) == row) {\n"
                + "                    pos.set(row, -2);\n"
                + "                    placed++;\n"
                + "                }\n" + verifyTail();
        this.verify = new Generated("HashVerify", "verify", types, names, verifyBody);

        String countBody = head
                + "                if (pos.get(row) >= 0) {\n"
                + "                    ctx.atomicAdd(flags, 1, 1);\n"
                + "                }\n" + tail;
        this.count = new Generated("HashCount", "count", types, names, countBody);
    }

    /** {@code head}, a kernel's start up to its loop over rows, skipping the loop once every row is in. */
    static String roundHead(String head) {
        return head.replace("if (tid < threads) {\n", "if (tid < threads && " + PENDING + ") {\n            int placed = 0;\n");
    }

    /** The end of a claim: closes the loop over rows and adds the thread's counts. */
    static String claimTail() {
        return "            }\n" + addFlag(SEEN, "seen") + addFlag(PLACED, "placed") + "        }\n";
    }

    /** The end of a verify: closes the loop over rows, adds the thread's count and marks the rows seen as final. */
    static String verifyTail() {
        return "            }\n" + addFlag(PLACED, "placed") + "            if (tid == 0) {\n                flags.set(" + COUNTED + ", 1);\n            }\n        }\n";
    }
}

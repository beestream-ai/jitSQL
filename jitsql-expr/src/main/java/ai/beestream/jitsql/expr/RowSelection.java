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

import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.List;

/**
 * The rows of a table that may pass a pipeline's row-local conjuncts, as a bitmap, tested with the same vector
 * code as a kernel's prefilter. A decoder can then skip the other columns of the rows that fail, since the
 * kernel never reads past a failed test. A set bit means "may pass": rows the vector test cannot judge (a
 * last, partial block) are set.
 */
public final class RowSelection {
    /** Kernel parameters ({@code c<i>}, indexes into the inputs' columns) the test reads, in its order. */
    public final List<Integer> columns;
    private final MethodHandle select;

    private RowSelection(List<Integer> columns, MethodHandle select) {
        this.columns = columns;
        this.select = select;
    }

    /**
     * The selection for {@code predicate}'s row-local conjuncts over {@code inputs}, or null when there is no
     * such conjunct, the Vector API is off, or the statistics estimate more than {@code maxPassing} of the rows pass.
     */
    public static RowSelection of(Inputs inputs, Expr predicate, double maxPassing) {
        VectorCodegen.Prefilter pre = VectorCodegen.prefilter(inputs, predicate, maxPassing);
        if (pre == null) {
            return null;
        }
        StringBuilder locals = new StringBuilder();
        for (int k = 0; k < pre.columns().size(); k++) {
            int i = pre.columns().get(k);
            locals.append("        java.lang.foreign.MemorySegment c").append(i).append("$ = s[").append(k).append("];\n");
        }
        String body = "package " + AggregateKernel.PACKAGE + ";\n\n" + VectorCodegen.IMPORTS + "\n"
                + "public final class __CLASS__ {\n"
                + VectorCodegen.FIELDS
                + "    public static void select(int from, int to, long[] bits, java.lang.foreign.MemorySegment[] s) {\n"
                + locals
                + "        int row = from;\n"
                + "        for (; row + R$ <= to; row += R$) {\n"
                + "            long b = " + pre.call("row") + ";\n"
                + "            int w = row >>> 6;\n"
                + "            int sh = row & 63;\n"
                + "            bits[w] |= b << sh;\n"
                + "            if (sh + R$ > 64) {\n"
                + "                bits[w + 1] |= b >>> (64 - sh);\n"
                + "            }\n"
                + "        }\n"
                + "        for (; row < to; row++) {\n"
                + "            bits[row >>> 6] |= 1L << (row & 63);\n"
                + "        }\n"
                + "    }\n\n"
                + pre.method() + "\n"
                + "}\n";
        String cls = "Select" + Generated.hash(body);
        String src = body.replace("__CLASS__", cls);
        try {
            Class<?> k = KernelCompiler.compile(AggregateKernel.PACKAGE + "." + cls, src);
            MethodHandle h = MethodHandles.publicLookup().findStatic(k, "select",
                    MethodType.methodType(void.class, int.class, int.class, long[].class, MemorySegment[].class));
            return new RowSelection(pre.columns(), h);
        } catch (NoSuchMethodException | IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * Sets the bits of rows {@code [from, to)} that may pass, reading {@code segments} (the memory of
     * {@link #columns}, in order). Rows of one call must not share a 64-bit word with another call's running at the same time.
     */
    public void select(int from, int to, long[] bits, MemorySegment[] segments) {
        try {
            select.invokeExact(from, to, bits, segments);
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable e) {
            throw new IllegalStateException(e);
        }
    }
}

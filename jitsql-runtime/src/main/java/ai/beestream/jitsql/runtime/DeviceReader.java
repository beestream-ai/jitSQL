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
package ai.beestream.jitsql.runtime;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;

import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.expr.Generated;
import ai.beestream.jitsql.expr.Codegen;
import ai.beestream.jitsql.expr.Expr;
import ai.beestream.jitsql.parquet.ParquetTable;
import ai.beestream.jitsql.parquet.Table;
import uk.ac.manchester.tornado.api.GridScheduler;
import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.cudf.Cudf;
import uk.ac.manchester.tornado.cudf.enums.CudfType;

/**
 * Decodes Parquet on the GPU: adds to a task graph a libcudf read of a batch of files into staging arrays, then
 * generated kernels that narrow each staging column into the column's device array, in the same wire width and
 * with the same checks as the host decoder:
 * <ul>
 * <li>integers and dates within the column's range;</li>
 * <li>decimals (stored as doubles) exact at the column's scale and within its range;</li>
 * <li>strings matched against the column's frozen dictionary and stored as its codes.</li>
 * </ul>
 * A value that fails sets a flag that {@link #check()} turns into an error on the host after the batch. Rows land
 * at {@code dst[offset + row]}, so a whole table can be read batch by batch into one array.
 */
final class DeviceReader {
    static final int LOCAL = 256;
    /** Threads of every narrowing kernel; each strides over the batch's rows. */
    static final int GRID = 1 << 20;
    /** Dictionaries matched on the device are short lists of literals. */
    static final int MAX_DICTIONARY = 256;
    /** Bytes of string staging per reader: string columns cut the files of a batch to stay under it. */
    static final long STRING_STAGING = 1L << 29;

    // rp: per-execution parameters.
    static final int ROWS = 0, OFFSET = 1, THREADS = 2, RP_SIZE = 4;

    final ParquetTable table;
    final List<Column> columns;
    /** Most rows of one batch. */
    final int stride;
    final StringBuilder paths = new StringBuilder(1 << 16);
    final long[] rowsHolder = new long[1];
    final IntArray rp = new IntArray(RP_SIZE);
    final IntArray bad = new IntArray(1);

    DeviceReader(Table source, List<Column> columns, int stride) {
        ParquetTable table = Table.parquet(source);
        this.table = table;
        this.columns = List.copyOf(columns);
        this.stride = stride;
        for (Column c : columns) {
            if (c.nullable()) {
                throw new UnsupportedOperationException(c.table() + "." + c.name() + " may hold NULLs, which device mode does not read yet; use another mode");
            }
        }
        if (!Cudf.isColumnsAvailable() || !Cudf.isStringColumnsAvailable()) {
            throw new UnsupportedOperationException("device mode needs libcudf: TornadoVM's cudf library could not be loaded");
        }
    }

    /**
     * The batches of at most {@code batchFiles} files of {@code table}, fewer where the string staging of
     * {@code columns} would pass {@link #STRING_STAGING}.
     */
    static List<List<ParquetTable.FileRows>> batches(Table source, List<Column> columns, int batchFiles) {
        ParquetTable table = Table.parquet(source);
        List<ParquetTable.FileRows> files = table.files();
        // Every string column gets a slot as wide as the longest value of any of them (see addTo).
        long strings = 0;
        int longest = 1;
        for (Column c : columns) {
            int w = charsPerRow(table, c);
            if (w > 0) {
                strings++;
                longest = Math.max(longest, w);
            }
        }
        long bytesPerRow = strings * longest;
        long maxFileRows = files.stream().mapToLong(ParquetTable.FileRows::rows).max().orElse(1);
        if (bytesPerRow > 0) {
            batchFiles = (int) Math.max(1, Math.min(batchFiles, STRING_STAGING / (bytesPerRow * maxFileRows)));
        }
        List<List<ParquetTable.FileRows>> out = new ArrayList<>();
        for (int i = 0; i < files.size(); i += batchFiles) {
            out.add(files.subList(i, Math.min(files.size(), i + batchFiles)));
        }
        return out;
    }

    /**
     * Bytes per row that staging must hold for column {@code c}: the longest dictionary value of a string
     * column; for a test of a wide string column (stored plain), the most uncompressed bytes per row of any row
     * group, which bounds a batch's characters; 0 for a column staged as a number.
     */
    static int charsPerRow(ParquetTable table, Column c) {
        Table.Derivation d = table.derivation(c.name());
        if (d != null && d.strings() != null) {
            long w = 1;
            for (Table.RowGroup rg : table.rowGroups()) {
                if (rg.chunks().get(d.source()).dictionary()) {
                    throw new UnsupportedOperationException(d.source() + ": device mode tests strings stored plain in every row group, not mixed with a dictionary");
                }
                w = Math.max(w, (table.rawBytes(rg, d.source()) + rg.rows() - 1) / rg.rows());
            }
            return Math.toIntExact(w);
        }
        if (d == null && c.type().kind() == SqlType.Kind.STRING) {
            int longest = 1;
            for (int k = 0; k < c.dictionary().size(); k++) {
                longest = Math.max(longest, c.dictionary().value(k).getBytes(StandardCharsets.UTF_8).length);
            }
            return longest;
        }
        return 0;
    }

    static int maxRows(List<List<ParquetTable.FileRows>> batches) {
        long m = 1;
        for (List<ParquetTable.FileRows> b : batches) {
            m = Math.max(m, b.stream().mapToLong(ParquetTable.FileRows::rows).sum());
        }
        return Math.toIntExact(m);
    }

    /**
     * Appends the read and the narrowing of every column to {@code g}, writing column {@code c} into
     * {@code targets.get(c.name())}. The caller declares the targets' transfers.
     */
    void addTo(TaskGraph g, String graph, GridScheduler gs, String prefix, Map<String, Object> targets) {
        List<Integer> numCols = new ArrayList<>();
        List<CudfType> numTypes = new ArrayList<>();
        List<Integer> strCols = new ArrayList<>();
        int[] slot = new int[columns.size()];
        int nInt = 0;
        int nLong = 0;
        int nDbl = 0;
        int maxChars = 1;
        for (int i = 0; i < columns.size(); i++) {
            Column c = columns.get(i);
            Table.Derivation d = table.derivation(c.name());
            String source = d != null ? d.source() : table.sourceOf(c.name());
            PrimitiveTypeName p = table.physical(source);
            if (d != null && d.strings() != null) {
                maxChars = Math.max(maxChars, charsPerRow(table, c));
                slot[i] = stringSlot(strCols, table.fieldIndex(source));
                continue;
            }
            if (d == null && c.type().kind() == SqlType.Kind.STRING) {
                if (c.dictionary().size() > MAX_DICTIONARY) {
                    throw new UnsupportedOperationException(c.name() + " has " + c.dictionary().size() + " distinct values; device mode matches at most "
                            + MAX_DICTIONARY);
                }
                for (int k = 0; k < c.dictionary().size(); k++) {
                    maxChars = Math.max(maxChars, c.dictionary().value(k).getBytes(StandardCharsets.UTF_8).length);
                }
                slot[i] = stringSlot(strCols, table.fieldIndex(c.name()));
                continue;
            }
            // A column of the files read twice (under two names) is staged once.
            int field = table.fieldIndex(source);
            int seen = numCols.indexOf(field);
            if (seen >= 0) {
                for (int j = 0; j < i; j++) {
                    Column cj = columns.get(j);
                    Table.Derivation dj = table.derivation(cj.name());
                    boolean numeric = dj != null ? dj.strings() == null : cj.type().kind() != SqlType.Kind.STRING;
                    if (numeric && table.fieldIndex(dj != null ? dj.source() : cj.name()) == field) {
                        slot[i] = slot[j];
                        break;
                    }
                }
                continue;
            }
            if (c.type().kind() == SqlType.Kind.DECIMAL && p != PrimitiveTypeName.DOUBLE) {
                throw new UnsupportedOperationException(c.name() + ": device mode reads decimals stored as DOUBLE, not as a Parquet DECIMAL on " + p);
            }
            numCols.add(field);
            switch (p) {
                case INT32 -> {
                    slot[i] = nInt++;
                    numTypes.add(CudfType.INT32);
                }
                case INT64 -> {
                    slot[i] = nLong++;
                    numTypes.add(CudfType.INT64);
                }
                case DOUBLE -> {
                    slot[i] = nDbl++;
                    numTypes.add(CudfType.FLOAT64);
                }
                default -> throw new UnsupportedOperationException(c.name() + ": device mode reads INT32, INT64 and DOUBLE columns, not " + p);
            }
        }
        IntArray ints = new IntArray(Math.max(1, nInt) * stride);
        LongArray longs = new LongArray(Math.max(1L, nLong) * stride);
        DoubleArray doubles = new DoubleArray(Math.max(1L, nDbl) * stride);
        ByteArray valid = new ByteArray(Math.max(1L, (long) Math.max(numCols.size(), strCols.size())) * stride);
        IntArray offsets = new IntArray(Math.max(1, strCols.size()) * (stride + 1));
        long charsStride = (long) maxChars * stride;
        if (strCols.size() * charsStride > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(table.def().name() + ": string staging of " + strCols.size() * charsStride + " bytes; use fewer files a batch");
        }
        ByteArray chars = new ByteArray(Math.max(1L, strCols.size() * charsStride));
        rp.set(THREADS, GRID);
        g.transferToDevice(DataTransferMode.EVERY_EXECUTION, rp, bad);
        g.transferToDevice(DataTransferMode.FIRST_EXECUTION, ints, longs, doubles, valid, offsets, chars);
        if (!numCols.isEmpty()) {
            g.libraryTask(prefix + "read", Cudf::readParquetColumns, paths, 0, 0, numCols.stream().mapToInt(Integer::intValue).toArray(),
                    numTypes.toArray(CudfType[]::new), rowsHolder, stride, ints, longs, doubles, valid, false);
        }
        if (!strCols.isEmpty()) {
            g.libraryTask(prefix + "strings", Cudf::readParquetStringColumns, paths, strCols.stream().mapToInt(Integer::intValue).toArray(), rowsHolder,
                    stride, offsets, chars, charsStride, valid, 0);
        }
        KernelContext ctx = new KernelContext();
        for (int i = 0; i < columns.size(); i++) {
            Column c = columns.get(i);
            Object dst = targets.get(c.name());
            if (dst == null) {
                throw new IllegalArgumentException("no target array for " + c.name());
            }
            String task = prefix + "n" + i;
            Table.Derivation d = table.derivation(c.name());
            if (d != null && d.strings() != null) {
                testString(c, (Expr) d.spec(), slot[i], charsStride).addTo(g, task, ctx, offsets, chars, dst, rp, bad);
            } else if (c.type().kind() == SqlType.Kind.STRING) {
                narrowString(c, slot[i], charsStride, i + 1).addTo(g, task, ctx, offsets, chars, dst, rp, bad);
            } else {
                PrimitiveTypeName p = table.physical(d != null ? d.source() : c.name());
                Object src = p == PrimitiveTypeName.INT32 ? ints : p == PrimitiveTypeName.INT64 ? longs : doubles;
                String derive = null;
                if (d != null) {
                    Column s = table.column(d.source());
                    derive = Codegen.yearOf("x", s.lo(), s.hi());
                }
                narrowNumber(c, p, (long) slot[i] * stride, i + 1, derive).addTo(g, task, ctx, src, dst, rp, bad);
            }
            ResidentJoin.grid(gs, graph + "." + task, GRID, LOCAL);
        }
        g.transferToHost(DataTransferMode.EVERY_EXECUTION, bad);
    }

    private static String head() {
        return "        int id = ctx.globalIdx;\n"
                + "        int threads = rp.get(" + THREADS + ");\n"
                + "        if (id < threads) {\n"
                + "            int rows = rp.get(" + ROWS + ");\n"
                + "            int off = rp.get(" + OFFSET + ");\n"
                + "            for (int row = id; row < rows; row += threads) {\n";
    }

    private static final String TAIL = "            }\n        }\n";

    private static String cast(Column c) {
        return switch (c.wire()) {
            case I8 -> "(byte) ";
            case I16 -> "(short) ";
            case I32 -> "(int) ";
            case I64 -> "";
        };
    }

    /** Column {@code c} from staging at {@code base}: range-checked integers, or doubles made exact at the column's scale. */
    private static Generated narrowNumber(Column c, PrimitiveTypeName p, long base, int code, String derive) {
        String src = switch (p) {
            case INT32 -> "IntArray";
            case INT64 -> "LongArray";
            default -> "DoubleArray";
        };
        String body;
        String check = "if (x < " + c.lo() + "L || x > " + c.hi() + "L) {\n                    bad.set(0, " + code + ");\n                }\n";
        if (p == PrimitiveTypeName.DOUBLE) {
            double pow = Math.pow(10, c.type().scale());
            body = "                double s = src.get(" + base + " + row) * " + pow + ";\n"
                    + "                long x = (long) (s < 0.0 ? s - 0.5 : s + 0.5);\n"
                    + "                double diff = (double) x - s;\n"
                    + "                if (diff > 1e-6 || diff < -1e-6) {\n                    bad.set(0, " + code + ");\n                }\n"
                    + "                " + check
                    + "                dst.set(off + row, " + cast(c) + "x);\n";
        } else {
            body = "                long x = src.get(" + base + " + row);\n"
                    + (derive != null ? "                x = " + derive + ";\n" : "")
                    + "                " + check
                    + "                dst.set(off + row, " + cast(c) + "x);\n";
        }
        return new Generated("Narrow", "narrow", List.of(src, c.wire().arrayClass, "IntArray", "IntArray"), List.of("src", "dst", "rp", "bad"),
                head() + body + TAIL);
    }

    /** String column {@code c} (staging slot {@code s}) as its dictionary codes. */
    private Generated narrowString(Column c, int s, long charsStride, int code) {
        StringBuilder match = new StringBuilder();
        for (int k = 0; k < c.dictionary().size(); k++) {
            byte[] v = c.dictionary().value(k).getBytes(StandardCharsets.UTF_8);
            StringBuilder t = new StringBuilder("len == " + v.length);
            for (int j = 0; j < v.length; j++) {
                t.append(" && chars.get(p + ").append(j).append(") == ").append(v[j]);
            }
            match.append("                if (").append(t).append(") {\n                    c = ").append(k).append(";\n                }\n");
        }
        long ob = (long) s * (stride + 1);
        long cb = s * charsStride;
        String body = "                int st = offsets.get(" + ob + " + row);\n"
                + "                int len = offsets.get(" + ob + " + row + 1) - st;\n"
                + "                int p = " + cb + " + st;\n"
                + "                int c = -1;\n"
                + match
                + "                if (c < 0) {\n                    bad.set(0, " + code + ");\n                }\n"
                + "                dst.set(off + row, " + cast(c) + "c);\n";
        return new Generated("Narrow", "narrow", List.of("IntArray", "ByteArray", c.wire().arrayClass, "IntArray", "IntArray"),
                List.of("offsets", "chars", "dst", "rp", "bad"), head() + body + TAIL);
    }

    /**
     * Derived column {@code c}: 1 where the string in staging slot {@code s} passes {@code test} (see
     * {@link Derived}), else 0. Bytes are compared, so {@code _} in a pattern matches one byte.
     */
    private Generated testString(Column c, Expr test, int s, long charsStride) {
        long ob = (long) s * (stride + 1);
        long cb = s * charsStride;
        StringBuilder body = new StringBuilder();
        body.append("                int st = offsets.get(").append(ob).append(" + row);\n")
                .append("                int len = offsets.get(").append(ob).append(" + row + 1) - st;\n")
                .append("                int p = ").append(cb).append(" + st;\n");
        if (test instanceof Expr.Digits g) {
            // The digits' number; too short a value, or a non-digit, flags the column.
            int end = g.from() - 1 + g.length();
            StringBuilder v = new StringBuilder("0L");
            body.append("                boolean dig = len >= ").append(end).append(";\n")
                    .append("                long x = 0L;\n")
                    .append("                for (int i = ").append(g.from() - 1).append("; i < ").append(end).append(" && dig; i++) {\n")
                    .append("                    int ch = chars.get(p + i) - 48;\n")
                    .append("                    dig = ch >= 0 && ch <= 9;\n")
                    .append("                    x = x * 10L + ch;\n")
                    .append("                }\n")
                    .append("                if (!dig) {\n                    bad.set(0, 1);\n                    x = 0L;\n                }\n")
                    .append("                dst.set(off + row, ").append(cast(c)).append("x);\n");
        } else {
            String ok = new StringTest(body).gen(test);
            body.append("                dst.set(off + row, ").append(cast(c)).append("(").append(ok).append(" ? 1 : 0));\n");
        }
        return new Generated("Test", "test", List.of("IntArray", "ByteArray", c.wire().arrayClass, "IntArray", "IntArray"),
                List.of("offsets", "chars", "dst", "rp", "bad"), head() + body + TAIL);
    }

    /** Generates statements that test the string at {@code chars[p, p + len)}, each result in a boolean local. */
    private static final class StringTest {
        private final StringBuilder out;
        private int n;

        StringTest(StringBuilder out) {
            this.out = out;
        }

        private String local(String init) {
            String v = "t" + n++;
            out.append("                boolean ").append(v).append(" = ").append(init).append(";\n");
            return v;
        }

        /** The bytes of {@code seg} (with {@code _} matching any byte) at offset {@code at}. */
        private static String at(byte[] seg, String at) {
            StringBuilder t = new StringBuilder("true");
            for (int j = 0; j < seg.length; j++) {
                if (seg[j] != '_') {
                    t.append(" && chars.get(p + ").append(at).append(" + ").append(j).append(") == ").append(seg[j]);
                }
            }
            return t.toString();
        }

        String gen(Expr e) {
            return switch (e) {
                case Expr.Like l -> like(l.pattern());
                case Expr.Cmp c -> {
                    byte[] v = ((Expr.Str) c.right()).value().getBytes(StandardCharsets.UTF_8);
                    String eq = local("len == " + v.length + " && " + at(v, "0").replace("chars.get(p + 0 + ", "chars.get(p + "));
                    yield c.op().equals("==") ? eq : local("!" + eq);
                }
                case Expr.In i -> {
                    String any = local("false");
                    for (Expr x : i.list()) {
                        byte[] v = ((Expr.Str) x).value().getBytes(StandardCharsets.UTF_8);
                        out.append("                ").append(any).append(" = ").append(any).append(" || (len == ").append(v.length).append(" && ")
                                .append(at(v, "0")).append(");\n");
                    }
                    yield any;
                }
                case Expr.Not x -> local("!" + gen(x.child()));
                case Expr.And a -> {
                    String l = gen(a.left());
                    String r = gen(a.right());
                    yield local(l + " && " + r);
                }
                case Expr.Or o -> {
                    String l = gen(o.left());
                    String r = gen(o.right());
                    yield local(l + " || " + r);
                }
                default -> throw new IllegalArgumentException(e.toString());
            };
        }

        /**
         * LIKE: the pattern's pieces between {@code %} matched left to right, each at the leftmost place it fits
         * (which finds a match whenever one exists); the first piece anchored at the start and the last at the end
         * unless the pattern begins or ends with {@code %}.
         */
        private String like(String pattern) {
            String[] parts = pattern.split("%", -1);
            if (parts.length == 1) {
                byte[] v = pattern.getBytes(StandardCharsets.UTF_8);
                return local("len == " + v.length + " && " + at(v, "0"));
            }
            String ok = local("true");
            String q = "q" + n++;
            out.append("                int ").append(q).append(" = 0;\n");
            for (int k = 0; k < parts.length; k++) {
                byte[] v = parts[k].getBytes(StandardCharsets.UTF_8);
                if (v.length == 0) {
                    continue;
                }
                if (k == 0) {
                    out.append("                ").append(ok).append(" = len >= ").append(v.length).append(" && ").append(at(v, "0")).append(";\n")
                            .append("                ").append(q).append(" = ").append(v.length).append(";\n");
                } else if (k == parts.length - 1) {
                    out.append("                ").append(ok).append(" = ").append(ok).append(" && len - ").append(q).append(" >= ").append(v.length)
                            .append(" && ").append(at(v, "(len - " + v.length + ")")).append(";\n");
                } else {
                    String f = "f" + n++;
                    out.append("                int ").append(f).append(" = -1;\n")
                            .append("                for (int i = ").append(q).append("; i <= len - ").append(v.length).append(" && ").append(f)
                            .append(" < 0; i++) {\n")
                            .append("                    if (").append(at(v, "i")).append(") {\n")
                            .append("                        ").append(f).append(" = i;\n")
                            .append("                    }\n")
                            .append("                }\n")
                            .append("                ").append(ok).append(" = ").append(ok).append(" && ").append(f).append(" >= 0;\n")
                            .append("                ").append(q).append(" = ").append(f).append(" + ").append(v.length).append(";\n");
                }
            }
            return ok;
        }
    }

    private static int stringSlot(List<Integer> strCols, int field) {
        int at = strCols.indexOf(field);
        if (at >= 0) {
            return at;
        }
        strCols.add(field);
        return strCols.size() - 1;
    }

    /** Points the next execution at {@code files}, written from target row {@code offset}. */
    void set(List<ParquetTable.FileRows> files, int offset) {
        long rows = files.stream().mapToLong(ParquetTable.FileRows::rows).sum();
        if (rows > stride) {
            throw new IllegalArgumentException(table.def().name() + ": " + rows + " rows in a batch sized for " + stride);
        }
        paths.setLength(0);
        for (ParquetTable.FileRows f : files) {
            if (paths.length() > 0) {
                paths.append('\n');
            }
            paths.append(f.file());
        }
        rowsHolder[0] = rows;
        rp.set(ROWS, (int) rows);
        rp.set(OFFSET, offset);
        bad.set(0, 0);
    }

    int rows() {
        return (int) rowsHolder[0];
    }

    /** Throws if the last execution met a value its column cannot hold. */
    void check() {
        int b = bad.get(0);
        if (b != 0) {
            throw new IllegalStateException(table.def().name() + "." + columns.get(b - 1).name() + ": a value in "
                    + paths.toString().replace('\n', ' ') + " is outside the column's range, not exact at its scale, or not in its dictionary");
        }
    }
}

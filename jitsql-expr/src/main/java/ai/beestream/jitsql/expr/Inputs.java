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

import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.WireType;

/**
 * The arrays a generated kernel reads, in parameter order ({@code c0, c1, ...}), and where it reads each:
 * the scanned table's columns at the current row ({@code index} "row"), and columns a join brings in at the
 * join's position in its build arrays ({@code index} "j<n>" for probe {@code n}). A joined column is loaded
 * once per row into a local {@code v<i>}, after the row passes its own tests (see {@link #gate}).
 *
 * <p>A join is a {@link Probe}: its build side stored rows at index {@code key - lo} of arrays sized to the
 * build key's range, and a row of the scanned table matches when its key is in that range and the build
 * stored something there (the presence column at that index is not {@code absent}). An anti probe inverts
 * the test: a row passes when its key is out of the range or nothing is stored there.
 */
public record Inputs(List<Column> columns, List<String> index, List<Probe> probes) {
    /**
     * A join probe: {@code key} names the probe-side key column (an input), {@code [lo, hi]} is the build key's
     * range, and {@code presence} names the input whose value at the join index is {@code absent} where no build
     * row has that key. An {@code outer} probe (a left join) keeps every row, and reads 0 for the build's
     * columns where it has no row: the count and sums of an aggregate's build.
     */
    public record Probe(String key, long lo, long hi, String presence, long absent, boolean anti, List<String> keys, List<String> buildKeys, int bits,
            boolean outer) {
        public Probe(String key, long lo, long hi, String presence, long absent, boolean anti) {
            this(key, lo, hi, presence, absent, anti, key == null ? List.of() : List.of(key), List.of(), 0, false);
        }

        /** True for a probe of a {@link HashBuildKernel} table: {@code presence} names the table of row ids. */
        public boolean hashed() {
            return bits > 0;
        }
    }

    public Inputs {
        columns = List.copyOf(columns);
        index = List.copyOf(index);
        probes = List.copyOf(probes);
        if (index.size() != columns.size()) {
            throw new IllegalArgumentException(index.size() + " indexes for " + columns.size() + " columns");
        }
    }

    /** Only the scanned table's columns, all read at the current row. */
    public static Inputs rows(List<Column> columns) {
        return new Inputs(columns, columns.stream().map(c -> "row").toList(), List.of());
    }

    public static Builder builder() {
        return new Builder();
    }

    public int indexOf(String name) {
        for (int i = 0; i < columns.size(); i++) {
            if (columns.get(i).name().equals(name)) {
                return i;
            }
        }
        return -1;
    }

    Column column(String name) {
        int i = indexOf(name);
        if (i < 0) {
            throw new IllegalArgumentException("column " + name + " is not a kernel input");
        }
        return columns.get(i);
    }

    /** The source that reads {@code name}'s value for the current row: a table read, or a joined column's local. */
    public String read(String name) {
        int i = indexOf(name);
        if (i < 0) {
            throw new IllegalArgumentException("column " + name + " is not a kernel input");
        }
        return reads().get(i);
    }

    private List<String> reads() {
        List<String> r = new ArrayList<>();
        for (int i = 0; i < columns.size(); i++) {
            r.add(index.get(i).equals("row") ? "c" + i + ".get(row)" : "v" + i);
        }
        return r;
    }

    /** True if {@code name} is read at the current row, not through a join. */
    boolean local(String name) {
        return index.get(indexOf(name)).equals("row");
    }

    /** The join index of probe {@code p}: its key's position in the build arrays. */
    String joinIndex(Probe p) {
        if (p.key() == null) {
            return "0";
        }
        String k = read(p.key());
        String off = p.lo() == 0 ? k : "(" + k + " - " + p.lo() + (column(p.key()).wire() == WireType.I64 ? "L" : "") + ")";
        return column(p.key()).wire() == WireType.I64 ? "((int) " + off + ")" : off;
    }

    /**
     * The test that probe {@code p}'s key falls in the build range, or null when its statistics say it always
     * does. A NULL key is outside it: it matches no build row.
     */
    private String rangeGuard(Probe p) {
        if (p.key() == null) {
            return null;
        }
        Column k = column(p.key());
        List<String> terms = new ArrayList<>();
        String key = read(p.key());
        if (k.nullable()) {
            terms.add("(" + key + " != " + k.nullValue() + (k.wire() == WireType.I64 ? "L" : "") + ")");
        }
        if (k.lo() < p.lo()) {
            terms.add("(" + key + " >= " + p.lo() + (k.wire() == WireType.I64 ? "L" : "") + ")");
        }
        if (k.valueHi() > p.hi()) {
            terms.add("(" + key + " <= " + p.hi() + (k.wire() == WireType.I64 ? "L" : "") + ")");
        }
        return terms.isEmpty() ? null : String.join(" && ", terms);
    }

    /**
     * Nested tests a row must pass, opened by {@code open} (which ends inside the innermost block) and closed
     * by {@code close}. {@code local} is the conjunction of the predicate's conjuncts that read only the current
     * row: the generator may hoist reads out of it.
     */
    public record Gate(String local, String open, String close) {
    }

    /**
     * The row tests: first the conjuncts of {@code predicate} that read only the current row; then, per join in
     * order, its range test, its index, its presence test and the loads of its other columns; last the conjuncts
     * that read joined columns. A row reads a build array only once its cheap tests pass, and each joined value
     * once.
     */
    Gate gate(Codegen cg, Expr predicate) {
        List<Expr> conj = new ArrayList<>();
        if (predicate != null) {
            flatten(predicate, conj);
        }
        List<String> local = new ArrayList<>();
        List<String> later = new ArrayList<>();
        for (Expr e : conj) {
            if (Expr.columns(e).stream().allMatch(this::local)) {
                local.add(cg.condition(e).src());
            } else {
                later.add(cg.condition(e).src());
            }
        }
        String localCond = local.isEmpty() ? "true" : "(" + String.join(" && ", local) + ")";
        StringBuilder open = new StringBuilder();
        int depth = 0;
        if (probes.isEmpty()) {
            List<String> all = new ArrayList<>(local);
            all.addAll(later);
            open.append("if (").append(all.isEmpty() ? "true" : "(" + String.join(" && ", all) + ")").append(") {\n");
            return new Gate(localCond, open.toString(), "}\n");
        }
        open.append("if (").append(localCond).append(") {\n");
        depth++;
        for (int n = 0; n < probes.size(); n++) {
            Probe p = probes.get(n);
            if (p.hashed()) {
                // Linear probing from the keys' slot to their row id, or to an empty slot (no match).
                List<String> own = p.keys().stream().map(this::read).toList();
                StringBuilder same = new StringBuilder();
                for (int k = 0; k < own.size(); k++) {
                    same.append(k == 0 ? "" : " && ").append("(c").append(indexOf(p.buildKeys().get(k))).append(".get(id) == ").append(own.get(k)).append(")");
                }
                int mask = (1 << p.bits()) - 1;
                String t = "c" + indexOf(p.presence());
                // A row with a NULL key matches nothing: it skips the walk.
                List<String> nullKeys = new ArrayList<>();
                for (String key : p.keys()) {
                    Column kc = column(key);
                    if (kc.nullable()) {
                        nullKeys.add("(" + read(key) + " == " + kc.nullValue() + (kc.wire() == WireType.I64 ? "L" : "") + ")");
                    }
                }
                open.append("int j").append(n).append(" = -1;\n")
                        .append("int hs").append(n).append(" = ").append(HashBuildKernel.hash(own, p.bits())).append(";\n")
                        .append("boolean w").append(n).append(" = ").append(nullKeys.isEmpty() ? "true" : "!(" + String.join(" || ", nullKeys) + ")").append(";\n")
                        .append("for (int q = 0; q <= ").append(mask).append(" && w").append(n).append("; q++) {\n")
                        .append("int id = ").append(t).append(".get(hs").append(n).append(");\n")
                        .append("if (id < 0) {\nw").append(n).append(" = false;\n")
                        .append("} else if (").append(same).append(") {\nj").append(n).append(" = id;\nw").append(n).append(" = false;\n")
                        .append("} else {\nhs").append(n).append(" = (hs").append(n).append(" + 1) & ").append(mask).append(";\n}\n}\n");
                open.append("if ((j").append(n).append(p.anti() ? " < 0" : " >= 0").append(")) {\n");
                depth++;
                if (!p.anti()) {
                    // The table column's value is the build row id itself, a key to group by.
                    for (int i = 0; i < columns.size(); i++) {
                        if (index.get(i).equals("j" + n)) {
                            String v = columns.get(i).name().equals(p.presence()) ? "j" + n : "c" + i + ".get(j" + n + ")";
                            open.append(columns.get(i).wire() == WireType.I64 ? "long" : "int").append(" v").append(i).append(" = ").append(v).append(";\n");
                        }
                    }
                }
                // The tests on joined columns, once this build's are loaded.
                if (n == probes.size() - 1 && !later.isEmpty()) {
                    open.append("if (").append(String.join(" && ", later)).append(") {\n");
                    depth++;
                }
                continue;
            }
            if (p.anti()) {
                // No match: the key is out of the build's range, or nothing is stored at its index.
                String range = rangeGuard(p);
                String pres = presenceArray(p) + ".get(" + joinIndex(p) + ")";
                String match = "(" + pres + " != " + p.absent() + ")";
                List<String> terms = new ArrayList<>();
                terms.add("!(" + (range == null ? match : "(" + range + ") && " + match) + ")");
                if (n == probes.size() - 1) {
                    terms.addAll(later);
                }
                open.append("if (").append(String.join(" && ", terms)).append(") {\n");
                depth++;
                continue;
            }
            String range = rangeGuard(p);
            if (p.outer()) {
                // Every row passes; outside the build's range, or where it has no row, its columns read 0.
                open.append("int j").append(n).append(" = ").append(range == null ? joinIndex(p) : "(" + range + ") ? " + joinIndex(p) + " : -1").append(";\n");
                for (int i = 0; i < columns.size(); i++) {
                    if (index.get(i).equals("j" + n)) {
                        String t = columns.get(i).wire() == WireType.I64 ? "long" : "int";
                        open.append(t).append(" v").append(i).append(" = j").append(n).append(" >= 0 ? c").append(i).append(".get(j").append(n)
                                .append(") : ").append(columns.get(i).wire() == WireType.I64 ? "0L" : "0").append(";\n");
                    }
                }
                if (n == probes.size() - 1 && !later.isEmpty()) {
                    open.append("if (").append(String.join(" && ", later)).append(") {\n");
                    depth++;
                }
                continue;
            }
            if (range != null) {
                open.append("if (").append(range).append(") {\n");
                depth++;
            }
            open.append("int j").append(n).append(" = ").append(joinIndex(p)).append(";\n");
            // The presence column first: most rows of a selective join read nothing else of the build.
            int presence = indexOf(p.presence());
            open.append(load(presence, n)).append("if (").append(read(p.presence())).append(" != ").append(p.absent()).append(") {\n");
            depth++;
            for (int i = 0; i < columns.size(); i++) {
                if (i != presence && index.get(i).equals("j" + n)) {
                    open.append(load(i, n));
                }
            }
            if (n == probes.size() - 1 && !later.isEmpty()) {
                open.append("if (").append(String.join(" && ", later)).append(") {\n");
                depth++;
            }
        }
        return new Gate(localCond, open.toString(), "}\n".repeat(depth));
    }

    /** Declares the local of joined column {@code i}, read at probe {@code n}'s index. */
    private String load(int i, int n) {
        return (columns.get(i).wire() == WireType.I64 ? "long" : "int") + " v" + i + " = c" + i + ".get(j" + n + ");\n";
    }

    /** The parameter holding probe {@code p}'s presence column. */
    private String presenceArray(Probe p) {
        return "c" + indexOf(p.presence());
    }

    private static void flatten(Expr e, List<Expr> out) {
        if (e instanceof Expr.And a) {
            flatten(a.left(), out);
            flatten(a.right(), out);
        } else {
            out.add(e);
        }
    }

    Codegen codegen() {
        return Codegen.withReads(columns, reads());
    }

    /** Builds inputs: table columns first, then each probe's key, presence and payload columns. */
    public static final class Builder {
        private final List<Column> columns = new ArrayList<>();
        private final List<String> index = new ArrayList<>();
        private final List<Probe> probes = new ArrayList<>();

        /** A column of the scanned table. */
        public Builder row(Column c) {
            columns.add(c);
            index.add("row");
            return this;
        }

        /**
         * A join: {@code key} (already an input) indexes arrays of build range {@code [lo, hi]}; {@code presence}
         * holds {@code absent} where there is no build row; {@code payload} are the build arrays' columns (the
         * presence column among them, or first if it is a column of its own).
         */
        public Builder probe(String key, long lo, long hi, Column presence, long absent, List<Column> payload) {
            return probe(key, lo, hi, presence, absent, payload, false);
        }

        /** As {@link #probe(String, long, long, Column, long, List)}; an {@code anti} probe passes rows with no match and has no payload. */
        /** A left join's probe: as {@link #probe}, keeping every row, with 0 for the payload where there is no match. */
        public Builder outerProbe(String key, long lo, long hi, Column presence, List<Column> payload) {
            probe(key, lo, hi, presence, 0, payload, false);
            Probe p = probes.remove(probes.size() - 1);
            probes.add(new Probe(p.key(), p.lo(), p.hi(), p.presence(), p.absent(), false, p.keys(), p.buildKeys(), 0, true));
            return this;
        }

        public Builder probe(String key, long lo, long hi, Column presence, long absent, List<Column> payload, boolean anti) {
            // A null key reads index 0 of the build: a build with one row, such as an aggregate without groups.
            if (key != null) {
                new Inputs(columns, index, probes).column(key);
            }
            if (anti && !payload.isEmpty()) {
                throw new IllegalArgumentException("an anti join brings in no columns");
            }
            Probe p = new Probe(key, lo, hi, presence.name(), absent, anti);
            String idx = "j" + probes.size();
            if (!payload.contains(presence)) {
                columns.add(presence);
                index.add(idx);
            }
            for (Column c : payload) {
                columns.add(c);
                index.add(idx);
            }
            probes.add(p);
            return this;
        }

        /**
         * A probe of a hash table ({@link HashBuildKernel}) on several keys: {@code keys} (inputs already) are
         * looked up in {@code table}, a column of row ids; {@code buildKeys} and {@code payload} are the build
         * table's columns, read at the row id found. An {@code anti} probe passes rows with no match.
         */
        public Builder hashProbe(List<String> keys, Column table, int bits, List<Column> buildKeys, List<Column> payload, boolean anti) {
            Inputs cur = new Inputs(columns, index, probes);
            keys.forEach(cur::column);
            String idx = "j" + probes.size();
            columns.add(table);
            index.add(idx);
            List<String> bk = new ArrayList<>();
            for (Column c : buildKeys) {
                columns.add(c);
                index.add(idx);
                bk.add(c.name());
            }
            for (Column c : payload) {
                if (!buildKeys.contains(c)) {
                    columns.add(c);
                    index.add(idx);
                }
            }
            probes.add(new Probe(keys.get(0), 0, 0, table.name(), -1, anti, List.copyOf(keys), bk, bits, false));
            return this;
        }

        public Inputs build() {
            return new Inputs(columns, index, probes);
        }
    }
}

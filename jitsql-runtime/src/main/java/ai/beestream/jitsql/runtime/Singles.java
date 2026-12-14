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

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

import ai.beestream.jitsql.expr.Expr;

/**
 * {@code SINGLE} aggregates: a column's value, which must be the same on every row of the group. The aggregate's
 * input joins a {@code MIXED} build of itself on the group key, which flags the keys whose values differ; the
 * device sums the value, the flag and the rows, and the host checks that no flag is set and divides.
 */
final class Singles {
    private Singles() {
    }

    /** {@code n} with its aggregate's {@code SINGLE} aggregates replaced, or {@code n} itself if it has none. */
    static PlanNode rewrite(PlanNode n) {
        return switch (n) {
            case PlanNode.Sort s -> rewrite(s.input()) instanceof PlanNode r && r != s.input() ? new PlanNode.Sort(r, s.by()) : s;
            case PlanNode.Limit l -> rewrite(l.input()) instanceof PlanNode r && r != l.input() ? new PlanNode.Limit(r, l.n()) : l;
            case PlanNode.Aggregate a when has(a) -> {
                if (a.groupBy().size() != 1) {
                    throw new UnsupportedOperationException("SINGLE needs one group column, an integer key");
                }
                String key = a.groupBy().get(0);
                PlanNode input = a.input();
                List<Agg> aggs = new ArrayList<>();
                for (Agg g : a.aggs()) {
                    if (g.func() != Agg.Func.SINGLE) {
                        aggs.add(g);
                        continue;
                    }
                    input = input.join(a.input().aggregate(List.of(key), Agg.mixed(mixed(g), g.arg())), key, key);
                    aggs.add(Agg.sum(sum(g), g.arg()));
                    aggs.add(Agg.sum(flags(g), Expr.col(mixed(g))));
                    aggs.add(Agg.count(rows(g)));
                }
                yield new PlanNode.Aggregate(input, a.groupBy(), aggs);
            }
            default -> n;
        };
    }

    /** The aggregate under {@code n}'s sort and limit, if it has {@code SINGLE} aggregates. */
    static PlanNode.Aggregate find(PlanNode n) {
        return switch (n) {
            case PlanNode.Sort s -> find(s.input());
            case PlanNode.Limit l -> find(l.input());
            case PlanNode.Aggregate a when has(a) -> a;
            default -> null;
        };
    }

    /** The result of {@code a} from that of its rewrite: each {@code SINGLE} checked and put in its place. */
    static Result finish(PlanNode.Aggregate a, Result r) {
        List<String> cols = new ArrayList<>(a.groupBy());
        a.aggs().forEach(g -> cols.add(g.name()));
        List<Object[]> rows = new ArrayList<>();
        for (Object[] in : r.rows()) {
            Object[] out = new Object[cols.size()];
            for (int i = 0; i < a.groupBy().size(); i++) {
                out[i] = in[r.columns().indexOf(a.groupBy().get(i))];
            }
            for (int i = 0; i < a.aggs().size(); i++) {
                Agg g = a.aggs().get(i);
                int c = a.groupBy().size() + i;
                if (g.func() != Agg.Func.SINGLE) {
                    out[c] = in[r.columns().indexOf(g.name())];
                    continue;
                }
                BigDecimal s = num(in[r.columns().indexOf(sum(g))]);
                BigDecimal f = num(in[r.columns().indexOf(flags(g))]);
                BigDecimal k = num(in[r.columns().indexOf(rows(g))]);
                if (f.signum() != 0) {
                    throw new IllegalStateException("SINGLE " + g.name() + ": a group has different values");
                }
                BigDecimal v = s.divide(k);
                out[c] = v.scale() <= 0 ? (Object) v.longValueExact() : v;
            }
            rows.add(out);
        }
        return new Result(cols, rows);
    }

    private static boolean has(PlanNode.Aggregate a) {
        return a.aggs().stream().anyMatch(g -> g.func() == Agg.Func.SINGLE);
    }

    private static String sum(Agg g) {
        return "$sum_" + g.name();
    }

    private static String flags(Agg g) {
        return "$mixed_rows_" + g.name();
    }

    private static String mixed(Agg g) {
        return "$mixed_" + g.name();
    }

    private static String rows(Agg g) {
        return "$n_" + g.name();
    }

    private static BigDecimal num(Object v) {
        return v instanceof BigDecimal b ? b : new BigDecimal(String.valueOf(v));
    }
}

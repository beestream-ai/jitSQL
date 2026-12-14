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
package ai.beestream.jitsql.calcite;

import java.util.ArrayList;
import java.util.List;

import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelHomogeneousShuttle;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.tools.RelBuilder;

/**
 * Plan rewrites that give jitSQL the shapes it runs, applied after decorrelation.
 *
 * <ul>
 *   <li>A filter on {@code IS NULL} or {@code IS NOT NULL} of the marker a decorrelated {@code NOT EXISTS},
 *       {@code EXISTS} or {@code IN} leaves (an outer join with a set of distinct keys and a constant
 *       {@code TRUE}) becomes an anti or semi join with the set's input.</li>
 *   <li>A join condition that is an {@code OR} whose branches share conditions has them pulled out, so a
 *       shared equality becomes the join key.</li>
 * </ul>
 */
final class Rewrites {
    private Rewrites() {
    }

    static RelNode apply(RelNode root, RelBuilder builder) {
        return root.accept(new RelHomogeneousShuttle() {
            @Override
            public RelNode visit(RelNode other) {
                RelNode n = super.visit(other);
                if (n instanceof Join j) {
                    RexNode c = RexUtil.pullFactors(j.getCluster().getRexBuilder(), j.getCondition());
                    if (!c.equals(j.getCondition())) {
                        return j.copy(j.getTraitSet(), c, j.getLeft(), j.getRight(), j.getJoinType(), j.isSemiJoinDone());
                    }
                }
                if (n instanceof Filter f) {
                    RexNode c = RexUtil.pullFactors(f.getCluster().getRexBuilder(), f.getCondition());
                    if (!c.equals(f.getCondition())) {
                        f = (Filter) f.copy(f.getTraitSet(), f.getInput(), c);
                    }
                    RelNode r = marker(f, builder);
                    return r != null ? r : f;
                }
                return n;
            }
        });
    }

    /** A set of distinct keys with a constant {@code TRUE} marker field: its input and, per output field, the input field or -1 for the marker. */
    private record Marked(RelNode input, int[] fields) {
    }

    private static boolean isTrue(RexNode e) {
        return e instanceof RexLiteral l && Boolean.TRUE.equals(l.getValueAs(Boolean.class));
    }

    /** {@code n} as a set of distinct keys with a marker, or null. */
    private static Marked marked(RelNode n) {
        if (n instanceof Project p && p.getInput() instanceof Aggregate a && a.getAggCallList().isEmpty() && a.getGroupType() == Aggregate.Group.SIMPLE) {
            int[] fields = new int[p.getProjects().size()];
            boolean marker = false;
            for (int i = 0; i < fields.length; i++) {
                RexNode e = p.getProjects().get(i);
                if (e instanceof RexInputRef r) {
                    fields[i] = a.getGroupSet().nth(r.getIndex());
                } else if (isTrue(e)) {
                    fields[i] = -1;
                    marker = true;
                } else {
                    return null;
                }
            }
            return marker ? new Marked(a.getInput(), fields) : null;
        }
        if (n instanceof Aggregate a && a.getGroupType() == Aggregate.Group.SIMPLE && !a.getAggCallList().isEmpty()) {
            for (AggregateCall c : a.getAggCallList()) {
                boolean constant = switch (c.getAggregation().getKind()) {
                    case MIN, MAX, ANY_VALUE, SINGLE_VALUE -> c.getArgList().size() == 1 && constantTrue(a.getInput(), c.getArgList().get(0));
                    case LITERAL_AGG -> c.rexList.size() == 1 && isTrue(c.rexList.get(0));
                    default -> false;
                };
                if (!constant || c.filterArg >= 0 || c.isDistinct()) {
                    return null;
                }
            }
            int[] fields = new int[a.getGroupCount() + a.getAggCallList().size()];
            for (int i = 0; i < fields.length; i++) {
                fields[i] = i < a.getGroupCount() ? a.getGroupSet().nth(i) : -1;
            }
            return new Marked(a.getInput(), fields);
        }
        return null;
    }

    private static boolean constantTrue(RelNode n, int field) {
        return n instanceof Project p && isTrue(p.getProjects().get(field));
    }

    /**
     * {@code f} rewritten when it keeps rows of an outer join with a marked set by its marker being null (an anti
     * join) or not null (a semi join), or null.
     */
    private static RelNode marker(Filter f, RelBuilder builder) {
        Project project = f.getInput() instanceof Project p ? p : null;
        RelNode below = project != null ? project.getInput() : f.getInput();
        if (!(below instanceof Join j) || (j.getJoinType() != JoinRelType.LEFT && j.getJoinType() != JoinRelType.RIGHT)) {
            return null;
        }
        boolean rightNullable = j.getJoinType() == JoinRelType.LEFT;
        RelNode preserved = rightNullable ? j.getLeft() : j.getRight();
        RelNode nullable = rightNullable ? j.getRight() : j.getLeft();
        Marked m = marked(nullable);
        if (m == null) {
            return null;
        }
        int leftCount = j.getLeft().getRowType().getFieldCount();
        int nullableStart = rightNullable ? leftCount : 0;
        int preservedStart = rightNullable ? 0 : leftCount;
        List<RexNode> conjuncts = RelOptUtil.conjunctions(f.getCondition());
        int which = -1;
        boolean anti = false;
        for (int i = 0; i < conjuncts.size() && which < 0; i++) {
            RexNode c = conjuncts.get(i);
            if ((c.getKind() == SqlKind.IS_NULL || c.getKind() == SqlKind.IS_NOT_NULL) && ((RexCall) c).getOperands().get(0) instanceof RexInputRef r) {
                int field = r.getIndex();
                if (project != null) {
                    if (!(project.getProjects().get(field) instanceof RexInputRef pr)) {
                        continue;
                    }
                    field = pr.getIndex();
                }
                int local = field - nullableStart;
                if (local >= 0 && local < m.fields().length && m.fields()[local] < 0) {
                    which = i;
                    anti = c.getKind() == SqlKind.IS_NULL;
                }
            }
        }
        if (which < 0) {
            return null;
        }
        // The join condition: equalities of a preserved field and a key of the set.
        List<int[]> pairs = new ArrayList<>();
        for (RexNode c : RelOptUtil.conjunctions(j.getCondition())) {
            if (c.getKind() != SqlKind.EQUALS || !(((RexCall) c).getOperands().get(0) instanceof RexInputRef a)
                    || !(((RexCall) c).getOperands().get(1) instanceof RexInputRef b)) {
                return null;
            }
            int x = a.getIndex();
            int y = b.getIndex();
            int[] pair = pair(x, y, preservedStart, preserved, nullableStart, m);
            if (pair == null) {
                pair = pair(y, x, preservedStart, preserved, nullableStart, m);
            }
            if (pair == null) {
                return null;
            }
            pairs.add(pair);
        }
        if (pairs.isEmpty()) {
            return null;
        }
        RexBuilder rex = f.getCluster().getRexBuilder();
        builder.push(preserved).push(m.input());
        List<RexNode> on = new ArrayList<>();
        for (int[] p : pairs) {
            on.add(builder.equals(builder.field(2, 0, p[0]), builder.field(2, 1, p[1])));
        }
        builder.join(anti ? JoinRelType.ANTI : JoinRelType.SEMI, on);
        // The join's fields again: the set's are null (anti) or the equal preserved keys and TRUE (semi).
        List<RexNode> fields = new ArrayList<>();
        List<RelDataTypeField> types = j.getRowType().getFieldList();
        for (int i = 0; i < types.size(); i++) {
            RexNode e;
            int local = i - nullableStart;
            if (local >= 0 && local < m.fields().length) {
                if (anti) {
                    e = rex.makeNullLiteral(types.get(i).getType());
                } else if (m.fields()[local] < 0) {
                    e = rex.makeLiteral(true);
                } else {
                    int key = -1;
                    for (int[] p : pairs) {
                        if (p[1] == m.fields()[local]) {
                            key = p[0];
                        }
                    }
                    if (key < 0) {
                        return null;
                    }
                    e = builder.field(key);
                }
            } else {
                e = builder.field(i - preservedStart);
            }
            fields.add(rex.ensureType(types.get(i).getType(), e, true));
        }
        builder.project(fields, j.getRowType().getFieldNames(), true);
        if (project != null) {
            RelNode in = builder.build();
            builder.push(project.copy(project.getTraitSet(), in, project.getProjects(), project.getRowType()));
        }
        List<RexNode> rest = new ArrayList<>(conjuncts);
        rest.remove(which);
        builder.filter(rest);
        return builder.build();
    }

    /** {@code {preserved field, set input field}} if {@code x} is a preserved field and {@code y} a key of the set. */
    private static int[] pair(int x, int y, int preservedStart, RelNode preserved, int nullableStart, Marked m) {
        int px = x - preservedStart;
        int ly = y - nullableStart;
        if (px < 0 || px >= preserved.getRowType().getFieldCount() || ly < 0 || ly >= m.fields().length || m.fields()[ly] < 0) {
            return null;
        }
        return new int[] {px, m.fields()[ly]};
    }
}

package ai.beestream.jitexec.runtime;

import java.util.List;

import ai.beestream.jitexec.expr.Expr;

/**
 * A logical query plan: a tree of relational operators. Build one fluently:
 *
 * <pre>
 * PlanNode q6 = PlanNode.scan("lineitem")
 *         .filter(and(ge(col("l_shipdate"), date("1994-01-01")), ...))
 *         .aggregate(List.of(), Agg.sum("revenue", mul(col("l_extendedprice"), col("l_discount"))));
 * </pre>
 */
public sealed interface PlanNode {
    record Scan(String table) implements PlanNode {
    }

    record Filter(PlanNode input, Expr predicate) implements PlanNode {
    }

    /** Groups by the named columns (none: one group) and computes the aggregates, in this column order: keys, then aggregates. */
    record Aggregate(PlanNode input, List<String> groupBy, List<Agg> aggs) implements PlanNode {
        public Aggregate {
            groupBy = List.copyOf(groupBy);
            aggs = List.copyOf(aggs);
        }
    }

    /** Sorts by output columns, ascending unless named with a leading {@code -}. */
    record Sort(PlanNode input, List<String> by) implements PlanNode {
        public Sort {
            by = List.copyOf(by);
        }
    }

    static PlanNode scan(String table) {
        return new Scan(table);
    }

    default PlanNode filter(Expr predicate) {
        return new Filter(this, predicate);
    }

    default PlanNode aggregate(List<String> groupBy, Agg... aggs) {
        return new Aggregate(this, groupBy, List.of(aggs));
    }

    default PlanNode orderBy(String... by) {
        return new Sort(this, List.of(by));
    }
}

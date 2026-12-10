package ai.beestream.jitexec.bench;

import static ai.beestream.jitexec.columnar.SqlType.DATE;
import static ai.beestream.jitexec.columnar.SqlType.INTEGER;
import static ai.beestream.jitexec.columnar.SqlType.STRING;
import static ai.beestream.jitexec.columnar.SqlType.decimal;
import static ai.beestream.jitexec.columnar.TableDef.table;
import static ai.beestream.jitexec.expr.Expr.and;
import static ai.beestream.jitexec.expr.Expr.between;
import static ai.beestream.jitexec.expr.Expr.col;
import static ai.beestream.jitexec.expr.Expr.date;
import static ai.beestream.jitexec.expr.Expr.dec;
import static ai.beestream.jitexec.expr.Expr.eq;
import static ai.beestream.jitexec.expr.Expr.ge;
import static ai.beestream.jitexec.expr.Expr.gt;
import static ai.beestream.jitexec.expr.Expr.in;
import static ai.beestream.jitexec.expr.Expr.ne;
import static ai.beestream.jitexec.expr.Expr.or;
import static ai.beestream.jitexec.expr.Expr.str;
import static ai.beestream.jitexec.expr.Expr.when;
import static ai.beestream.jitexec.expr.Expr.le;
import static ai.beestream.jitexec.expr.Expr.lit;
import static ai.beestream.jitexec.expr.Expr.lt;
import static ai.beestream.jitexec.expr.Expr.mul;
import static ai.beestream.jitexec.expr.Expr.sub;

import java.util.List;

import ai.beestream.jitexec.columnar.Catalog;
import ai.beestream.jitexec.expr.Expr;
import ai.beestream.jitexec.runtime.Agg;
import ai.beestream.jitexec.runtime.PlanNode;

/**
 * TPC-H: the schema and the queries as plans.
 *
 * <p>Money columns are decimals with 2 digits, as the specification defines them. {@code l_quantity} is
 * declared with scale 0: the specification's generator only produces whole quantities, and the decoder
 * refuses any value that is not exact at the declared scale, so a file that breaks this fails loudly.
 */
public final class Tpch {
    private Tpch() {
    }

    public static Catalog catalog() {
        return new Catalog()
                .add(table("lineitem").col("l_orderkey", INTEGER).col("l_partkey", INTEGER).col("l_suppkey", INTEGER).col("l_linenumber", INTEGER)
                        .col("l_quantity", decimal(0)).col("l_extendedprice", decimal(2)).col("l_discount", decimal(2)).col("l_tax", decimal(2))
                        .col("l_returnflag", STRING).col("l_linestatus", STRING).col("l_shipdate", DATE).col("l_commitdate", DATE)
                        .col("l_receiptdate", DATE).col("l_shipinstruct", STRING).col("l_shipmode", STRING).col("l_comment", STRING).build())
                .add(table("orders").col("o_orderkey", INTEGER).col("o_custkey", INTEGER).col("o_orderstatus", STRING).col("o_totalprice", decimal(2))
                        .col("o_orderdate", DATE).col("o_orderpriority", STRING).col("o_clerk", STRING).col("o_shippriority", INTEGER)
                        .col("o_comment", STRING).build())
                .add(table("customer").col("c_custkey", INTEGER).col("c_name", STRING).col("c_address", STRING).col("c_nationkey", INTEGER)
                        .col("c_phone", STRING).col("c_acctbal", decimal(2)).col("c_mktsegment", STRING).col("c_comment", STRING).build())
                .add(table("part").col("p_partkey", INTEGER).col("p_name", STRING).col("p_mfgr", STRING).col("p_brand", STRING).col("p_type", STRING)
                        .col("p_size", INTEGER).col("p_container", STRING).col("p_retailprice", decimal(2)).col("p_comment", STRING).build())
                .add(table("supplier").col("s_suppkey", INTEGER).col("s_name", STRING).col("s_address", STRING).col("s_nationkey", INTEGER)
                        .col("s_phone", STRING).col("s_acctbal", decimal(2)).col("s_comment", STRING).build())
                .add(table("partsupp").col("ps_partkey", INTEGER).col("ps_suppkey", INTEGER).col("ps_availqty", INTEGER)
                        .col("ps_supplycost", decimal(2)).col("ps_comment", STRING).build())
                .add(table("nation").col("n_nationkey", INTEGER).col("n_name", STRING).col("n_regionkey", INTEGER).col("n_comment", STRING).build())
                .add(table("region").col("r_regionkey", INTEGER).col("r_name", STRING).col("r_comment", STRING).build());
    }

    /** Pricing summary report. */
    public static PlanNode q1() {
        Expr discPrice = mul(col("l_extendedprice"), sub(lit(1), col("l_discount")));
        return PlanNode.scan("lineitem")
                .filter(le(col("l_shipdate"), date("1998-09-02")))
                .aggregate(List.of("l_returnflag", "l_linestatus"),
                        Agg.sum("sum_qty", col("l_quantity")),
                        Agg.sum("sum_base_price", col("l_extendedprice")),
                        Agg.sum("sum_disc_price", discPrice),
                        Agg.sum("sum_charge", mul(discPrice, Expr.add(lit(1), col("l_tax")))),
                        Agg.avg("avg_qty", col("l_quantity")),
                        Agg.avg("avg_price", col("l_extendedprice")),
                        Agg.avg("avg_disc", col("l_discount")),
                        Agg.count("count_order"))
                .orderBy("l_returnflag", "l_linestatus");
    }

    /** Forecasting revenue change. */
    public static PlanNode q6() {
        return PlanNode.scan("lineitem")
                .filter(and(ge(col("l_shipdate"), date("1994-01-01")), lt(col("l_shipdate"), date("1995-01-01")),
                        between(col("l_discount"), dec("0.05"), dec("0.07")), lt(col("l_quantity"), lit(24))))
                .aggregate(List.of(), Agg.sum("revenue", mul(col("l_extendedprice"), col("l_discount"))));
    }

    /** Shipping priority: the ten unshipped orders of the BUILDING segment with the highest revenue. */
    public static PlanNode q3() {
        PlanNode customers = PlanNode.scan("customer").filter(eq(col("c_mktsegment"), str("BUILDING")));
        PlanNode orders = PlanNode.scan("orders").filter(lt(col("o_orderdate"), date("1995-03-15")))
                .join(customers, "o_custkey", "c_custkey");
        return PlanNode.scan("lineitem")
                .filter(gt(col("l_shipdate"), date("1995-03-15")))
                .join(orders, "l_orderkey", "o_orderkey")
                .aggregate(List.of("l_orderkey", "o_orderdate", "o_shippriority"),
                        Agg.sum("revenue", mul(col("l_extendedprice"), sub(lit(1), col("l_discount")))))
                .orderBy("-revenue", "o_orderdate")
                .limit(10)
                .select("l_orderkey", "revenue", "o_orderdate", "o_shippriority");
    }

    /** Shipping modes and order priority. */
    public static PlanNode q12() {
        Expr high = or(eq(col("o_orderpriority"), str("1-URGENT")), eq(col("o_orderpriority"), str("2-HIGH")));
        Expr low = and(ne(col("o_orderpriority"), str("1-URGENT")), ne(col("o_orderpriority"), str("2-HIGH")));
        return PlanNode.scan("lineitem")
                .filter(and(in(col("l_shipmode"), str("MAIL"), str("SHIP")), lt(col("l_commitdate"), col("l_receiptdate")),
                        lt(col("l_shipdate"), col("l_commitdate")), ge(col("l_receiptdate"), date("1994-01-01")),
                        lt(col("l_receiptdate"), date("1995-01-01"))))
                .join(PlanNode.scan("orders"), "l_orderkey", "o_orderkey")
                .aggregate(List.of("l_shipmode"),
                        Agg.sum("high_line_count", when(high, lit(1), lit(0))),
                        Agg.sum("low_line_count", when(low, lit(1), lit(0))))
                .orderBy("l_shipmode");
    }

    public static PlanNode query(int q) {
        return switch (q) {
            case 1 -> q1();
            case 3 -> q3();
            case 6 -> q6();
            case 12 -> q12();
            default -> throw new IllegalArgumentException("query " + q + " is not a plan yet (1, 3, 6 and 12 are)");
        };
    }
}

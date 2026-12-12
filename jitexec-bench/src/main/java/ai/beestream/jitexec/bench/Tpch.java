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
import static ai.beestream.jitexec.expr.Expr.div;
import static ai.beestream.jitexec.expr.Expr.like;
import static ai.beestream.jitexec.expr.Expr.when;
import static ai.beestream.jitexec.expr.Expr.year;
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

    private static Expr revenue() {
        return mul(col("l_extendedprice"), sub(lit(1), col("l_discount")));
    }

    /** Order priority checking: orders of a quarter with at least one line received after its commit date. */
    public static PlanNode q4() {
        PlanNode late = PlanNode.scan("lineitem").filter(lt(col("l_commitdate"), col("l_receiptdate")));
        return PlanNode.scan("orders")
                .filter(and(ge(col("o_orderdate"), date("1993-07-01")), lt(col("o_orderdate"), date("1993-10-01"))))
                .semiJoin(late, "o_orderkey", "l_orderkey")
                .aggregate(List.of("o_orderpriority"), Agg.count("order_count"))
                .orderBy("o_orderpriority");
    }

    /** Local supplier volume: revenue in ASIA from orders of 1994 whose customer and supplier share a nation. */
    public static PlanNode q5() {
        PlanNode asia = PlanNode.scan("region").filter(eq(col("r_name"), str("ASIA")));
        PlanNode nations = PlanNode.scan("nation").join(asia, "n_regionkey", "r_regionkey");
        PlanNode suppliers = PlanNode.scan("supplier").join(nations, "s_nationkey", "n_nationkey");
        PlanNode orders = PlanNode.scan("orders").filter(and(ge(col("o_orderdate"), date("1994-01-01")), lt(col("o_orderdate"), date("1995-01-01"))))
                .join(PlanNode.scan("customer"), "o_custkey", "c_custkey");
        return PlanNode.scan("lineitem")
                .join(orders, "l_orderkey", "o_orderkey")
                .join(suppliers, "l_suppkey", "s_suppkey")
                .filter(eq(col("c_nationkey"), col("s_nationkey")))
                .aggregate(List.of("n_name"), Agg.sum("revenue", revenue()))
                .orderBy("-revenue");
    }

    /**
     * Returned item reporting: the 20 customers with the most revenue lost to returns in a quarter. The
     * customers' names, addresses and comments join the top 20 after the aggregate.
     */
    public static PlanNode q10() {
        PlanNode orders = PlanNode.scan("orders").filter(and(ge(col("o_orderdate"), date("1993-10-01")), lt(col("o_orderdate"), date("1994-01-01"))));
        return PlanNode.scan("lineitem")
                .filter(eq(col("l_returnflag"), str("R")))
                .join(orders, "l_orderkey", "o_orderkey")
                .aggregate(List.of("o_custkey"), Agg.sum("revenue", revenue()))
                .orderBy("-revenue", "o_custkey")
                .limit(20)
                .join(PlanNode.scan("customer").join(PlanNode.scan("nation"), "c_nationkey", "n_nationkey"), "o_custkey", "c_custkey")
                .select("c_custkey", "c_name", "revenue", "c_acctbal", "n_name", "c_address", "c_phone", "c_comment");
    }

    /**
     * Product type profit: profit on parts whose name contains "green", by supplier nation and year. Lines join
     * their part supply (part and supplier: a join on two keys) for its cost.
     */
    public static PlanNode q9() {
        PlanNode green = PlanNode.scan("part").filter(like(col("p_name"), "%green%"));
        PlanNode suppliers = PlanNode.scan("supplier").join(PlanNode.scan("nation"), "s_nationkey", "n_nationkey");
        PlanNode orders = PlanNode.scan("orders").derive("o_year", year(col("o_orderdate")));
        return PlanNode.scan("lineitem")
                .semiJoin(green, "l_partkey", "p_partkey")
                .join(PlanNode.scan("partsupp"), List.of("l_partkey", "l_suppkey"), List.of("ps_partkey", "ps_suppkey"))
                .join(suppliers, "l_suppkey", "s_suppkey")
                .join(orders, "l_orderkey", "o_orderkey")
                .aggregate(List.of("n_name", "o_year"), Agg.sum("sum_profit", sub(revenue(), mul(col("ps_supplycost"), col("l_quantity")))))
                .orderBy("n_name", "-o_year");
    }

    /**
     * Potential part promotion: suppliers in Canada with a part named "forest..." of which they hold more than
     * half the quantity they shipped in 1994. The lines of those parts sum into their part supply rows (grouped by
     * its two keys), the condition keeps the rows that qualify, and their suppliers join on the host.
     */
    public static PlanNode q20() {
        PlanNode forest = PlanNode.scan("part").filter(like(col("p_name"), "forest%"));
        PlanNode suppliers = PlanNode.scan("supplier").join(PlanNode.scan("nation"), "s_nationkey", "n_nationkey");
        return PlanNode.scan("lineitem")
                .filter(and(ge(col("l_shipdate"), date("1994-01-01")), lt(col("l_shipdate"), date("1995-01-01"))))
                .semiJoin(forest, "l_partkey", "p_partkey")
                .join(PlanNode.scan("partsupp"), List.of("l_partkey", "l_suppkey"), List.of("ps_partkey", "ps_suppkey"))
                .aggregate(List.of("ps_partkey", "ps_suppkey", "ps_availqty"), Agg.sum("qty", col("l_quantity")))
                .filter(gt(col("ps_availqty"), mul(dec("0.5"), col("qty"))))
                .aggregate(List.of("ps_suppkey"))
                .join(suppliers, "ps_suppkey", "s_suppkey")
                .filter(eq(col("n_name"), str("CANADA")))
                .select("s_name", "s_address")
                .orderBy("s_name");
    }

    /** Promotion effect: the share of a month's revenue from promoted parts, in percent. */
    public static PlanNode q14() {
        return PlanNode.scan("lineitem")
                .filter(and(ge(col("l_shipdate"), date("1995-09-01")), lt(col("l_shipdate"), date("1995-10-01"))))
                .join(PlanNode.scan("part"), "l_partkey", "p_partkey")
                .aggregate(List.of(),
                        Agg.sum("promo", when(like(col("p_type"), "PROMO%"), revenue(), lit(0))),
                        Agg.sum("revenue", revenue()))
                .project(PlanNode.as("promo_revenue", div(mul(dec("100.00"), col("promo")), col("revenue"))));
    }

    /** Discounted revenue: three brand, container, size and quantity combinations shipped by air in person. */
    public static PlanNode q19() {
        Expr[] brands = { str("Brand#12"), str("Brand#23"), str("Brand#34") };
        Expr[][] containers = { { str("SM CASE"), str("SM BOX"), str("SM PACK"), str("SM PKG") },
                { str("MED BAG"), str("MED BOX"), str("MED PKG"), str("MED PACK") },
                { str("LG CASE"), str("LG BOX"), str("LG PACK"), str("LG PKG") } };
        int[] minQty = { 1, 10, 20 };
        int[] maxSize = { 5, 10, 15 };
        Expr parts = null;
        Expr lines = null;
        for (int i = 0; i < 3; i++) {
            Expr part = and(eq(col("p_brand"), brands[i]), in(col("p_container"), containers[i]), between(col("p_size"), lit(1), lit(maxSize[i])));
            Expr line = and(part, between(col("l_quantity"), lit(minQty[i]), lit(minQty[i] + 10)));
            parts = parts == null ? part : or(parts, part);
            lines = lines == null ? line : or(lines, line);
        }
        return PlanNode.scan("lineitem")
                .filter(and(in(col("l_shipmode"), str("AIR"), str("AIR REG")), eq(col("l_shipinstruct"), str("DELIVER IN PERSON"))))
                .join(PlanNode.scan("part").filter(parts), "l_partkey", "p_partkey")
                .filter(lines)
                .aggregate(List.of(), Agg.sum("revenue", revenue()));
    }

    public static PlanNode query(int q) {
        return switch (q) {
            case 1 -> q1();
            case 3 -> q3();
            case 4 -> q4();
            case 5 -> q5();
            case 6 -> q6();
            case 9 -> q9();
            case 10 -> q10();
            case 12 -> q12();
            case 14 -> q14();
            case 19 -> q19();
            case 20 -> q20();
            default -> throw new IllegalArgumentException("query " + q + " is not a plan yet (1, 3, 4, 5, 6, 9, 10, 12, 14, 19 and 20 are)");
        };
    }
}

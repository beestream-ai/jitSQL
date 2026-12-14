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
package ai.beestream.jitsql.bench;

import static ai.beestream.jitsql.columnar.SqlType.DATE;
import static ai.beestream.jitsql.columnar.SqlType.INTEGER;
import static ai.beestream.jitsql.columnar.SqlType.STRING;
import static ai.beestream.jitsql.columnar.SqlType.decimal;
import static ai.beestream.jitsql.columnar.TableDef.table;
import static ai.beestream.jitsql.expr.Expr.and;
import static ai.beestream.jitsql.expr.Expr.between;
import static ai.beestream.jitsql.expr.Expr.col;
import static ai.beestream.jitsql.expr.Expr.date;
import static ai.beestream.jitsql.expr.Expr.dec;
import static ai.beestream.jitsql.expr.Expr.eq;
import static ai.beestream.jitsql.expr.Expr.ge;
import static ai.beestream.jitsql.expr.Expr.gt;
import static ai.beestream.jitsql.expr.Expr.in;
import static ai.beestream.jitsql.expr.Expr.ne;
import static ai.beestream.jitsql.expr.Expr.not;
import static ai.beestream.jitsql.expr.Expr.or;
import static ai.beestream.jitsql.expr.Expr.str;
import static ai.beestream.jitsql.expr.Expr.div;
import static ai.beestream.jitsql.expr.Expr.like;
import static ai.beestream.jitsql.expr.Expr.when;
import static ai.beestream.jitsql.expr.Expr.year;
import static ai.beestream.jitsql.expr.Expr.digits;
import static ai.beestream.jitsql.expr.Expr.maxOver;
import static ai.beestream.jitsql.expr.Expr.sumOver;
import static ai.beestream.jitsql.expr.Expr.le;
import static ai.beestream.jitsql.expr.Expr.lit;
import static ai.beestream.jitsql.expr.Expr.lt;
import static ai.beestream.jitsql.expr.Expr.mul;
import static ai.beestream.jitsql.expr.Expr.sub;

import java.util.List;

import ai.beestream.jitsql.columnar.Catalog;
import ai.beestream.jitsql.expr.Expr;
import ai.beestream.jitsql.runtime.Agg;
import ai.beestream.jitsql.runtime.PlanNode;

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

    /**
     * Minimum cost supplier: for each brass part of size 15, the European supplier with the lowest supply cost.
     * A {@code MIN} build gives each part's lowest European cost; partsupp rows at that cost group by part, and a
     * checked {@code SINGLE} aggregate carries the one supplier of each. Part, supplier and nation columns join
     * in on the host.
     */
    public static PlanNode q2() {
        PlanNode europe = PlanNode.scan("nation").semiJoin(PlanNode.scan("region").filter(eq(col("r_name"), str("EUROPE"))), "n_regionkey",
                "r_regionkey");
        PlanNode europeSuppliers = PlanNode.scan("supplier").semiJoin(europe, "s_nationkey", "n_nationkey");
        PlanNode minCost = PlanNode.scan("partsupp")
                .semiJoin(europeSuppliers, "ps_suppkey", "s_suppkey")
                .aggregate(List.of("ps_partkey"), Agg.min("min_cost", col("ps_supplycost")));
        PlanNode parts = PlanNode.scan("part").filter(and(eq(col("p_size"), lit(15)), like(col("p_type"), "%BRASS")));
        return PlanNode.scan("partsupp")
                .semiJoin(parts, "ps_partkey", "p_partkey")
                .semiJoin(europeSuppliers, "ps_suppkey", "s_suppkey")
                .join(minCost, "ps_partkey", "ps_partkey")
                .filter(eq(col("ps_supplycost"), col("min_cost")))
                .aggregate(List.of("ps_partkey"), Agg.single("supplier", col("ps_suppkey")))
                .join(PlanNode.scan("part"), "ps_partkey", "p_partkey")
                .join(PlanNode.scan("supplier"), "supplier", "s_suppkey")
                .join(PlanNode.scan("nation"), "s_nationkey", "n_nationkey")
                .select("s_acctbal", "s_name", "n_name", "p_partkey", "p_mfgr", "s_address", "s_phone", "s_comment")
                .orderBy("-s_acctbal", "n_name", "s_name", "p_partkey")
                .limit(100);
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
     * Volume shipping: revenue between France and Germany, by supplier nation, customer nation and year. Nation
     * plays two parts, so each takes its own names for its columns.
     */
    public static PlanNode q7() {
        PlanNode n1 = PlanNode.scan("nation").derive("supp_nation", col("n_name")).derive("n1_nationkey", col("n_nationkey"))
                .filter(in(col("supp_nation"), str("FRANCE"), str("GERMANY")));
        PlanNode n2 = PlanNode.scan("nation").derive("cust_nation", col("n_name")).derive("n2_nationkey", col("n_nationkey"))
                .filter(in(col("cust_nation"), str("FRANCE"), str("GERMANY")));
        PlanNode suppliers = PlanNode.scan("supplier").join(n1, "s_nationkey", "n1_nationkey");
        PlanNode orders = PlanNode.scan("orders").join(PlanNode.scan("customer").join(n2, "c_nationkey", "n2_nationkey"), "o_custkey", "c_custkey");
        return PlanNode.scan("lineitem")
                .filter(between(col("l_shipdate"), date("1995-01-01"), date("1996-12-31")))
                .derive("l_year", year(col("l_shipdate")))
                .join(suppliers, "l_suppkey", "s_suppkey")
                .join(orders, "l_orderkey", "o_orderkey")
                .filter(or(and(eq(col("supp_nation"), str("FRANCE")), eq(col("cust_nation"), str("GERMANY"))),
                        and(eq(col("supp_nation"), str("GERMANY")), eq(col("cust_nation"), str("FRANCE")))))
                .aggregate(List.of("supp_nation", "cust_nation", "l_year"), Agg.sum("revenue", revenue()))
                .orderBy("supp_nation", "cust_nation", "l_year");
    }

    /** National market share: Brazil's share of American revenue on one part type, by year. */
    public static PlanNode q8() {
        PlanNode america = PlanNode.scan("region").filter(eq(col("r_name"), str("AMERICA")));
        PlanNode n1 = PlanNode.scan("nation").derive("n1_nationkey", col("n_nationkey")).join(america, "n_regionkey", "r_regionkey");
        PlanNode orders = PlanNode.scan("orders")
                .filter(between(col("o_orderdate"), date("1995-01-01"), date("1996-12-31")))
                .derive("o_year", year(col("o_orderdate")))
                .semiJoin(PlanNode.scan("customer").semiJoin(n1, "c_nationkey", "n1_nationkey"), "o_custkey", "c_custkey");
        PlanNode n2 = PlanNode.scan("nation").derive("nation", col("n_name")).derive("n2_nationkey", col("n_nationkey"));
        return PlanNode.scan("lineitem")
                .semiJoin(PlanNode.scan("part").filter(eq(col("p_type"), str("ECONOMY ANODIZED STEEL"))), "l_partkey", "p_partkey")
                .join(orders, "l_orderkey", "o_orderkey")
                .join(PlanNode.scan("supplier").join(n2, "s_nationkey", "n2_nationkey"), "l_suppkey", "s_suppkey")
                .aggregate(List.of("o_year"), Agg.sum("brazil", when(eq(col("nation"), str("BRAZIL")), revenue(), lit(0))), Agg.sum("volume", revenue()))
                .orderBy("o_year")
                .project(PlanNode.as("o_year", col("o_year")), PlanNode.as("mkt_share", div(col("brazil"), col("volume"))));
    }

    /**
     * Important stock identification: German suppliers' stock value per part, where it is more than a fraction
     * of their total. The total is a sum over the result's rows.
     */
    public static PlanNode q11() {
        PlanNode germany = PlanNode.scan("nation").filter(eq(col("n_name"), str("GERMANY")));
        return PlanNode.scan("partsupp")
                .join(PlanNode.scan("supplier").join(germany, "s_nationkey", "n_nationkey"), "ps_suppkey", "s_suppkey")
                .aggregate(List.of("ps_partkey"), Agg.sum("value", mul(col("ps_supplycost"), col("ps_availqty"))))
                .filter(gt(col("value"), mul(sumOver(col("value")), dec("0.0001000000"))))
                .orderBy("-value");
    }

    /** Top supplier: the suppliers with the most revenue in a quarter (the maximum over the result's rows). */
    public static PlanNode q15() {
        return PlanNode.scan("lineitem")
                .filter(and(ge(col("l_shipdate"), date("1996-01-01")), lt(col("l_shipdate"), date("1996-04-01"))))
                .aggregate(List.of("l_suppkey"), Agg.sum("total_revenue", revenue()))
                .filter(eq(col("total_revenue"), maxOver(col("total_revenue"))))
                .join(PlanNode.scan("supplier"), "l_suppkey", "s_suppkey")
                .select("s_suppkey", "s_name", "s_address", "s_phone", "total_revenue")
                .orderBy("s_suppkey");
    }

    /**
     * Small-quantity-order revenue: the yearly loss if lines under a fifth of their part's average quantity were
     * dropped, for one brand and container. Each part's quantity sum and line count are an aggregate joined as
     * a build; {@code l_quantity < 0.2 * avg} is compared as {@code l_quantity * count < 0.2 * sum}.
     */
    public static PlanNode q17() {
        PlanNode parts = PlanNode.scan("part").filter(and(eq(col("p_brand"), str("Brand#23")), eq(col("p_container"), str("MED BOX"))));
        PlanNode perPart = PlanNode.scan("lineitem")
                .semiJoin(parts, "l_partkey", "p_partkey")
                .aggregate(List.of("l_partkey"), Agg.sum("part_qty", col("l_quantity")), Agg.count("part_lines"));
        return PlanNode.scan("lineitem")
                .join(perPart, "l_partkey", "l_partkey")
                .filter(lt(mul(col("l_quantity"), col("part_lines")), mul(dec("0.2"), col("part_qty"))))
                .aggregate(List.of(), Agg.sum("total", col("l_extendedprice")))
                .project(PlanNode.as("avg_yearly", div(col("total"), dec("7.0"))));
    }

    /**
     * Large volume customer: the 100 most expensive orders of more than 300 units. Lines sum per order; the
     * condition on the sum is the aggregate's HAVING, and the customers' names join the top 100.
     */
    public static PlanNode q18() {
        return PlanNode.scan("lineitem")
                .join(PlanNode.scan("orders"), "l_orderkey", "o_orderkey")
                .aggregate(List.of("l_orderkey", "o_custkey", "o_orderdate", "o_totalprice"), Agg.sum("sum_qty", col("l_quantity")))
                .filter(gt(col("sum_qty"), lit(300)))
                .orderBy("-o_totalprice", "o_orderdate")
                .limit(100)
                .join(PlanNode.scan("customer"), "o_custkey", "c_custkey")
                .select("c_name", "c_custkey", "l_orderkey", "o_orderdate", "o_totalprice", "sum_qty");
    }

    /**
     * Suppliers who kept orders waiting: Saudi suppliers' late lines in finished orders where another supplier
     * also shipped and was not late. Per order, two {@code MIXED} aggregates tell whether its lines, and its late
     * lines, come from more than one supplier: the line's order must have several suppliers, and its late lines
     * only one (this line's).
     */
    public static PlanNode q21() {
        PlanNode saudi = PlanNode.scan("supplier").semiJoin(PlanNode.scan("nation").filter(eq(col("n_name"), str("SAUDI ARABIA"))), "s_nationkey",
                "n_nationkey");
        Expr late = gt(col("l_receiptdate"), col("l_commitdate"));
        PlanNode suppliers = PlanNode.scan("lineitem").aggregate(List.of("l_orderkey"), Agg.mixed("several", col("l_suppkey")));
        PlanNode lateSuppliers = PlanNode.scan("lineitem").filter(late).aggregate(List.of("l_orderkey"), Agg.mixed("several_late", col("l_suppkey")));
        return PlanNode.scan("lineitem")
                .filter(late)
                .semiJoin(PlanNode.scan("orders").filter(eq(col("o_orderstatus"), str("F"))), "l_orderkey", "o_orderkey")
                .semiJoin(saudi, "l_suppkey", "s_suppkey")
                .join(suppliers, "l_orderkey", "l_orderkey")
                .join(lateSuppliers, "l_orderkey", "l_orderkey")
                .filter(and(eq(col("several"), lit(1)), eq(col("several_late"), lit(0))))
                .aggregate(List.of("l_suppkey"), Agg.count("numwait"))
                .join(PlanNode.scan("supplier"), "l_suppkey", "s_suppkey")
                .select("s_name", "numwait")
                .orderBy("-numwait", "s_name")
                .limit(100);
    }

    /**
     * Global sales opportunity: customers in seven country codes with no orders and an account balance above the
     * codes' average, counted by code. The code is a number derived from the phone's first two digits; the
     * average is a scalar subquery whose sum and count join every row, compared as {@code bal * n > sum}.
     */
    public static PlanNode q22() {
        Expr[] codes = {lit(13), lit(31), lit(23), lit(29), lit(30), lit(18), lit(17)};
        PlanNode average = PlanNode.scan("customer")
                .derive("cntrycode", digits(col("c_phone"), 1, 2))
                .filter(and(gt(col("c_acctbal"), dec("0.00")), in(col("cntrycode"), codes)))
                .aggregate(List.of(), Agg.sum("bal_sum", col("c_acctbal")), Agg.count("bal_n"));
        return PlanNode.scan("customer")
                .derive("cntrycode", digits(col("c_phone"), 1, 2))
                .filter(in(col("cntrycode"), codes))
                .antiJoin(PlanNode.scan("orders"), "c_custkey", "o_custkey")
                .crossJoin(average)
                .filter(gt(mul(col("c_acctbal"), col("bal_n")), col("bal_sum")))
                .aggregate(List.of("cntrycode"), Agg.count("numcust"), Agg.sum("totacctbal", col("c_acctbal")))
                .orderBy("cntrycode");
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

    /**
     * Parts/supplier relationship: suppliers per brand, type and size who can supply parts of the given sizes
     * and have no complaints. {@code COUNT(DISTINCT)} over 187,500 groups at most (25 brands, 150 types, 50
     * sizes).
     */
    public static PlanNode q16() {
        PlanNode parts = PlanNode.scan("part").filter(and(ne(col("p_brand"), str("Brand#45")), not(like(col("p_type"), "MEDIUM POLISHED%")),
                in(col("p_size"), lit(49), lit(14), lit(23), lit(45), lit(19), lit(3), lit(36), lit(9))));
        PlanNode complaints = PlanNode.scan("supplier").filter(like(col("s_comment"), "%Customer%Complaints%"));
        return PlanNode.scan("partsupp")
                .antiJoin(complaints, "ps_suppkey", "s_suppkey")
                .join(parts, "ps_partkey", "p_partkey")
                .aggregate(List.of("p_brand", "p_type", "p_size"), Agg.countDistinct("supplier_cnt", col("ps_suppkey")))
                .orderBy("-supplier_cnt", "p_brand", "p_type", "p_size");
    }

    /**
     * Customer distribution: how many customers have each number of orders (not about special requests),
     * customers without orders included. Orders count per customer as an aggregate, left-joined to customer.
     */
    public static PlanNode q13() {
        PlanNode counts = PlanNode.scan("orders")
                .filter(not(like(col("o_comment"), "%special%requests%")))
                .aggregate(List.of("o_custkey"), Agg.count("c_count"));
        return PlanNode.scan("customer")
                .leftJoin(counts, "c_custkey", "o_custkey")
                .aggregate(List.of("c_count"), Agg.count("custdist"))
                .orderBy("-custdist", "-c_count");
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
            case 2 -> q2();
            case 3 -> q3();
            case 4 -> q4();
            case 5 -> q5();
            case 6 -> q6();
            case 7 -> q7();
            case 8 -> q8();
            case 9 -> q9();
            case 10 -> q10();
            case 11 -> q11();
            case 12 -> q12();
            case 13 -> q13();
            case 14 -> q14();
            case 15 -> q15();
            case 16 -> q16();
            case 17 -> q17();
            case 18 -> q18();
            case 19 -> q19();
            case 20 -> q20();
            case 21 -> q21();
            case 22 -> q22();
            default -> throw new IllegalArgumentException("query " + q + " is not a plan yet (all 22 are)");
        };
    }
}

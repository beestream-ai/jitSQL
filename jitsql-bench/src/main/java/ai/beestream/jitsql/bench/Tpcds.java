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
import static ai.beestream.jitsql.expr.Expr.dec;
import static ai.beestream.jitsql.expr.Expr.in;
import static ai.beestream.jitsql.expr.Expr.or;
import static ai.beestream.jitsql.expr.Expr.coalesce;
import static ai.beestream.jitsql.expr.Expr.date;
import static ai.beestream.jitsql.expr.Expr.digits;
import static ai.beestream.jitsql.expr.Expr.le;
import static ai.beestream.jitsql.expr.Expr.ne;
import static ai.beestream.jitsql.expr.Expr.nullValue;
import static ai.beestream.jitsql.expr.Expr.sub;
import static ai.beestream.jitsql.expr.Expr.substr;
import static ai.beestream.jitsql.expr.Expr.lower;
import static ai.beestream.jitsql.expr.Expr.abs;
import static ai.beestream.jitsql.expr.Expr.lt;
import static ai.beestream.jitsql.expr.Expr.isNull;
import static ai.beestream.jitsql.expr.Expr.div;
import static ai.beestream.jitsql.expr.Expr.gt;
import static ai.beestream.jitsql.expr.Expr.isNotNull;
import static ai.beestream.jitsql.expr.Expr.mul;
import static ai.beestream.jitsql.expr.Expr.when;
import static ai.beestream.jitsql.expr.Expr.not;
import static ai.beestream.jitsql.expr.Expr.upper;
import static ai.beestream.jitsql.expr.Expr.sqrt;
import static ai.beestream.jitsql.expr.Expr.round;
import static ai.beestream.jitsql.expr.Expr.like;
import static ai.beestream.jitsql.expr.Expr.concat;
import static ai.beestream.jitsql.expr.Expr.add;
import static ai.beestream.jitsql.expr.Expr.col;
import static ai.beestream.jitsql.expr.Expr.eq;
import static ai.beestream.jitsql.expr.Expr.ge;
import static ai.beestream.jitsql.expr.Expr.lit;
import static ai.beestream.jitsql.expr.Expr.str;

import java.util.List;

import ai.beestream.jitsql.columnar.Catalog;
import ai.beestream.jitsql.expr.Expr;
import ai.beestream.jitsql.runtime.Agg;
import ai.beestream.jitsql.runtime.PlanNode;

/**
 * TPC-DS: the schema and the queries as plans, following DuckDB's text of each query.
 *
 * <p>Every money column is a decimal with 2 digits, as the specification defines them. Foreign keys of the
 * fact tables may be NULL.
 */
public final class Tpcds {
    private Tpcds() {
    }

    public static Catalog catalog() {
        return new Catalog()
                .add(table("call_center").col("cc_call_center_sk", INTEGER).col("cc_call_center_id", STRING).col("cc_rec_start_date", DATE).col("cc_rec_end_date", DATE).col("cc_closed_date_sk", INTEGER).col("cc_open_date_sk", INTEGER).col("cc_name", STRING).col("cc_class", STRING).col("cc_employees", INTEGER).col("cc_sq_ft", INTEGER).col("cc_hours", STRING).col("cc_manager", STRING).col("cc_mkt_id", INTEGER).col("cc_mkt_class", STRING).col("cc_mkt_desc", STRING).col("cc_market_manager", STRING).col("cc_division", INTEGER).col("cc_division_name", STRING).col("cc_company", INTEGER).col("cc_company_name", STRING).col("cc_street_number", STRING).col("cc_street_name", STRING).col("cc_street_type", STRING).col("cc_suite_number", STRING).col("cc_city", STRING).col("cc_county", STRING).col("cc_state", STRING).col("cc_zip", STRING).col("cc_country", STRING).col("cc_gmt_offset", decimal(2)).col("cc_tax_percentage", decimal(2)).build())
                .add(table("catalog_page").col("cp_catalog_page_sk", INTEGER).col("cp_catalog_page_id", STRING).col("cp_start_date_sk", INTEGER).col("cp_end_date_sk", INTEGER).col("cp_department", STRING).col("cp_catalog_number", INTEGER).col("cp_catalog_page_number", INTEGER).col("cp_description", STRING).col("cp_type", STRING).build())
                .add(table("catalog_returns").col("cr_returned_date_sk", INTEGER).col("cr_returned_time_sk", INTEGER).col("cr_item_sk", INTEGER).col("cr_refunded_customer_sk", INTEGER).col("cr_refunded_cdemo_sk", INTEGER).col("cr_refunded_hdemo_sk", INTEGER).col("cr_refunded_addr_sk", INTEGER).col("cr_returning_customer_sk", INTEGER).col("cr_returning_cdemo_sk", INTEGER).col("cr_returning_hdemo_sk", INTEGER).col("cr_returning_addr_sk", INTEGER).col("cr_call_center_sk", INTEGER).col("cr_catalog_page_sk", INTEGER).col("cr_ship_mode_sk", INTEGER).col("cr_warehouse_sk", INTEGER).col("cr_reason_sk", INTEGER).col("cr_order_number", INTEGER).col("cr_return_quantity", INTEGER).col("cr_return_amount", decimal(2)).col("cr_return_tax", decimal(2)).col("cr_return_amt_inc_tax", decimal(2)).col("cr_fee", decimal(2)).col("cr_return_ship_cost", decimal(2)).col("cr_refunded_cash", decimal(2)).col("cr_reversed_charge", decimal(2)).col("cr_store_credit", decimal(2)).col("cr_net_loss", decimal(2)).build())
                .add(table("catalog_sales").col("cs_sold_date_sk", INTEGER).col("cs_sold_time_sk", INTEGER).col("cs_ship_date_sk", INTEGER).col("cs_bill_customer_sk", INTEGER).col("cs_bill_cdemo_sk", INTEGER).col("cs_bill_hdemo_sk", INTEGER).col("cs_bill_addr_sk", INTEGER).col("cs_ship_customer_sk", INTEGER).col("cs_ship_cdemo_sk", INTEGER).col("cs_ship_hdemo_sk", INTEGER).col("cs_ship_addr_sk", INTEGER).col("cs_call_center_sk", INTEGER).col("cs_catalog_page_sk", INTEGER).col("cs_ship_mode_sk", INTEGER).col("cs_warehouse_sk", INTEGER).col("cs_item_sk", INTEGER).col("cs_promo_sk", INTEGER).col("cs_order_number", INTEGER).col("cs_quantity", INTEGER).col("cs_wholesale_cost", decimal(2)).col("cs_list_price", decimal(2)).col("cs_sales_price", decimal(2)).col("cs_ext_discount_amt", decimal(2)).col("cs_ext_sales_price", decimal(2)).col("cs_ext_wholesale_cost", decimal(2)).col("cs_ext_list_price", decimal(2)).col("cs_ext_tax", decimal(2)).col("cs_coupon_amt", decimal(2)).col("cs_ext_ship_cost", decimal(2)).col("cs_net_paid", decimal(2)).col("cs_net_paid_inc_tax", decimal(2)).col("cs_net_paid_inc_ship", decimal(2)).col("cs_net_paid_inc_ship_tax", decimal(2)).col("cs_net_profit", decimal(2)).build())
                .add(table("customer").col("c_customer_sk", INTEGER).col("c_customer_id", STRING).col("c_current_cdemo_sk", INTEGER).col("c_current_hdemo_sk", INTEGER).col("c_current_addr_sk", INTEGER).col("c_first_shipto_date_sk", INTEGER).col("c_first_sales_date_sk", INTEGER).col("c_salutation", STRING).col("c_first_name", STRING).col("c_last_name", STRING).col("c_preferred_cust_flag", STRING).col("c_birth_day", INTEGER).col("c_birth_month", INTEGER).col("c_birth_year", INTEGER).col("c_birth_country", STRING).col("c_login", STRING).col("c_email_address", STRING).col("c_last_review_date_sk", INTEGER).build())
                .add(table("customer_address").col("ca_address_sk", INTEGER).col("ca_address_id", STRING).col("ca_street_number", STRING).col("ca_street_name", STRING).col("ca_street_type", STRING).col("ca_suite_number", STRING).col("ca_city", STRING).col("ca_county", STRING).col("ca_state", STRING).col("ca_zip", STRING).col("ca_country", STRING).col("ca_gmt_offset", decimal(2)).col("ca_location_type", STRING).build())
                .add(table("customer_demographics").col("cd_demo_sk", INTEGER).col("cd_gender", STRING).col("cd_marital_status", STRING).col("cd_education_status", STRING).col("cd_purchase_estimate", INTEGER).col("cd_credit_rating", STRING).col("cd_dep_count", INTEGER).col("cd_dep_employed_count", INTEGER).col("cd_dep_college_count", INTEGER).build())
                .add(table("date_dim").col("d_date_sk", INTEGER).col("d_date_id", STRING).col("d_date", DATE).col("d_month_seq", INTEGER).col("d_week_seq", INTEGER).col("d_quarter_seq", INTEGER).col("d_year", INTEGER).col("d_dow", INTEGER).col("d_moy", INTEGER).col("d_dom", INTEGER).col("d_qoy", INTEGER).col("d_fy_year", INTEGER).col("d_fy_quarter_seq", INTEGER).col("d_fy_week_seq", INTEGER).col("d_day_name", STRING).col("d_quarter_name", STRING).col("d_holiday", STRING).col("d_weekend", STRING).col("d_following_holiday", STRING).col("d_first_dom", INTEGER).col("d_last_dom", INTEGER).col("d_same_day_ly", INTEGER).col("d_same_day_lq", INTEGER).col("d_current_day", STRING).col("d_current_week", STRING).col("d_current_month", STRING).col("d_current_quarter", STRING).col("d_current_year", STRING).build())
                .add(table("household_demographics").col("hd_demo_sk", INTEGER).col("hd_income_band_sk", INTEGER).col("hd_buy_potential", STRING).col("hd_dep_count", INTEGER).col("hd_vehicle_count", INTEGER).build())
                .add(table("income_band").col("ib_income_band_sk", INTEGER).col("ib_lower_bound", INTEGER).col("ib_upper_bound", INTEGER).build())
                .add(table("inventory").col("inv_date_sk", INTEGER).col("inv_item_sk", INTEGER).col("inv_warehouse_sk", INTEGER).col("inv_quantity_on_hand", INTEGER).build())
                .add(table("item").col("i_item_sk", INTEGER).col("i_item_id", STRING).col("i_rec_start_date", DATE).col("i_rec_end_date", DATE).col("i_item_desc", STRING).col("i_current_price", decimal(2)).col("i_wholesale_cost", decimal(2)).col("i_brand_id", INTEGER).col("i_brand", STRING).col("i_class_id", INTEGER).col("i_class", STRING).col("i_category_id", INTEGER).col("i_category", STRING).col("i_manufact_id", INTEGER).col("i_manufact", STRING).col("i_size", STRING).col("i_formulation", STRING).col("i_color", STRING).col("i_units", STRING).col("i_container", STRING).col("i_manager_id", INTEGER).col("i_product_name", STRING).build())
                .add(table("promotion").col("p_promo_sk", INTEGER).col("p_promo_id", STRING).col("p_start_date_sk", INTEGER).col("p_end_date_sk", INTEGER).col("p_item_sk", INTEGER).col("p_cost", decimal(2)).col("p_response_target", INTEGER).col("p_promo_name", STRING).col("p_channel_dmail", STRING).col("p_channel_email", STRING).col("p_channel_catalog", STRING).col("p_channel_tv", STRING).col("p_channel_radio", STRING).col("p_channel_press", STRING).col("p_channel_event", STRING).col("p_channel_demo", STRING).col("p_channel_details", STRING).col("p_purpose", STRING).col("p_discount_active", STRING).build())
                .add(table("reason").col("r_reason_sk", INTEGER).col("r_reason_id", STRING).col("r_reason_desc", STRING).build())
                .add(table("ship_mode").col("sm_ship_mode_sk", INTEGER).col("sm_ship_mode_id", STRING).col("sm_type", STRING).col("sm_code", STRING).col("sm_carrier", STRING).col("sm_contract", STRING).build())
                .add(table("store").col("s_store_sk", INTEGER).col("s_store_id", STRING).col("s_rec_start_date", DATE).col("s_rec_end_date", DATE).col("s_closed_date_sk", INTEGER).col("s_store_name", STRING).col("s_number_employees", INTEGER).col("s_floor_space", INTEGER).col("s_hours", STRING).col("s_manager", STRING).col("s_market_id", INTEGER).col("s_geography_class", STRING).col("s_market_desc", STRING).col("s_market_manager", STRING).col("s_division_id", INTEGER).col("s_division_name", STRING).col("s_company_id", INTEGER).col("s_company_name", STRING).col("s_street_number", STRING).col("s_street_name", STRING).col("s_street_type", STRING).col("s_suite_number", STRING).col("s_city", STRING).col("s_county", STRING).col("s_state", STRING).col("s_zip", STRING).col("s_country", STRING).col("s_gmt_offset", decimal(2)).col("s_tax_percentage", decimal(2)).build())
                .add(table("store_returns").col("sr_returned_date_sk", INTEGER).col("sr_return_time_sk", INTEGER).col("sr_item_sk", INTEGER).col("sr_customer_sk", INTEGER).col("sr_cdemo_sk", INTEGER).col("sr_hdemo_sk", INTEGER).col("sr_addr_sk", INTEGER).col("sr_store_sk", INTEGER).col("sr_reason_sk", INTEGER).col("sr_ticket_number", INTEGER).col("sr_return_quantity", INTEGER).col("sr_return_amt", decimal(2)).col("sr_return_tax", decimal(2)).col("sr_return_amt_inc_tax", decimal(2)).col("sr_fee", decimal(2)).col("sr_return_ship_cost", decimal(2)).col("sr_refunded_cash", decimal(2)).col("sr_reversed_charge", decimal(2)).col("sr_store_credit", decimal(2)).col("sr_net_loss", decimal(2)).build())
                .add(table("store_sales").col("ss_sold_date_sk", INTEGER).col("ss_sold_time_sk", INTEGER).col("ss_item_sk", INTEGER).col("ss_customer_sk", INTEGER).col("ss_cdemo_sk", INTEGER).col("ss_hdemo_sk", INTEGER).col("ss_addr_sk", INTEGER).col("ss_store_sk", INTEGER).col("ss_promo_sk", INTEGER).col("ss_ticket_number", INTEGER).col("ss_quantity", INTEGER).col("ss_wholesale_cost", decimal(2)).col("ss_list_price", decimal(2)).col("ss_sales_price", decimal(2)).col("ss_ext_discount_amt", decimal(2)).col("ss_ext_sales_price", decimal(2)).col("ss_ext_wholesale_cost", decimal(2)).col("ss_ext_list_price", decimal(2)).col("ss_ext_tax", decimal(2)).col("ss_coupon_amt", decimal(2)).col("ss_net_paid", decimal(2)).col("ss_net_paid_inc_tax", decimal(2)).col("ss_net_profit", decimal(2)).build())
                .add(table("time_dim").col("t_time_sk", INTEGER).col("t_time_id", STRING).col("t_time", INTEGER).col("t_hour", INTEGER).col("t_minute", INTEGER).col("t_second", INTEGER).col("t_am_pm", STRING).col("t_shift", STRING).col("t_sub_shift", STRING).col("t_meal_time", STRING).build())
                .add(table("warehouse").col("w_warehouse_sk", INTEGER).col("w_warehouse_id", STRING).col("w_warehouse_name", STRING).col("w_warehouse_sq_ft", INTEGER).col("w_street_number", STRING).col("w_street_name", STRING).col("w_street_type", STRING).col("w_suite_number", STRING).col("w_city", STRING).col("w_county", STRING).col("w_state", STRING).col("w_zip", STRING).col("w_country", STRING).col("w_gmt_offset", decimal(2)).build())
                .add(table("web_page").col("wp_web_page_sk", INTEGER).col("wp_web_page_id", STRING).col("wp_rec_start_date", DATE).col("wp_rec_end_date", DATE).col("wp_creation_date_sk", INTEGER).col("wp_access_date_sk", INTEGER).col("wp_autogen_flag", STRING).col("wp_customer_sk", INTEGER).col("wp_url", STRING).col("wp_type", STRING).col("wp_char_count", INTEGER).col("wp_link_count", INTEGER).col("wp_image_count", INTEGER).col("wp_max_ad_count", INTEGER).build())
                .add(table("web_returns").col("wr_returned_date_sk", INTEGER).col("wr_returned_time_sk", INTEGER).col("wr_item_sk", INTEGER).col("wr_refunded_customer_sk", INTEGER).col("wr_refunded_cdemo_sk", INTEGER).col("wr_refunded_hdemo_sk", INTEGER).col("wr_refunded_addr_sk", INTEGER).col("wr_returning_customer_sk", INTEGER).col("wr_returning_cdemo_sk", INTEGER).col("wr_returning_hdemo_sk", INTEGER).col("wr_returning_addr_sk", INTEGER).col("wr_web_page_sk", INTEGER).col("wr_reason_sk", INTEGER).col("wr_order_number", INTEGER).col("wr_return_quantity", INTEGER).col("wr_return_amt", decimal(2)).col("wr_return_tax", decimal(2)).col("wr_return_amt_inc_tax", decimal(2)).col("wr_fee", decimal(2)).col("wr_return_ship_cost", decimal(2)).col("wr_refunded_cash", decimal(2)).col("wr_reversed_charge", decimal(2)).col("wr_account_credit", decimal(2)).col("wr_net_loss", decimal(2)).build())
                .add(table("web_sales").col("ws_sold_date_sk", INTEGER).col("ws_sold_time_sk", INTEGER).col("ws_ship_date_sk", INTEGER).col("ws_item_sk", INTEGER).col("ws_bill_customer_sk", INTEGER).col("ws_bill_cdemo_sk", INTEGER).col("ws_bill_hdemo_sk", INTEGER).col("ws_bill_addr_sk", INTEGER).col("ws_ship_customer_sk", INTEGER).col("ws_ship_cdemo_sk", INTEGER).col("ws_ship_hdemo_sk", INTEGER).col("ws_ship_addr_sk", INTEGER).col("ws_web_page_sk", INTEGER).col("ws_web_site_sk", INTEGER).col("ws_ship_mode_sk", INTEGER).col("ws_warehouse_sk", INTEGER).col("ws_promo_sk", INTEGER).col("ws_order_number", INTEGER).col("ws_quantity", INTEGER).col("ws_wholesale_cost", decimal(2)).col("ws_list_price", decimal(2)).col("ws_sales_price", decimal(2)).col("ws_ext_discount_amt", decimal(2)).col("ws_ext_sales_price", decimal(2)).col("ws_ext_wholesale_cost", decimal(2)).col("ws_ext_list_price", decimal(2)).col("ws_ext_tax", decimal(2)).col("ws_coupon_amt", decimal(2)).col("ws_ext_ship_cost", decimal(2)).col("ws_net_paid", decimal(2)).col("ws_net_paid_inc_tax", decimal(2)).col("ws_net_paid_inc_ship", decimal(2)).col("ws_net_paid_inc_ship_tax", decimal(2)).col("ws_net_profit", decimal(2)).build())
                .add(table("web_site").col("web_site_sk", INTEGER).col("web_site_id", STRING).col("web_rec_start_date", DATE).col("web_rec_end_date", DATE).col("web_name", STRING).col("web_open_date_sk", INTEGER).col("web_close_date_sk", INTEGER).col("web_class", STRING).col("web_manager", STRING).col("web_mkt_id", INTEGER).col("web_mkt_class", STRING).col("web_mkt_desc", STRING).col("web_market_manager", STRING).col("web_company_id", INTEGER).col("web_company_name", STRING).col("web_street_number", STRING).col("web_street_name", STRING).col("web_street_type", STRING).col("web_suite_number", STRING).col("web_city", STRING).col("web_county", STRING).col("web_state", STRING).col("web_zip", STRING).col("web_country", STRING).col("web_gmt_offset", decimal(2)).col("web_tax_percentage", decimal(2)).build());
    }

    /** Sales of one manufacturer's brands in November, by year. */
    public static PlanNode q3() {
        return PlanNode.scan("store_sales")
                .join(PlanNode.scan("date_dim").filter(eq(col("d_moy"), lit(11))), "ss_sold_date_sk", "d_date_sk")
                .join(PlanNode.scan("item").filter(eq(col("i_manufact_id"), lit(128))), "ss_item_sk", "i_item_sk")
                .aggregate(List.of("d_year", "i_brand", "i_brand_id"), Agg.sum("sum_agg", col("ss_ext_sales_price")))
                .orderBy("d_year", "-sum_agg", "i_brand_id")
                .limit(100)
                .select("d_year", "i_brand_id", "i_brand", "sum_agg");
    }

    /** One manager's sales in November 2000, by category. */
    public static PlanNode q42() {
        return PlanNode.scan("store_sales")
                .join(november(2000), "ss_sold_date_sk", "d_date_sk")
                .join(PlanNode.scan("item").filter(eq(col("i_manager_id"), lit(1))), "ss_item_sk", "i_item_sk")
                .aggregate(List.of("d_year", "i_category_id", "i_category"), Agg.sum("sum", col("ss_ext_sales_price")))
                .orderBy("-sum", "d_year", "i_category_id", "i_category")
                .limit(100);
    }

    /** One manager's sales in November 2000, by brand. */
    public static PlanNode q52() {
        return PlanNode.scan("store_sales")
                .join(november(2000), "ss_sold_date_sk", "d_date_sk")
                .join(PlanNode.scan("item").filter(eq(col("i_manager_id"), lit(1))), "ss_item_sk", "i_item_sk")
                .aggregate(List.of("d_year", "i_brand", "i_brand_id"), Agg.sum("ext_price", col("ss_ext_sales_price")))
                .orderBy("d_year", "-ext_price", "i_brand_id")
                .limit(100)
                .select("d_year", "i_brand_id", "i_brand", "ext_price");
    }

    /** One manager's sales in November 1999, by brand. */
    public static PlanNode q55() {
        return PlanNode.scan("store_sales")
                .join(november(1999), "ss_sold_date_sk", "d_date_sk")
                .join(PlanNode.scan("item").filter(eq(col("i_manager_id"), lit(28))), "ss_item_sk", "i_item_sk")
                .aggregate(List.of("i_brand", "i_brand_id"), Agg.sum("ext_price", col("ss_ext_sales_price")))
                .orderBy("-ext_price", "i_brand_id")
                .limit(100)
                .select("i_brand_id", "i_brand", "ext_price");
    }

    /** Sales in one store, in a half hour of the evening, to households of one size. */
    public static PlanNode q96() {
        return PlanNode.scan("store_sales")
                .semiJoin(PlanNode.scan("time_dim").filter(and(eq(col("t_hour"), lit(20)), ge(col("t_minute"), lit(30)))), "ss_sold_time_sk", "t_time_sk")
                .semiJoin(PlanNode.scan("household_demographics").filter(eq(col("hd_dep_count"), lit(7))), "ss_hdemo_sk", "hd_demo_sk")
                .semiJoin(PlanNode.scan("store").filter(eq(col("s_store_name"), str("ese"))), "ss_store_sk", "s_store_sk")
                .aggregate(List.of(), Agg.count("count"));
    }

    /** Average quantities and prices of store sales, by item, for one demographic and promotions. */
    public static PlanNode q7() {
        return PlanNode.scan("store_sales")
                .semiJoin(demographics("M", "S", "College"), "ss_cdemo_sk", "cd_demo_sk")
                .semiJoin(year(2000), "ss_sold_date_sk", "d_date_sk")
                .semiJoin(promotions(), "ss_promo_sk", "p_promo_sk")
                .join(PlanNode.scan("item"), "ss_item_sk", "i_item_sk")
                .aggregate(List.of("i_item_id"), Agg.avg("agg1", col("ss_quantity")), Agg.avg("agg2", col("ss_list_price")),
                        Agg.avg("agg3", col("ss_coupon_amt")), Agg.avg("agg4", col("ss_sales_price")))
                .orderBy("i_item_id")
                .limit(100);
    }

    /** As {@link #q7}, for catalog sales. */
    public static PlanNode q26() {
        return PlanNode.scan("catalog_sales")
                .semiJoin(demographics("M", "S", "College"), "cs_bill_cdemo_sk", "cd_demo_sk")
                .semiJoin(year(2000), "cs_sold_date_sk", "d_date_sk")
                .semiJoin(promotions(), "cs_promo_sk", "p_promo_sk")
                .join(PlanNode.scan("item"), "cs_item_sk", "i_item_sk")
                .aggregate(List.of("i_item_id"), Agg.avg("agg1", col("cs_quantity")), Agg.avg("agg2", col("cs_list_price")),
                        Agg.avg("agg3", col("cs_coupon_amt")), Agg.avg("agg4", col("cs_sales_price")))
                .orderBy("i_item_id")
                .limit(100);
    }

    /** Store sales averages in 2001 for three household profiles and three groups of states. */
    public static PlanNode q13() {
        return PlanNode.scan("store_sales")
                .semiJoin(year(2001), "ss_sold_date_sk", "d_date_sk")
                .semiJoin(PlanNode.scan("store"), "ss_store_sk", "s_store_sk")
                .join(PlanNode.scan("customer_demographics"), "ss_cdemo_sk", "cd_demo_sk")
                .join(PlanNode.scan("household_demographics"), "ss_hdemo_sk", "hd_demo_sk")
                .join(PlanNode.scan("customer_address").filter(eq(col("ca_country"), str("United States"))), "ss_addr_sk", "ca_address_sk")
                .filter(and(
                        or(and(eq(col("cd_marital_status"), str("M")), eq(col("cd_education_status"), str("Advanced Degree")),
                                between(col("ss_sales_price"), dec("100.00"), dec("150.00")), eq(col("hd_dep_count"), lit(3))),
                                and(eq(col("cd_marital_status"), str("S")), eq(col("cd_education_status"), str("College")),
                                        between(col("ss_sales_price"), dec("50.00"), dec("100.00")), eq(col("hd_dep_count"), lit(1))),
                                and(eq(col("cd_marital_status"), str("W")), eq(col("cd_education_status"), str("2 yr Degree")),
                                        between(col("ss_sales_price"), dec("150.00"), dec("200.00")), eq(col("hd_dep_count"), lit(1)))),
                        or(and(in(col("ca_state"), str("TX"), str("OH"), str("TX")), between(col("ss_net_profit"), lit(100), lit(200))),
                                and(in(col("ca_state"), str("OR"), str("NM"), str("KY")), between(col("ss_net_profit"), lit(150), lit(300))),
                                and(in(col("ca_state"), str("VA"), str("TX"), str("MS")), between(col("ss_net_profit"), lit(50), lit(250))))))
                .aggregate(List.of(), Agg.avg("avg1", col("ss_quantity")), Agg.avg("avg2", col("ss_ext_sales_price")),
                        Agg.avg("avg3", col("ss_ext_wholesale_cost")), Agg.sum("sum", col("ss_ext_wholesale_cost")));
    }

    /** Store sales quantity in 2000 for three demographic profiles and three groups of states. */
    public static PlanNode q48() {
        return PlanNode.scan("store_sales")
                .semiJoin(year(2000), "ss_sold_date_sk", "d_date_sk")
                .semiJoin(PlanNode.scan("store"), "ss_store_sk", "s_store_sk")
                .join(PlanNode.scan("customer_demographics"), "ss_cdemo_sk", "cd_demo_sk")
                .join(PlanNode.scan("customer_address").filter(eq(col("ca_country"), str("United States"))), "ss_addr_sk", "ca_address_sk")
                .filter(and(
                        or(and(eq(col("cd_marital_status"), str("M")), eq(col("cd_education_status"), str("4 yr Degree")),
                                between(col("ss_sales_price"), dec("100.00"), dec("150.00"))),
                                and(eq(col("cd_marital_status"), str("D")), eq(col("cd_education_status"), str("2 yr Degree")),
                                        between(col("ss_sales_price"), dec("50.00"), dec("100.00"))),
                                and(eq(col("cd_marital_status"), str("S")), eq(col("cd_education_status"), str("College")),
                                        between(col("ss_sales_price"), dec("150.00"), dec("200.00")))),
                        or(and(in(col("ca_state"), str("CO"), str("OH"), str("TX")), between(col("ss_net_profit"), lit(0), lit(2000))),
                                and(in(col("ca_state"), str("OR"), str("MN"), str("KY")), between(col("ss_net_profit"), lit(150), lit(3000))),
                                and(in(col("ca_state"), str("VA"), str("CA"), str("MS")), between(col("ss_net_profit"), lit(50), lit(25000))))))
                .aggregate(List.of(), Agg.sum("sum", col("ss_quantity")));
    }

    /**
     * Five quantity buckets of store sales: the average discount where a bucket has more sales than a threshold,
     * else the average net paid. Every bucket's counts and sums are one aggregate's conditional sums.
     */
    public static PlanNode q9() {
        int[][] buckets = {{1, 20, 74129}, {21, 40, 122840}, {41, 60, 56580}, {61, 80, 10097}, {81, 100, 165306}};
        List<Agg> aggs = new java.util.ArrayList<>();
        List<PlanNode.Out> outs = new java.util.ArrayList<>();
        for (int b = 0; b < buckets.length; b++) {
            Expr in = between(col("ss_quantity"), lit(buckets[b][0]), lit(buckets[b][1]));
            aggs.add(Agg.sum("n" + b, when(in, lit(1), lit(0))));
            for (String v : List.of("ss_ext_discount_amt", "ss_net_paid")) {
                aggs.add(Agg.sum(v + b, when(in, coalesce(col(v), lit(0)), lit(0))));
                aggs.add(Agg.sum(v + "_n" + b, when(and(in, isNotNull(col(v))), lit(1), lit(0))));
            }
            outs.add(PlanNode.as("bucket" + (b + 1), when(gt(col("n" + b), lit(buckets[b][2])), div(col("ss_ext_discount_amt" + b), col("ss_ext_discount_amt_n" + b)),
                    div(col("ss_net_paid" + b), col("ss_net_paid_n" + b)))));
        }
        return PlanNode.scan("store_sales").aggregate(List.of(), aggs.toArray(Agg[]::new))
                .crossJoin(PlanNode.scan("reason").filter(eq(col("r_reason_sk"), lit(1))).aggregate(List.of(), Agg.count("reasons")))
                .filter(gt(col("reasons"), lit(0)))
                .project(outs.toArray(PlanNode.Out[]::new));
    }

    /** Jewelry sales in November 1998 in one time zone: those with a promotion, all of them, and the share. */
    public static PlanNode q61() {
        PlanNode promotional = jewelry().semiJoin(PlanNode.scan("promotion").filter(or(eq(col("p_channel_dmail"), str("Y")), eq(col("p_channel_email"), str("Y")),
                eq(col("p_channel_tv"), str("Y")))), "ss_promo_sk", "p_promo_sk").aggregate(List.of(), Agg.sum("promotions", col("ss_ext_sales_price")));
        PlanNode all = jewelry().aggregate(List.of(), Agg.sum("total", col("ss_ext_sales_price")));
        return promotional.crossJoin(all)
                .project(PlanNode.as("promotions", col("promotions")), PlanNode.as("total", col("total")),
                        PlanNode.as("ratio", mul(div(col("promotions"), col("total")), lit(100))));
    }

    private static PlanNode jewelry() {
        return PlanNode.scan("store_sales")
                .semiJoin(PlanNode.scan("date_dim").filter(and(eq(col("d_year"), lit(1998)), eq(col("d_moy"), lit(11)))), "ss_sold_date_sk", "d_date_sk")
                .semiJoin(PlanNode.scan("store").filter(eq(col("s_gmt_offset"), lit(-5))), "ss_store_sk", "s_store_sk")
                .semiJoin(PlanNode.scan("customer").semiJoin(PlanNode.scan("customer_address").filter(eq(col("ca_gmt_offset"), lit(-5))), "c_current_addr_sk",
                        "ca_address_sk"), "ss_customer_sk", "c_customer_sk")
                .semiJoin(PlanNode.scan("item").filter(eq(col("i_category"), str("Jewelry"))), "ss_item_sk", "i_item_sk");
    }

    /** Web sales in the morning hour over those in the evening, for one household size and page length. */
    public static PlanNode q90() {
        Expr am = between(col("t_hour"), lit(8), lit(9));
        Expr pm = between(col("t_hour"), lit(19), lit(20));
        return PlanNode.scan("web_sales")
                .semiJoin(PlanNode.scan("household_demographics").filter(eq(col("hd_dep_count"), lit(6))), "ws_ship_hdemo_sk", "hd_demo_sk")
                .semiJoin(PlanNode.scan("web_page").filter(between(col("wp_char_count"), lit(5000), lit(5200))), "ws_web_page_sk", "wp_web_page_sk")
                .join(PlanNode.scan("time_dim").filter(or(am, pm)), "ws_sold_time_sk", "t_time_sk")
                .aggregate(List.of(), Agg.sum("amc", when(am, lit(1), lit(0))), Agg.sum("pmc", when(pm, lit(1), lit(0))))
                .project(PlanNode.as("am_pm_ratio", div(col("amc"), col("pmc"))));
    }

    /** Store sales of one manager's brands in November 1998 to customers living outside the store's zip code. */
    public static PlanNode q19() {
        return PlanNode.scan("store_sales")
                .semiJoin(PlanNode.scan("date_dim").filter(and(eq(col("d_moy"), lit(11)), eq(col("d_year"), lit(1998)))), "ss_sold_date_sk", "d_date_sk")
                .join(PlanNode.scan("item").filter(eq(col("i_manager_id"), lit(8))), "ss_item_sk", "i_item_sk")
                .join(PlanNode.scan("customer").join(PlanNode.scan("customer_address").derive("ca_zip5", digits(col("ca_zip"), 1, 5)), "c_current_addr_sk",
                        "ca_address_sk"), "ss_customer_sk", "c_customer_sk")
                .join(PlanNode.scan("store").derive("s_zip5", digits(col("s_zip"), 1, 5)), "ss_store_sk", "s_store_sk")
                .filter(ne(col("ca_zip5"), col("s_zip5")))
                .aggregate(List.of("i_brand", "i_brand_id", "i_manufact_id", "i_manufact"), Agg.sum("ext_price", col("ss_ext_sales_price")))
                .orderBy("-ext_price", "i_brand", "i_brand_id", "i_manufact_id", "i_manufact")
                .limit(100)
                .select("i_brand_id", "i_brand", "i_manufact_id", "i_manufact", "ext_price");
    }

    /** Catalog sales in the second quarter of 2001 by zip code, for some zips, three states, or large sales. */
    public static PlanNode q15() {
        Expr[] zips = {lit(85669), lit(86197), lit(88274), lit(83405), lit(86475), lit(85392), lit(85460), lit(80348), lit(81792)};
        return PlanNode.scan("catalog_sales")
                .semiJoin(PlanNode.scan("date_dim").filter(and(eq(col("d_qoy"), lit(2)), eq(col("d_year"), lit(2001)))), "cs_sold_date_sk", "d_date_sk")
                .join(PlanNode.scan("customer").join(PlanNode.scan("customer_address").derive("ca_zip5", digits(col("ca_zip"), 1, 5)), "c_current_addr_sk",
                        "ca_address_sk"), "cs_bill_customer_sk", "c_customer_sk")
                .filter(or(in(col("ca_zip5"), zips), in(col("ca_state"), str("CA"), str("WA"), str("GA")), gt(col("cs_sales_price"), lit(500))))
                .aggregate(List.of("ca_zip"), Agg.sum("sum", col("cs_sales_price")))
                .orderBy("ca_zip nulls first")
                .limit(100);
    }

    /** Items of four manufacturers, in a price range, with stock in a period and catalog sales. */
    public static PlanNode q37() {
        return stocked(68, "2000-02-01", "2000-04-01", 677, 940, 694, 808, "catalog_sales", "cs_item_sk");
    }

    /** As {@link #q37}, with store sales. */
    public static PlanNode q82() {
        return stocked(62, "2000-05-25", "2000-07-24", 129, 270, 821, 423, "store_sales", "ss_item_sk");
    }

    private static PlanNode stocked(int price, String from, String to, int m1, int m2, int m3, int m4, String sales, String itemKey) {
        PlanNode stock = PlanNode.scan("inventory").filter(between(col("inv_quantity_on_hand"), lit(100), lit(500)))
                .semiJoin(PlanNode.scan("date_dim").filter(between(col("d_date"), date(from), date(to))), "inv_date_sk", "d_date_sk");
        return PlanNode.scan("item")
                .filter(and(between(col("i_current_price"), lit(price), lit(price + 30)), in(col("i_manufact_id"), lit(m1), lit(m2), lit(m3), lit(m4))))
                .semiJoin(stock, "i_item_sk", "inv_item_sk")
                .semiJoin(PlanNode.scan(sales), "i_item_sk", itemKey)
                .aggregate(List.of("i_item_sk"), Agg.count("n"))
                .join(PlanNode.scan("item"), "i_item_sk", "i_item_sk")
                .aggregate(List.of("i_item_id", "i_item_desc", "i_current_price"), Agg.count("n"))
                .orderBy("i_item_id")
                .limit(100)
                .select("i_item_id", "i_item_desc", "i_current_price");
    }

    /** Store sales in 2000 in one time zone, by store and day of the week. */
    public static PlanNode q43() {
        String[] days = {"Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"};
        Agg[] aggs = new Agg[days.length];
        String[] order = new String[days.length + 2];
        order[0] = "s_store_name";
        order[1] = "s_store_id";
        for (int d = 0; d < days.length; d++) {
            aggs[d] = Agg.sum(days[d].substring(0, 3).toLowerCase() + "_sales", when(eq(col("d_day_name"), str(days[d])), col("ss_sales_price"), nullValue()));
            order[d + 2] = aggs[d].name();
        }
        return PlanNode.scan("store_sales")
                .join(PlanNode.scan("date_dim").filter(eq(col("d_year"), lit(2000))), "ss_sold_date_sk", "d_date_sk")
                .join(PlanNode.scan("store").filter(eq(col("s_gmt_offset"), lit(-5))), "ss_store_sk", "s_store_sk")
                .aggregate(List.of("s_store_name", "s_store_id"), aggs)
                .orderBy(order)
                .limit(100);
    }

    /**
     * Web sales shipped in a year, counted by shipping delay, by warehouse name prefix, ship mode type and site.
     * The delay counts sum per warehouse on the device; the name prefix groups them again on the host.
     */
    public static PlanNode q62() {
        Expr days = sub(col("ws_ship_date_sk"), col("ws_sold_date_sk"));
        Agg[] aggs = {
                Agg.sum("30 days", when(le(days, lit(30)), lit(1), lit(0))),
                Agg.sum("31-60 days", when(and(gt(days, lit(30)), le(days, lit(60))), lit(1), lit(0))),
                Agg.sum("61-90 days", when(and(gt(days, lit(60)), le(days, lit(90))), lit(1), lit(0))),
                Agg.sum("91-120 days", when(and(gt(days, lit(90)), le(days, lit(120))), lit(1), lit(0))),
                Agg.sum(">120 days", when(gt(days, lit(120)), lit(1), lit(0)))};
        Agg[] again = new Agg[aggs.length];
        for (int i = 0; i < aggs.length; i++) {
            again[i] = Agg.sum(aggs[i].name(), col(aggs[i].name()));
        }
        return PlanNode.scan("web_sales")
                .semiJoin(PlanNode.scan("date_dim").filter(between(col("d_month_seq"), lit(1200), lit(1211))), "ws_ship_date_sk", "d_date_sk")
                .join(PlanNode.scan("ship_mode"), "ws_ship_mode_sk", "sm_ship_mode_sk")
                .join(PlanNode.scan("web_site"), "ws_web_site_sk", "web_site_sk")
                .aggregate(List.of("ws_warehouse_sk", "sm_type", "web_name"), aggs)
                .join(PlanNode.scan("warehouse"), "ws_warehouse_sk", "w_warehouse_sk")
                .project(PlanNode.as("w_substr", substr(col("w_warehouse_name"), 1, 20)), PlanNode.as("sm_type", col("sm_type")), PlanNode.as("web_name", col("web_name")),
                        PlanNode.as("30 days", col("30 days")), PlanNode.as("31-60 days", col("31-60 days")), PlanNode.as("61-90 days", col("61-90 days")),
                        PlanNode.as("91-120 days", col("91-120 days")), PlanNode.as(">120 days", col(">120 days")))
                .aggregate(List.of("w_substr", "sm_type", "web_name"), again)
                .orderBy("w_substr nulls first", "sm_type nulls first", "web_name nulls first")
                .limit(100);
    }

    /** Inventory before and after a date, by warehouse and item, where it changed by at most half. */
    public static PlanNode q21() {
        Expr before = lt(col("d_date"), date("2000-03-11"));
        return PlanNode.scan("inventory")
                .join(PlanNode.scan("date_dim").filter(between(col("d_date"), date("2000-02-10"), date("2000-04-10"))), "inv_date_sk", "d_date_sk")
                .join(PlanNode.scan("warehouse"), "inv_warehouse_sk", "w_warehouse_sk")
                .join(PlanNode.scan("item").filter(between(col("i_current_price"), dec("0.99"), dec("1.49"))), "inv_item_sk", "i_item_sk")
                .aggregate(List.of("w_warehouse_name", "i_item_id"), Agg.sum("inv_before", when(before, col("inv_quantity_on_hand"), lit(0))),
                        Agg.sum("inv_after", when(before, lit(0), col("inv_quantity_on_hand"))))
                .filter(and(gt(col("inv_before"), lit(0)),
                        between(div(col("inv_after"), col("inv_before")), div(dec("2.000"), dec("3.000")), div(dec("3.000"), dec("2.000")))))
                .orderBy("w_warehouse_name nulls first", "i_item_id nulls first")
                .limit(100);
    }

    /** Customers with 15 to 20 store purchases on one ticket in early or late days of the month. */
    public static PlanNode q34() {
        return tickets(or(between(col("d_dom"), lit(1), lit(3)), between(col("d_dom"), lit(25), lit(28))),
                PlanNode.scan("store").filter(eq(col("s_county"), str("Williamson County"))), 12, 10, 15, 20)
                .orderBy("c_last_name nulls first", "c_first_name nulls first", "c_salutation nulls first", "-c_preferred_cust_flag nulls first",
                        "ss_ticket_number nulls first");
    }

    /**
     * Store purchases per ticket and customer, with the customer's names (as {@link #q34} and {@link #q73}):
     * households with more dependents per vehicle than {@code num / den}, and {@code lo} to {@code hi} lines.
     */
    static PlanNode tickets(Expr days, PlanNode stores, int num, int den, int lo, int hi) {
        PlanNode households = PlanNode.scan("household_demographics")
                .filter(and(or(eq(col("hd_buy_potential"), str(">10000")), eq(col("hd_buy_potential"), str("Unknown"))), gt(col("hd_vehicle_count"), lit(0)),
                        gt(mul(col("hd_dep_count"), lit(den)), mul(col("hd_vehicle_count"), lit(num)))));
        return PlanNode.scan("store_sales")
                .semiJoin(PlanNode.scan("date_dim").filter(and(days, in(col("d_year"), lit(1999), lit(2000), lit(2001)))), "ss_sold_date_sk", "d_date_sk")
                .semiJoin(stores, "ss_store_sk", "s_store_sk")
                .semiJoin(households, "ss_hdemo_sk", "hd_demo_sk")
                .aggregate(List.of("ss_ticket_number", "ss_customer_sk"), Agg.count("cnt"))
                .filter(between(col("cnt"), lit(lo), lit(hi)))
                .join(PlanNode.scan("customer"), "ss_customer_sk", "c_customer_sk")
                .select("c_last_name", "c_first_name", "c_salutation", "c_preferred_cust_flag", "ss_ticket_number", "cnt");
    }

    /** As {@link #q34}: tickets of one to five lines on the first two days of the month, in four counties. */
    public static PlanNode q73() {
        return tickets(between(col("d_dom"), lit(1), lit(2)), PlanNode.scan("store").filter(in(col("s_county"), str("Orange County"), str("Bronx County"),
                str("Franklin Parish"), str("Williamson County"))), 1, 1, 1, 5)
                .orderBy("-cnt", "c_last_name");
    }

    /** Monday purchases per ticket in stores of a size, with the customer's names and the store's city. */
    public static PlanNode q79() {
        return PlanNode.scan("store_sales")
                .semiJoin(PlanNode.scan("date_dim").filter(and(eq(col("d_dow"), lit(1)), in(col("d_year"), lit(1999), lit(2000), lit(2001)))), "ss_sold_date_sk",
                        "d_date_sk")
                .join(PlanNode.scan("store").filter(between(col("s_number_employees"), lit(200), lit(295))), "ss_store_sk", "s_store_sk")
                .semiJoin(PlanNode.scan("household_demographics").filter(or(eq(col("hd_dep_count"), lit(6)), gt(col("hd_vehicle_count"), lit(2)))), "ss_hdemo_sk",
                        "hd_demo_sk")
                .aggregate(List.of("ss_ticket_number", "ss_customer_sk", "ss_addr_sk", "s_city"), Agg.sum("amt", col("ss_coupon_amt")),
                        Agg.sum("profit", col("ss_net_profit")))
                .join(PlanNode.scan("customer"), "ss_customer_sk", "c_customer_sk")
                .project(PlanNode.as("c_last_name", col("c_last_name")), PlanNode.as("c_first_name", col("c_first_name")),
                        PlanNode.as("city", substr(col("s_city"), 1, 30)), PlanNode.as("ss_ticket_number", col("ss_ticket_number")), PlanNode.as("amt", col("amt")),
                        PlanNode.as("profit", col("profit")))
                .orderBy("c_last_name nulls first", "c_first_name nulls first", "city nulls first", "profit nulls first", "ss_ticket_number")
                .limit(100);
    }

    /** As {@link #q46}, with three sums, on the first two days of the month. */
    public static PlanNode q68() {
        return PlanNode.scan("store_sales")
                .semiJoin(PlanNode.scan("date_dim").filter(and(between(col("d_dom"), lit(1), lit(2)), in(col("d_year"), lit(1999), lit(2000), lit(2001)))),
                        "ss_sold_date_sk", "d_date_sk")
                .semiJoin(PlanNode.scan("store").filter(in(col("s_city"), str("Fairview"), str("Midway"))), "ss_store_sk", "s_store_sk")
                .semiJoin(PlanNode.scan("household_demographics").filter(or(eq(col("hd_dep_count"), lit(4)), eq(col("hd_vehicle_count"), lit(3)))), "ss_hdemo_sk",
                        "hd_demo_sk")
                .semiJoin(PlanNode.scan("customer_address"), "ss_addr_sk", "ca_address_sk")
                .aggregate(List.of("ss_ticket_number", "ss_customer_sk", "ss_addr_sk"), Agg.sum("extended_price", col("ss_ext_sales_price")),
                        Agg.sum("list_price", col("ss_ext_list_price")), Agg.sum("extended_tax", col("ss_ext_tax")))
                .join(PlanNode.scan("customer_address"), "ss_addr_sk", "ca_address_sk")
                .project(PlanNode.as("ss_ticket_number", col("ss_ticket_number")), PlanNode.as("ss_customer_sk", col("ss_customer_sk")),
                        PlanNode.as("bought_city", col("ca_city")), PlanNode.as("extended_price", col("extended_price")),
                        PlanNode.as("list_price", col("list_price")), PlanNode.as("extended_tax", col("extended_tax")))
                .join(PlanNode.scan("customer"), "ss_customer_sk", "c_customer_sk")
                .join(PlanNode.scan("customer_address"), "c_current_addr_sk", "ca_address_sk")
                .filter(ne(col("ca_city"), col("bought_city")))
                .orderBy("c_last_name nulls first", "ss_ticket_number nulls first")
                .limit(100)
                .select("c_last_name", "c_first_name", "ca_city", "bought_city", "ss_ticket_number", "extended_price", "extended_tax", "list_price");
    }

    /**
     * Items whose store revenue in a year is at most a tenth of their store's average item revenue. The revenue
     * per store and item is a device aggregate; its average per store and the comparison run on the host.
     */
    public static PlanNode q65() {
        PlanNode revenue = PlanNode.scan("store_sales")
                .semiJoin(PlanNode.scan("date_dim").filter(between(col("d_month_seq"), lit(1176), lit(1187))), "ss_sold_date_sk", "d_date_sk")
                .aggregate(List.of("ss_store_sk", "ss_item_sk"), Agg.sum("revenue", col("ss_sales_price")));
        PlanNode average = revenue.aggregate(List.of("ss_store_sk"), Agg.avg("ave", col("revenue")));
        return revenue.join(average, "ss_store_sk", "ss_store_sk")
                .filter(le(col("revenue"), mul(dec("0.1"), col("ave"))))
                .join(PlanNode.scan("store"), "ss_store_sk", "s_store_sk")
                .join(PlanNode.scan("item"), "ss_item_sk", "i_item_sk")
                .orderBy("s_store_name nulls first", "i_item_desc nulls first")
                .limit(100)
                .select("s_store_name", "i_item_desc", "revenue", "i_current_price", "i_wholesale_cost", "i_brand");
    }

    /** Store sales in one store in eight half hours of the morning, for three household profiles. */
    public static PlanNode q88() {
        Expr households = or(and(eq(col("hd_dep_count"), lit(4)), le(col("hd_vehicle_count"), lit(6))),
                and(eq(col("hd_dep_count"), lit(2)), le(col("hd_vehicle_count"), lit(4))), and(eq(col("hd_dep_count"), lit(0)), le(col("hd_vehicle_count"), lit(2))));
        String[] names = {"h8_30_to_9", "h9_to_9_30", "h9_30_to_10", "h10_to_10_30", "h10_30_to_11", "h11_to_11_30", "h11_30_to_12", "h12_to_12_30"};
        Agg[] aggs = new Agg[names.length];
        for (int i = 0; i < names.length; i++) {
            int hour = 8 + (i + 1) / 2;
            Expr half = i % 2 == 0 ? ge(col("t_minute"), lit(30)) : lt(col("t_minute"), lit(30));
            aggs[i] = Agg.sum(names[i], when(and(eq(col("t_hour"), lit(hour)), half), lit(1), lit(0)));
        }
        return PlanNode.scan("store_sales")
                .semiJoin(PlanNode.scan("household_demographics").filter(households), "ss_hdemo_sk", "hd_demo_sk")
                .semiJoin(PlanNode.scan("store").filter(eq(col("s_store_name"), str("ese"))), "ss_store_sk", "s_store_sk")
                .join(PlanNode.scan("time_dim").filter(between(col("t_hour"), lit(8), lit(12))), "ss_sold_time_sk", "t_time_sk")
                .aggregate(List.of(), aggs);
    }

    /**
     * Weekend store purchases per ticket in two cities by customers living in another city. The tickets sum by
     * address on the device; the cities of purchase and of residence join on the host.
     */
    public static PlanNode q46() {
        return PlanNode.scan("store_sales")
                .semiJoin(PlanNode.scan("date_dim").filter(and(in(col("d_dow"), lit(6), lit(0)), in(col("d_year"), lit(1999), lit(2000), lit(2001)))),
                        "ss_sold_date_sk", "d_date_sk")
                .semiJoin(PlanNode.scan("store").filter(in(col("s_city"), str("Fairview"), str("Midway"))), "ss_store_sk", "s_store_sk")
                .semiJoin(PlanNode.scan("household_demographics").filter(or(eq(col("hd_dep_count"), lit(4)), eq(col("hd_vehicle_count"), lit(3)))), "ss_hdemo_sk",
                        "hd_demo_sk")
                .semiJoin(PlanNode.scan("customer_address"), "ss_addr_sk", "ca_address_sk")
                .aggregate(List.of("ss_ticket_number", "ss_customer_sk", "ss_addr_sk"), Agg.sum("amt", col("ss_coupon_amt")), Agg.sum("profit", col("ss_net_profit")))
                .join(PlanNode.scan("customer_address"), "ss_addr_sk", "ca_address_sk")
                .project(PlanNode.as("ss_ticket_number", col("ss_ticket_number")), PlanNode.as("ss_customer_sk", col("ss_customer_sk")),
                        PlanNode.as("bought_city", col("ca_city")), PlanNode.as("amt", col("amt")), PlanNode.as("profit", col("profit")))
                .join(PlanNode.scan("customer"), "ss_customer_sk", "c_customer_sk")
                .join(PlanNode.scan("customer_address"), "c_current_addr_sk", "ca_address_sk")
                .filter(ne(col("ca_city"), col("bought_city")))
                .orderBy("c_last_name nulls first", "c_first_name nulls first", "ca_city nulls first", "bought_city nulls first", "ss_ticket_number nulls first")
                .limit(100)
                .select("c_last_name", "c_first_name", "ca_city", "bought_city", "ss_ticket_number", "amt", "profit");
    }

    /**
     * Store returns in August 2001 by store, counted by days since the sale. Returns probe the sales on their
     * key (ticket and item); the store's address joins on the host and groups again, as stores may share it.
     */
    public static PlanNode q50() {
        Expr days = sub(col("sr_returned_date_sk"), col("ss_sold_date_sk"));
        String[] names = {"30 days", "31-60 days", "61-90 days", "91-120 days", ">120 days"};
        Agg[] aggs = delays(days, names);
        Agg[] again = new Agg[names.length];
        for (int i = 0; i < names.length; i++) {
            again[i] = Agg.sum(names[i], col(names[i]));
        }
        List<String> address = List.of("s_store_name", "s_company_id", "s_street_number", "s_street_name", "s_street_type", "s_suite_number", "s_city", "s_county",
                "s_state", "s_zip");
        return PlanNode.scan("store_returns")
                .semiJoin(PlanNode.scan("date_dim").filter(and(eq(col("d_year"), lit(2001)), eq(col("d_moy"), lit(8)))), "sr_returned_date_sk", "d_date_sk")
                .join(PlanNode.scan("store_sales").filter(Expr.isNotNull(col("ss_sold_date_sk"))), List.of("sr_ticket_number", "sr_item_sk"),
                        List.of("ss_ticket_number", "ss_item_sk"))
                .filter(eq(col("ss_customer_sk"), col("sr_customer_sk")))
                .aggregate(List.of("ss_store_sk"), aggs)
                .join(PlanNode.scan("store"), "ss_store_sk", "s_store_sk")
                .aggregate(address, again)
                .orderBy(address.toArray(String[]::new))
                .limit(100);
    }

    /** As {@link #q62}, for catalog sales by call center. */
    public static PlanNode q99() {
        Expr days = sub(col("cs_ship_date_sk"), col("cs_sold_date_sk"));
        String[] names = {"30 days", "31-60 days", "61-90 days", "91-120 days", ">120 days"};
        Agg[] again = new Agg[names.length];
        PlanNode.Out[] outs = new PlanNode.Out[names.length + 3];
        outs[0] = PlanNode.as("w_substr", substr(col("w_warehouse_name"), 1, 20));
        outs[1] = PlanNode.as("sm_type", col("sm_type"));
        outs[2] = PlanNode.as("cc_name", col("cc_name"));
        for (int i = 0; i < names.length; i++) {
            again[i] = Agg.sum(names[i], col(names[i]));
            outs[i + 3] = PlanNode.as(names[i], col(names[i]));
        }
        PlanNode.Out[] last = new PlanNode.Out[names.length + 3];
        last[0] = PlanNode.as("w_substr", col("w_substr"));
        last[1] = PlanNode.as("sm_type", col("sm_type"));
        last[2] = PlanNode.as("cc_name_lower", lower(col("cc_name")));
        for (int i = 0; i < names.length; i++) {
            last[i + 3] = PlanNode.as(names[i], col(names[i]));
        }
        return PlanNode.scan("catalog_sales")
                .semiJoin(PlanNode.scan("date_dim").filter(between(col("d_month_seq"), lit(1200), lit(1211))), "cs_ship_date_sk", "d_date_sk")
                .join(PlanNode.scan("ship_mode"), "cs_ship_mode_sk", "sm_ship_mode_sk")
                .join(PlanNode.scan("call_center"), "cs_call_center_sk", "cc_call_center_sk")
                .aggregate(List.of("cs_warehouse_sk", "sm_type", "cc_name"), delays(days, names))
                .join(PlanNode.scan("warehouse"), "cs_warehouse_sk", "w_warehouse_sk")
                .project(outs)
                .aggregate(List.of("w_substr", "sm_type", "cc_name"), again)
                .project(last)
                .orderBy("w_substr nulls first", "sm_type nulls first", "cc_name_lower nulls first")
                .limit(100);
    }

    /** Store, return and catalog quantities of items sold, returned and bought again in 2001 by state. */
    public static PlanNode q17() {
        Expr q1 = eq(col("d_quarter_name"), str("2001Q1"));
        Expr q123 = in(col("d_quarter_name"), str("2001Q1"), str("2001Q2"), str("2001Q3"));
        List<Agg> aggs = new java.util.ArrayList<>();
        List<PlanNode.Out> outs = new java.util.ArrayList<>(List.of(PlanNode.as("i_item_id", col("i_item_id")), PlanNode.as("i_item_desc", col("i_item_desc")),
                PlanNode.as("s_state", col("s_state"))));
        for (String[] v : new String[][] {{"ss_quantity", "store_sales_quantity"}, {"sr_return_quantity", "store_returns_quantity"},
                {"cs_quantity", "catalog_sales_quantity"}}) {
            aggs.add(Agg.count(v[1] + "count", col(v[0])));
            aggs.add(Agg.avg(v[1] + "ave", col(v[0])));
            aggs.add(Agg.stddev(v[1] + "stdev", col(v[0])));
            outs.add(PlanNode.as(v[1] + "count", col(v[1] + "count")));
            outs.add(PlanNode.as(v[1] + "ave", col(v[1] + "ave")));
            outs.add(PlanNode.as(v[1] + "stdev", col(v[1] + "stdev")));
            outs.add(PlanNode.as(v[1] + "cov", div(col(v[1] + "stdev"), col(v[1] + "ave"))));
        }
        return resold(q1, q123, q123, "ss_quantity", "sr_return_quantity", "cs_quantity")
                .join(PlanNode.scan("store"), "ss_store_sk", "s_store_sk")
                .aggregate(List.of("i_item_id", "i_item_desc", "s_state"), aggs.toArray(Agg[]::new))
                .orderBy("i_item_id nulls first", "i_item_desc nulls first", "s_state nulls first")
                .limit(100)
                .project(outs.toArray(PlanNode.Out[]::new));
    }

    /** Profit and loss of items sold in April 2001, returned and bought again from the catalog that year. */
    public static PlanNode q25() {
        Expr months = and(between(col("d_moy"), lit(4), lit(10)), eq(col("d_year"), lit(2001)));
        return resold(and(eq(col("d_moy"), lit(4)), eq(col("d_year"), lit(2001))), months, months, "ss_net_profit", "sr_net_loss", "cs_net_profit")
                .join(PlanNode.scan("store"), "ss_store_sk", "s_store_sk")
                .aggregate(List.of("i_item_id", "i_item_desc", "s_store_id", "s_store_name"), Agg.sum("store_sales_profit", col("ss_net_profit")),
                        Agg.sum("store_returns_loss", col("sr_net_loss")), Agg.sum("catalog_sales_profit", col("cs_net_profit")))
                .orderBy("i_item_id", "i_item_desc", "s_store_id", "s_store_name")
                .limit(100);
    }

    /** As {@link #q25}, with quantities, for items sold in September 1999. */
    public static PlanNode q29() {
        return resold(and(eq(col("d_moy"), lit(9)), eq(col("d_year"), lit(1999))), and(between(col("d_moy"), lit(9), lit(12)), eq(col("d_year"), lit(1999))),
                in(col("d_year"), lit(1999), lit(2000), lit(2001)), "ss_quantity", "sr_return_quantity", "cs_quantity")
                .join(PlanNode.scan("store"), "ss_store_sk", "s_store_sk")
                .aggregate(List.of("i_item_id", "i_item_desc", "s_store_id", "s_store_name"), Agg.sum("store_sales_quantity", col("ss_quantity")),
                        Agg.sum("store_returns_quantity", col("sr_return_quantity")), Agg.sum("catalog_sales_quantity", col("cs_quantity")))
                .orderBy("i_item_id", "i_item_desc", "s_store_id", "s_store_name")
                .limit(100);
    }

    /**
     * Store sales (dates {@code sold}) returned (dates {@code returned}) by customers who bought the item again
     * from the catalog (dates {@code again}), one row per pair of a return and a catalog sale, with the item's
     * columns and {@code ss}, {@code sr} and {@code cs} of each. A return's sale and each catalog sale are one
     * row of a device aggregate (their keys are unique); the pairs join on the host.
     */
    private static PlanNode resold(Expr sold, Expr returned, Expr again, String ss, String sr, String cs) {
        PlanNode returns = PlanNode.scan("store_returns")
                .semiJoin(PlanNode.scan("date_dim").filter(returned), "sr_returned_date_sk", "d_date_sk")
                .join(PlanNode.scan("store_sales"), List.of("sr_ticket_number", "sr_item_sk"), List.of("ss_ticket_number", "ss_item_sk"))
                .filter(eq(col("ss_customer_sk"), col("sr_customer_sk")))
                .semiJoin(PlanNode.scan("date_dim").filter(sold), "ss_sold_date_sk", "d_date_sk")
                // Grouped by store_returns' primary key (ticket, item), which a packed key holds at any scale; each
                // group is one row, so the customer and store come through as one-row sums.
                .aggregate(List.of("sr_item_sk", "sr_ticket_number"), Agg.sum(ss, col(ss)), Agg.sum(sr, col(sr)),
                        Agg.sum("sr_customer_sk", col("sr_customer_sk")), Agg.sum("ss_store_sk", col("ss_store_sk")));
        PlanNode catalog = PlanNode.scan("catalog_sales")
                .semiJoin(PlanNode.scan("date_dim").filter(again), "cs_sold_date_sk", "d_date_sk")
                .aggregate(List.of("cs_bill_customer_sk", "cs_item_sk", "cs_order_number"), Agg.sum(cs, col(cs)));
        return returns.join(catalog, List.of("sr_customer_sk", "sr_item_sk"), List.of("cs_bill_customer_sk", "cs_item_sk"))
                .join(PlanNode.scan("item"), "sr_item_sk", "i_item_sk");
    }

    /**
     * Customers whose store returns in 2000 at a Tennessee store exceed the store's average by a fifth. The
     * returns per customer and store are a device aggregate; the store average and comparison run on the host.
     */
    public static PlanNode q1() {
        PlanNode returns = PlanNode.scan("store_returns")
                .semiJoin(year(2000), "sr_returned_date_sk", "d_date_sk")
                .aggregate(List.of("sr_customer_sk", "sr_store_sk"), Agg.sum("ctr_total_return", col("sr_return_amt")));
        return returns.join(returns.aggregate(List.of("sr_store_sk"), Agg.avg("store_avg", col("ctr_total_return"))), "sr_store_sk", "sr_store_sk")
                .filter(gt(col("ctr_total_return"), mul(col("store_avg"), dec("1.2"))))
                .join(PlanNode.scan("store"), "sr_store_sk", "s_store_sk")
                .filter(eq(col("s_state"), str("TN")))
                .join(PlanNode.scan("customer"), "sr_customer_sk", "c_customer_sk")
                .orderBy("c_customer_id")
                .limit(100)
                .select("c_customer_id");
    }

    /**
     * States with ten or more store purchases in January 2001 of items priced a fifth above their category's
     * average. The averages are an aggregate of items joined, by category, as a build of the items.
     */
    public static PlanNode q6() {
        PlanNode categories = PlanNode.scan("item").aggregate(List.of("i_category"), Agg.sum("cat_sum", coalesce(col("i_current_price"), lit(0))),
                Agg.sum("cat_n", when(isNotNull(col("i_current_price")), lit(1), lit(0))));
        PlanNode items = PlanNode.scan("item").join(categories, "i_category", "i_category")
                .filter(gt(mul(col("i_current_price"), col("cat_n")), mul(dec("1.2"), col("cat_sum"))));
        return PlanNode.scan("store_sales")
                .semiJoin(PlanNode.scan("date_dim").filter(and(eq(col("d_year"), lit(2001)), eq(col("d_moy"), lit(1)))), "ss_sold_date_sk", "d_date_sk")
                .semiJoin(items, "ss_item_sk", "i_item_sk")
                .join(PlanNode.scan("customer").join(PlanNode.scan("customer_address"), "c_current_addr_sk", "ca_address_sk"), "ss_customer_sk", "c_customer_sk")
                .aggregate(List.of("ca_state"), Agg.count("cnt"))
                .filter(ge(col("cnt"), lit(10)))
                .orderBy("cnt nulls first", "ca_state nulls first")
                .limit(100);
    }

    /** Catalog discounts of one manufacturer's items over 1.3 times the item's average discount in a quarter. */
    public static PlanNode q32() {
        return excessDiscount("catalog_sales", "cs_", 977);
    }

    /** As {@link #q32}, for web sales. */
    public static PlanNode q92() {
        return excessDiscount("web_sales", "ws_", 350);
    }

    private static PlanNode excessDiscount(String sales, String p, int manufacturer) {
        PlanNode quarter = PlanNode.scan("date_dim").filter(between(col("d_date"), date("2000-01-27"), date("2000-04-26")));
        Expr discount = col(p + "ext_discount_amt");
        PlanNode perItem = PlanNode.scan(sales)
                .semiJoin(quarter, p + "sold_date_sk", "d_date_sk")
                .aggregate(List.of(p + "item_sk"), Agg.sum("item_sum", coalesce(discount, lit(0))), Agg.sum("item_n", when(isNotNull(discount), lit(1), lit(0))));
        return PlanNode.scan(sales)
                .semiJoin(quarter, p + "sold_date_sk", "d_date_sk")
                .semiJoin(PlanNode.scan("item").filter(eq(col("i_manufact_id"), lit(manufacturer))), p + "item_sk", "i_item_sk")
                .join(perItem, p + "item_sk", p + "item_sk")
                .filter(gt(mul(discount, col("item_n")), mul(dec("1.3"), col("item_sum"))))
                .aggregate(List.of(), Agg.sum("excess discount amount", discount));
    }

    /** Web revenue per item in a month of 1999, and its share of its class's revenue. */
    public static PlanNode q12() {
        return revenueShare("web_sales", "ws_", false, 100);
    }

    /** As {@link #q12}, for catalog sales. */
    public static PlanNode q20() {
        return revenueShare("catalog_sales", "cs_", true, 100);
    }

    /** As {@link #q12}, for store sales, every item. */
    public static PlanNode q98() {
        return revenueShare("store_sales", "ss_", true, -1);
    }

    /**
     * Revenue per item (summed per item on the device, then by its columns on the host) and its share of its
     * class's revenue (a window sum over the class).
     */
    private static PlanNode revenueShare(String sales, String p, boolean nullsFirst, int limit) {
        String nf = nullsFirst ? " nulls first" : "";
        PlanNode plan = PlanNode.scan(sales)
                .semiJoin(PlanNode.scan("date_dim").filter(between(col("d_date"), date("1999-02-22"), date("1999-03-24"))), p + "sold_date_sk", "d_date_sk")
                .semiJoin(PlanNode.scan("item").filter(in(col("i_category"), str("Sports"), str("Books"), str("Home"))), p + "item_sk", "i_item_sk")
                .aggregate(List.of(p + "item_sk"), Agg.sum("itemrevenue", col(p + "ext_sales_price")))
                .join(PlanNode.scan("item"), p + "item_sk", "i_item_sk")
                .aggregate(List.of("i_item_id", "i_item_desc", "i_category", "i_class", "i_current_price"), Agg.sum("itemrevenue", col("itemrevenue")))
                .window("class_revenue", "sum", col("itemrevenue"), List.of("i_class"), List.of())
                .project(PlanNode.as("i_item_id", col("i_item_id")), PlanNode.as("i_item_desc", col("i_item_desc")), PlanNode.as("i_category", col("i_category")),
                        PlanNode.as("i_class", col("i_class")), PlanNode.as("i_current_price", col("i_current_price")), PlanNode.as("itemrevenue", col("itemrevenue")),
                        PlanNode.as("revenueratio", div(mul(col("itemrevenue"), dec("100.0000")), col("class_revenue"))))
                .orderBy("i_category" + nf, "i_class" + nf, "i_item_id" + nf, "i_item_desc" + nf, "revenueratio" + nf);
        return limit < 0 ? plan : plan.limit(limit);
    }

    /** Quarterly store sales per manufacturer, for some brands, deviating by more than a tenth from their average. */
    public static PlanNode q53() {
        return deviating("i_manufact_id", "d_qoy", "avg_quarterly_sales")
                .orderBy("avg_quarterly_sales", "sum_sales", "i_manufact_id")
                .limit(100)
                .select("i_manufact_id", "sum_sales", "avg_quarterly_sales");
    }

    /** As {@link #q53}, monthly per manager. */
    public static PlanNode q63() {
        return deviating("i_manager_id", "d_moy", "avg_monthly_sales")
                .orderBy("i_manager_id", "avg_monthly_sales", "sum_sales")
                .limit(100)
                .select("i_manager_id", "sum_sales", "avg_monthly_sales");
    }

    private static PlanNode deviating(String key, String period, String avg) {
        Expr items = or(and(in(col("i_category"), str("Books"), str("Children"), str("Electronics")),
                in(col("i_class"), str("personal"), str("portable"), str("reference"), str("self-help")),
                in(col("i_brand"), str("scholaramalgamalg #14"), str("scholaramalgamalg #7"), str("exportiunivamalg #9"), str("scholaramalgamalg #9"))),
                and(in(col("i_category"), str("Women"), str("Music"), str("Men")), in(col("i_class"), str("accessories"), str("classical"), str("fragrances"), str("pants")),
                        in(col("i_brand"), str("amalgimporto #1"), str("edu packscholar #1"), str("exportiimporto #1"), str("importoamalg #1"))));
        return PlanNode.scan("store_sales")
                .join(PlanNode.scan("date_dim").filter(between(col("d_month_seq"), lit(1200), lit(1211))), "ss_sold_date_sk", "d_date_sk")
                .semiJoin(PlanNode.scan("store"), "ss_store_sk", "s_store_sk")
                .join(PlanNode.scan("item").filter(items), "ss_item_sk", "i_item_sk")
                .aggregate(List.of(key, period), Agg.sum("sum_sales", col("ss_sales_price")))
                .window(avg, "avg", col("sum_sales"), List.of(key), List.of())
                .filter(and(gt(col(avg), lit(0)), gt(div(abs(sub(col("sum_sales"), col(avg))), col(avg)), dec("0.1"))));
    }

    /** Monthly store sales in 1999 by item class, brand and store, deviating by more than a tenth from their average. */
    public static PlanNode q89() {
        Expr items = or(and(in(col("i_category"), str("Books"), str("Electronics"), str("Sports")), in(col("i_class"), str("computers"), str("stereo"), str("football"))),
                and(in(col("i_category"), str("Men"), str("Jewelry"), str("Women")), in(col("i_class"), str("shirts"), str("birdal"), str("dresses"))));
        List<String> keys = List.of("i_category", "i_class", "i_brand", "s_store_name", "s_company_name", "d_moy");
        List<PlanNode.Out> outs = new java.util.ArrayList<>();
        for (String k : keys) {
            outs.add(PlanNode.as(k, col(k)));
        }
        outs.add(PlanNode.as("sum_sales", col("sum_sales")));
        outs.add(PlanNode.as("avg_monthly_sales", col("avg_monthly_sales")));
        outs.add(PlanNode.as("deviation", sub(col("sum_sales"), col("avg_monthly_sales"))));
        return PlanNode.scan("store_sales")
                .join(year(1999), "ss_sold_date_sk", "d_date_sk")
                .join(PlanNode.scan("store"), "ss_store_sk", "s_store_sk")
                .join(PlanNode.scan("item").filter(items), "ss_item_sk", "i_item_sk")
                .aggregate(keys, Agg.sum("sum_sales", col("ss_sales_price")))
                .window("avg_monthly_sales", "avg", col("sum_sales"), List.of("i_category", "i_brand", "s_store_name", "s_company_name"), List.of())
                .filter(and(ne(col("avg_monthly_sales"), lit(0)), gt(div(abs(sub(col("sum_sales"), col("avg_monthly_sales"))), col("avg_monthly_sales")), dec("0.1"))))
                .project(outs.toArray(PlanNode.Out[]::new))
                .orderBy("deviation", "s_store_name", "i_category", "i_class", "i_brand", "s_company_name", "d_moy", "sum_sales", "avg_monthly_sales")
                .limit(100)
                .select("i_category", "i_class", "i_brand", "s_store_name", "s_company_name", "d_moy", "sum_sales", "avg_monthly_sales");
    }

    /**
     * The ten best and worst items of store 4 by average profit, among those above nine tenths of the average
     * profit of its sales without an address, side by side by rank.
     */
    public static PlanNode q44() {
        PlanNode items = PlanNode.scan("store_sales").filter(eq(col("ss_store_sk"), lit(4)))
                .aggregate(List.of("ss_item_sk"), Agg.avg("rank_col", col("ss_net_profit")))
                .crossJoin(PlanNode.scan("store_sales").filter(and(eq(col("ss_store_sk"), lit(4)), isNull(col("ss_addr_sk"))))
                        .aggregate(List.of(), Agg.avg("threshold", col("ss_net_profit"))))
                .filter(gt(col("rank_col"), mul(dec("0.9"), col("threshold"))));
        PlanNode best = items.window("rnk", "rank", null, List.of(), List.of("rank_col")).filter(lt(col("rnk"), lit(11)))
                .project(PlanNode.as("rnk", col("rnk")), PlanNode.as("best_sk", col("ss_item_sk")));
        PlanNode worst = items.window("rnk", "rank", null, List.of(), List.of("-rank_col")).filter(lt(col("rnk"), lit(11)))
                .project(PlanNode.as("worst_rnk", col("rnk")), PlanNode.as("worst_sk", col("ss_item_sk")));
        return best.join(worst, List.of("rnk"), List.of("worst_rnk"))
                .join(PlanNode.scan("item"), "best_sk", "i_item_sk")
                .project(PlanNode.as("rnk", col("rnk")), PlanNode.as("best_performing", col("i_product_name")), PlanNode.as("worst_sk", col("worst_sk")))
                .join(PlanNode.scan("item"), "worst_sk", "i_item_sk")
                .orderBy("rnk")
                .limit(100)
                .project(PlanNode.as("rnk", col("rnk")), PlanNode.as("best_performing", col("best_performing")), PlanNode.as("worst_performing", col("i_product_name")));
    }

    /**
     * Days on which an item's cumulative web sales in a year exceed its cumulative store sales. Each channel's
     * sales per item and day are a device aggregate with a running sum; they join fully on the host.
     */
    public static PlanNode q51() {
        PlanNode web = cumulative("web_sales", "ws_").project(PlanNode.as("item_sk", col("ws_item_sk")), PlanNode.as("d_date", col("d_date")),
                PlanNode.as("web_sales", col("cume")));
        PlanNode store = cumulative("store_sales", "ss_").project(PlanNode.as("s_item_sk", col("ss_item_sk")), PlanNode.as("s_date", col("d_date")),
                PlanNode.as("store_sales", col("cume")));
        return web.fullJoin(store, List.of("item_sk", "d_date"), List.of("s_item_sk", "s_date"))
                .project(PlanNode.as("item_sk", coalesce(col("item_sk"), col("s_item_sk"))), PlanNode.as("d_date", coalesce(col("d_date"), col("s_date"))),
                        PlanNode.as("web_sales", col("web_sales")), PlanNode.as("store_sales", col("store_sales")))
                .windowRows("web_cumulative", "max", col("web_sales"), List.of("item_sk"), List.of("d_date"))
                .windowRows("store_cumulative", "max", col("store_sales"), List.of("item_sk"), List.of("d_date"))
                .filter(gt(col("web_cumulative"), col("store_cumulative")))
                .orderBy("item_sk nulls first", "d_date nulls first")
                .limit(100)
                .select("item_sk", "d_date", "web_sales", "store_sales", "web_cumulative", "store_cumulative");
    }

    private static PlanNode cumulative(String sales, String p) {
        return PlanNode.scan(sales)
                .join(PlanNode.scan("date_dim").filter(between(col("d_month_seq"), lit(1200), lit(1211))), p + "sold_date_sk", "d_date_sk")
                .filter(isNotNull(col(p + "item_sk")))
                .aggregate(List.of(p + "item_sk", "d_date"), Agg.sum("sales", col(p + "sales_price")))
                .windowRows("cume", "sum", col("sales"), List.of(p + "item_sk"), List.of("d_date"));
    }

    /** Sales of some items, over three channels, in one month to addresses five hours behind GMT. */
    public static PlanNode q33() {
        return channels("i_manufact_id", eq(col("i_category"), str("Electronics")), 1998, 5).orderBy("total_sales").limit(100);
    }

    /** As {@link #q33}, by item id for three colours. */
    public static PlanNode q56() {
        return channels("i_item_id", in(col("i_color"), str("slate"), str("blanched"), str("burnished")), 2001, 2)
                .orderBy("total_sales nulls first", "i_item_id nulls first").limit(100);
    }

    /** As {@link #q33}, by item id for music. */
    public static PlanNode q60() {
        return channels("i_item_id", eq(col("i_category"), str("Music")), 1998, 9).orderBy("i_item_id", "total_sales").limit(100);
    }

    private static PlanNode channels(String key, Expr items, int year, int moy) {
        PlanNode selected = PlanNode.scan("item").semiJoin(PlanNode.scan("item").filter(items).derive("sel_" + key, col(key)), key, "sel_" + key);
        PlanNode month = PlanNode.scan("date_dim").filter(and(eq(col("d_year"), lit(year)), eq(col("d_moy"), lit(moy))));
        PlanNode gmt = PlanNode.scan("customer_address").filter(eq(col("ca_gmt_offset"), lit(-5)));
        List<PlanNode> parts = new java.util.ArrayList<>();
        for (String[] c : new String[][] {{"store_sales", "ss_", "ss_addr_sk"}, {"catalog_sales", "cs_", "cs_bill_addr_sk"}, {"web_sales", "ws_", "ws_bill_addr_sk"}}) {
            parts.add(PlanNode.scan(c[0])
                    .semiJoin(month, c[1] + "sold_date_sk", "d_date_sk")
                    .semiJoin(gmt, c[2], "ca_address_sk")
                    .join(selected, c[1] + "item_sk", "i_item_sk")
                    .aggregate(List.of(key), Agg.sum("total_sales", col(c[1] + "ext_sales_price"))));
        }
        return PlanNode.unionAll(parts.toArray(PlanNode[]::new)).aggregate(List.of(key), Agg.sum("total_sales", col("total_sales")));
    }

    /** Customers (by name) and days with purchases in all three channels in a year. */
    public static PlanNode q38() {
        List<String> k = List.of("last", "first", "day");
        return shoppers("store_sales", "ss_", "ss_customer_sk")
                .semiJoin(shoppers("catalog_sales", "cs_", "cs_bill_customer_sk"), k, k)
                .semiJoin(shoppers("web_sales", "ws_", "ws_bill_customer_sk"), k, k)
                .aggregate(List.of(), Agg.count("count_star()"));
    }

    /** Customers (by name) and days with store purchases but no catalog or web purchase in a year. */
    public static PlanNode q87() {
        List<String> k = List.of("last", "first", "day");
        return shoppers("store_sales", "ss_", "ss_customer_sk")
                .antiJoin(shoppers("catalog_sales", "cs_", "cs_bill_customer_sk"), k, k)
                .antiJoin(shoppers("web_sales", "ws_", "ws_bill_customer_sk"), k, k)
                .aggregate(List.of(), Agg.count("count_star()"));
    }

    /**
     * The distinct names and days of a channel's customers in a year: customer and day on the device, names on
     * the host. A NULL name is replaced by a marker, as set operations take NULLs to be equal.
     */
    private static PlanNode shoppers(String sales, String p, String customer) {
        Expr none = str("\u0000");
        return PlanNode.scan(sales)
                .semiJoin(PlanNode.scan("date_dim").filter(between(col("d_month_seq"), lit(1200), lit(1211))), p + "sold_date_sk", "d_date_sk")
                .aggregate(List.of(customer, p + "sold_date_sk"), Agg.count("n"))
                .join(PlanNode.scan("customer"), customer, "c_customer_sk")
                .project(PlanNode.as("last", coalesce(col("c_last_name"), none)), PlanNode.as("first", coalesce(col("c_first_name"), none)),
                        PlanNode.as("day", col(p + "sold_date_sk")))
                .aggregate(List.of("last", "first", "day"), Agg.count("n"));
    }

    /** Customer and item pairs bought in a year only in stores, only by catalog, and in both. */
    public static PlanNode q97() {
        PlanNode store = pairs("store_sales", "ss_", "ss_customer_sk").project(PlanNode.as("s_customer", col("customer")), PlanNode.as("s_item", col("item")));
        PlanNode catalog = pairs("catalog_sales", "cs_", "cs_bill_customer_sk").project(PlanNode.as("c_customer", col("customer")), PlanNode.as("c_item", col("item")));
        Expr s = isNotNull(col("s_customer"));
        Expr c = isNotNull(col("c_customer"));
        return store.fullJoin(catalog, List.of("s_customer", "s_item"), List.of("c_customer", "c_item"))
                .aggregate(List.of(), Agg.sum("store_only", when(and(s, not(c)), lit(1), lit(0))), Agg.sum("catalog_only", when(and(not(s), c), lit(1), lit(0))),
                        Agg.sum("store_and_catalog", when(and(s, c), lit(1), lit(0))));
    }

    private static PlanNode pairs(String sales, String p, String customer) {
        return PlanNode.scan(sales)
                .semiJoin(PlanNode.scan("date_dim").filter(between(col("d_month_seq"), lit(1200), lit(1211))), p + "sold_date_sk", "d_date_sk")
                .aggregate(List.of(customer, p + "item_sk"), Agg.count("n"))
                .project(PlanNode.as("customer", col(customer)), PlanNode.as("item", col(p + "item_sk")));
    }

    /**
     * Catalog sales of cheap items, less refunds, before and after a day, by warehouse state and item. Each sale
     * (order and item) is a device aggregate; the returns join it on the host.
     */
    public static PlanNode q40() {
        PlanNode sales = PlanNode.scan("catalog_sales")
                .semiJoin(PlanNode.scan("date_dim").filter(between(col("d_date"), date("2000-02-10"), date("2000-04-10"))), "cs_sold_date_sk", "d_date_sk")
                .semiJoin(PlanNode.scan("item").filter(between(col("i_current_price"), dec("0.99"), dec("1.49"))), "cs_item_sk", "i_item_sk")
                .aggregate(List.of("cs_order_number", "cs_item_sk", "cs_warehouse_sk", "cs_sold_date_sk"), Agg.sum("price", col("cs_sales_price")));
        PlanNode refunds = PlanNode.scan("catalog_returns")
                .aggregate(List.of("cr_order_number", "cr_item_sk"), Agg.sum("refunded", col("cr_refunded_cash")));
        Expr net = sub(col("price"), coalesce(col("refunded"), lit(0)));
        return sales.leftJoin(refunds, List.of("cs_order_number", "cs_item_sk"), List.of("cr_order_number", "cr_item_sk"))
                .join(PlanNode.scan("warehouse"), "cs_warehouse_sk", "w_warehouse_sk")
                .join(PlanNode.scan("item"), "cs_item_sk", "i_item_sk")
                .join(PlanNode.scan("date_dim"), "cs_sold_date_sk", "d_date_sk")
                .aggregate(List.of("w_state", "i_item_id"), Agg.sum("sales_before", when(lt(col("d_date"), date("2000-03-11")), net, lit(0))),
                        Agg.sum("sales_after", when(ge(col("d_date"), date("2000-03-11")), net, lit(0))))
                .orderBy("w_state", "i_item_id")
                .limit(100);
    }

    /** Store sales less returns for one return reason, per customer. */
    public static PlanNode q93() {
        Expr act = when(isNotNull(col("sr_return_quantity")), mul(sub(col("ss_quantity"), col("sr_return_quantity")), col("ss_sales_price")),
                mul(col("ss_quantity"), col("ss_sales_price")));
        return PlanNode.scan("store_returns")
                .semiJoin(PlanNode.scan("reason").filter(eq(col("r_reason_desc"), str("reason 28"))), "sr_reason_sk", "r_reason_sk")
                .join(PlanNode.scan("store_sales"), List.of("sr_ticket_number", "sr_item_sk"), List.of("ss_ticket_number", "ss_item_sk"))
                .aggregate(List.of("ss_customer_sk"), Agg.sum("sumsales", act))
                .orderBy("sumsales nulls first", "ss_customer_sk nulls first")
                .limit(100);
    }

    /** Catalog return losses in a month per call center, for two kinds of customers in one time zone. */
    public static PlanNode q91() {
        PlanNode customers = PlanNode.scan("customer")
                .semiJoin(PlanNode.scan("customer_address").filter(eq(col("ca_gmt_offset"), lit(-7))), "c_current_addr_sk", "ca_address_sk")
                .semiJoin(PlanNode.scan("household_demographics").filter(like(col("hd_buy_potential"), "Unknown%")), "c_current_hdemo_sk", "hd_demo_sk")
                .join(PlanNode.scan("customer_demographics").filter(or(and(eq(col("cd_marital_status"), str("M")), eq(col("cd_education_status"), str("Unknown"))),
                        and(eq(col("cd_marital_status"), str("W")), eq(col("cd_education_status"), str("Advanced Degree"))))), "c_current_cdemo_sk", "cd_demo_sk");
        return PlanNode.scan("catalog_returns")
                .semiJoin(PlanNode.scan("date_dim").filter(and(eq(col("d_year"), lit(1998)), eq(col("d_moy"), lit(11)))), "cr_returned_date_sk", "d_date_sk")
                .join(customers, "cr_returning_customer_sk", "c_customer_sk")
                .aggregate(List.of("cr_call_center_sk", "cd_marital_status", "cd_education_status"), Agg.sum("Returns_Loss", col("cr_net_loss")))
                .join(PlanNode.scan("call_center"), "cr_call_center_sk", "cc_call_center_sk")
                .orderBy("-Returns_Loss")
                .project(PlanNode.as("Call_Center", col("cc_call_center_id")), PlanNode.as("Call_Center_Name", col("cc_name")), PlanNode.as("Manager", col("cc_manager")),
                        PlanNode.as("Returns_Loss", col("Returns_Loss")));
    }

    /**
     * Customers of one city and income range, once per store return by someone of their demographics. The
     * returns (each one a group) and the customers are device aggregates; they join on the host.
     */
    public static PlanNode q84() {
        PlanNode chosen = PlanNode.scan("customer")
                .semiJoin(PlanNode.scan("customer_address").filter(eq(col("ca_city"), str("Edgewood"))), "c_current_addr_sk", "ca_address_sk")
                .semiJoin(PlanNode.scan("household_demographics").semiJoin(PlanNode.scan("income_band")
                        .filter(and(ge(col("ib_lower_bound"), lit(38128)), le(col("ib_upper_bound"), lit(38128 + 50000)))), "hd_income_band_sk", "ib_income_band_sk"),
                        "c_current_hdemo_sk", "hd_demo_sk");
        PlanNode returns = PlanNode.scan("store_returns")
                .semiJoin(chosen, "sr_cdemo_sk", "c_current_cdemo_sk")
                .aggregate(List.of("sr_ticket_number", "sr_item_sk", "sr_cdemo_sk"), Agg.count("n"));
        return returns.join(chosen.aggregate(List.of("c_customer_sk", "c_current_cdemo_sk"), Agg.count("m")), List.of("sr_cdemo_sk"), List.of("c_current_cdemo_sk"))
                .join(PlanNode.scan("customer"), "c_customer_sk", "c_customer_sk")
                .orderBy("c_customer_id nulls first")
                .limit(100)
                .project(PlanNode.as("customer_id", col("c_customer_id")),
                        PlanNode.as("customername", concat(concat(coalesce(col("c_last_name"), str("")), str(", ")), coalesce(col("c_first_name"), str("")))));
    }

    /** Customers in Georgia whose catalog returns in 2000 exceed their state's average by a fifth, with addresses. */
    public static PlanNode q81() {
        return aboveStateAverage("catalog_returns", "cr_", "cr_return_amt_inc_tax", 2000)
                .join(PlanNode.scan("customer_address"), "c_current_addr_sk", "ca_address_sk")
                .filter(eq(col("ca_state"), str("GA")))
                .orderBy("c_customer_id", "c_salutation", "c_first_name", "c_last_name", "ca_street_number", "ca_street_name", "ca_street_type", "ca_suite_number",
                        "ca_city", "ca_county", "ca_state", "ca_zip", "ca_country", "ca_gmt_offset", "ca_location_type", "ctr_total_return")
                .limit(100)
                .select("c_customer_id", "c_salutation", "c_first_name", "c_last_name", "ca_street_number", "ca_street_name", "ca_street_type", "ca_suite_number",
                        "ca_city", "ca_county", "ca_state", "ca_zip", "ca_country", "ca_gmt_offset", "ca_location_type", "ctr_total_return");
    }

    /** As {@link #q81}, for web returns in 2002, with customer details. */
    public static PlanNode q30() {
        List<String> cols = List.of("c_customer_id", "c_salutation", "c_first_name", "c_last_name", "c_preferred_cust_flag", "c_birth_day", "c_birth_month",
                "c_birth_year", "c_birth_country", "c_login", "c_email_address", "c_last_review_date_sk", "ctr_total_return");
        return aboveStateAverage("web_returns", "wr_", "wr_return_amt", 2002)
                .join(PlanNode.scan("customer_address"), "c_current_addr_sk", "ca_address_sk")
                .filter(eq(col("ca_state"), str("GA")))
                .orderBy(cols.stream().map(c -> c + " nulls first").toArray(String[]::new))
                .limit(100)
                .select(cols.toArray(String[]::new));
    }

    /**
     * Returns per customer and state of the returning address in a year, above 1.2 times the state's average,
     * joined to the customer.
     */
    private static PlanNode aboveStateAverage(String returns, String p, String amount, int year) {
        return PlanNode.scan(returns)
                .semiJoin(year(year), p + "returned_date_sk", "d_date_sk")
                .join(PlanNode.scan("customer_address"), p + "returning_addr_sk", "ca_address_sk")
                .aggregate(List.of(p + "returning_customer_sk", "ca_state"), Agg.sum("ctr_total_return", col(amount)))
                // The correlated subquery's state = state is never true for a NULL state.
                .filter(isNotNull(col("ca_state")))
                .window("state_avg", "avg", col("ctr_total_return"), List.of("ca_state"), List.of())
                .filter(gt(col("ctr_total_return"), mul(col("state_avg"), dec("1.2"))))
                .project(PlanNode.as("ctr_customer_sk", col(p + "returning_customer_sk")), PlanNode.as("ctr_total_return", col("ctr_total_return")))
                .join(PlanNode.scan("customer"), "ctr_customer_sk", "c_customer_sk");
    }

    /**
     * {@code GROUP BY ROLLUP(keys)} over {@code base}, a result with columns {@code keys} and {@code sums}: the
     * sums re-added for each prefix of the keys, the rest NULL, with column {@code lochierarchy} the number of
     * keys rolled up (0 for all keys kept). Each level sums the level below it rather than {@code base}, which
     * gives the same sums from far fewer rows.
     */
    static PlanNode rollup(PlanNode base, List<String> keys, String... sums) {
        List<PlanNode> levels = new java.util.ArrayList<>();
        Agg[] aggs = java.util.Arrays.stream(sums).map(c -> Agg.sum(c, col(c))).toArray(Agg[]::new);
        PlanNode below = base;
        for (int l = 0; l <= keys.size(); l++) {
            List<String> kept = keys.subList(0, keys.size() - l);
            PlanNode level = below.aggregate(kept, aggs);
            List<PlanNode.Out> outs = new java.util.ArrayList<>();
            for (String k : keys) {
                outs.add(PlanNode.as(k, kept.contains(k) ? col(k) : nullValue()));
            }
            outs.add(PlanNode.as("lochierarchy", lit(l)));
            for (String c : sums) {
                outs.add(PlanNode.as(c, col(c)));
            }
            levels.add(level.project(outs.toArray(PlanNode.Out[]::new)));
            below = level;
        }
        return PlanNode.unionAll(levels.toArray(PlanNode[]::new));
    }

    /** Average inventory on hand in a year, rolled up from product name through brand and class to category. */
    public static PlanNode q22() {
        PlanNode base = PlanNode.scan("inventory")
                .semiJoin(PlanNode.scan("date_dim").filter(between(col("d_month_seq"), lit(1200), lit(1211))), "inv_date_sk", "d_date_sk")
                .aggregate(List.of("inv_item_sk"), Agg.sum("q", col("inv_quantity_on_hand")), Agg.count("n", col("inv_quantity_on_hand")))
                .join(PlanNode.scan("item"), "inv_item_sk", "i_item_sk");
        return rollup(base, List.of("i_product_name", "i_brand", "i_class", "i_category"), "q", "n")
                .project(PlanNode.as("i_product_name", col("i_product_name")), PlanNode.as("i_brand", col("i_brand")), PlanNode.as("i_class", col("i_class")),
                        PlanNode.as("i_category", col("i_category")), PlanNode.as("qoh", div(col("q"), col("n"))))
                .orderBy("qoh nulls first", "i_product_name nulls first", "i_brand nulls first", "i_class nulls first", "i_category nulls first")
                .limit(100);
    }

    /** Average store sales figures for some customers in Tennessee in 2002, rolled up by item and state. */
    public static PlanNode q27() {
        String[] v = {"ss_quantity", "ss_list_price", "ss_coupon_amt", "ss_sales_price"};
        List<Agg> aggs = new java.util.ArrayList<>();
        for (int i = 0; i < v.length; i++) {
            aggs.add(Agg.sum("s" + i, col(v[i])));
            aggs.add(Agg.count("n" + i, col(v[i])));
        }
        PlanNode base = PlanNode.scan("store_sales")
                .semiJoin(PlanNode.scan("customer_demographics").filter(and(eq(col("cd_gender"), str("M")), eq(col("cd_marital_status"), str("S")),
                        eq(col("cd_education_status"), str("College")))), "ss_cdemo_sk", "cd_demo_sk")
                .semiJoin(year(2002), "ss_sold_date_sk", "d_date_sk")
                .join(PlanNode.scan("store").filter(eq(col("s_state"), str("TN"))), "ss_store_sk", "s_store_sk")
                .aggregate(List.of("ss_item_sk", "s_state"), aggs.toArray(Agg[]::new))
                .join(PlanNode.scan("item"), "ss_item_sk", "i_item_sk");
        List<PlanNode.Out> outs = new java.util.ArrayList<>(List.of(PlanNode.as("i_item_id", col("i_item_id")), PlanNode.as("s_state", col("s_state")),
                PlanNode.as("g_state", when(eq(col("lochierarchy"), lit(0)), lit(0), lit(1)))));
        for (int i = 0; i < v.length; i++) {
            outs.add(PlanNode.as("agg" + (i + 1), div(col("s" + i), col("n" + i))));
        }
        return rollup(base, List.of("i_item_id", "s_state"), "s0", "n0", "s1", "n1", "s2", "n2", "s3", "n3")
                .project(outs.toArray(PlanNode.Out[]::new))
                .orderBy("i_item_id nulls first", "s_state nulls first")
                .limit(100);
    }

    /** Store gross margin in Tennessee in 2001, rolled up by category and class, ranked within each parent. */
    public static PlanNode q36() {
        PlanNode base = PlanNode.scan("store_sales")
                .semiJoin(year(2001), "ss_sold_date_sk", "d_date_sk")
                .semiJoin(PlanNode.scan("store").filter(eq(col("s_state"), str("TN"))), "ss_store_sk", "s_store_sk")
                .aggregate(List.of("ss_item_sk"), Agg.sum("profit", col("ss_net_profit")), Agg.sum("sales", col("ss_ext_sales_price")))
                .join(PlanNode.scan("item"), "ss_item_sk", "i_item_sk");
        return ranked(rollup(base, List.of("i_category", "i_class"), "profit", "sales"), "gross_margin", div(mul(col("profit"), dec("1.0000")), col("sales")), "gross_margin",
                "i_category", "i_class", " nulls first");
    }

    /** Web sales in a year, rolled up by category and class, ranked within each parent. */
    public static PlanNode q86() {
        PlanNode base = PlanNode.scan("web_sales")
                .semiJoin(PlanNode.scan("date_dim").filter(between(col("d_month_seq"), lit(1200), lit(1211))), "ws_sold_date_sk", "d_date_sk")
                .aggregate(List.of("ws_item_sk"), Agg.sum("total_sum", col("ws_net_paid")))
                .join(PlanNode.scan("item"), "ws_item_sk", "i_item_sk");
        return ranked(rollup(base, List.of("i_category", "i_class"), "total_sum"), "total_sum", col("total_sum"), "-total_sum", "i_category", "i_class", " nulls first");
    }

    /**
     * A category and class rollup with {@code value} as column {@code name}, ranked by {@code order} among the
     * rows of the same level and, for classes, category; ordered by level (top first), category and rank.
     */
    private static PlanNode ranked(PlanNode rollup, String name, Expr value, String order, String top, String sub, String nulls) {
        Expr parent = when(eq(col("lochierarchy"), lit(0)), col(top), nullValue());
        PlanNode rows = rollup.project(PlanNode.as(name, value), PlanNode.as(top, col(top)), PlanNode.as(sub, col(sub)),
                        PlanNode.as("lochierarchy", col("lochierarchy")), PlanNode.as("parent", parent))
                .window("rank_within_parent", "rank", null, List.of("lochierarchy", "parent"), List.of(order))
                .orderBy("-lochierarchy" + nulls, "parent" + nulls, "rank_within_parent" + nulls)
                .limit(100);
        return rows.select(name, top, sub, "lochierarchy", "rank_within_parent");
    }

    /** Store profit in a year, rolled up by state and county, ranked within each parent. */
    public static PlanNode q70() {
        PlanNode months = PlanNode.scan("date_dim").filter(between(col("d_month_seq"), lit(1200), lit(1211)));
        PlanNode base = PlanNode.scan("store_sales")
                .semiJoin(months, "ss_sold_date_sk", "d_date_sk")
                .join(PlanNode.scan("store"), "ss_store_sk", "s_store_sk")
                .aggregate(List.of("s_state", "s_county"), Agg.sum("total_sum", col("ss_net_profit")));
        PlanNode states = base.aggregate(List.of("s_state"), Agg.sum("profit", col("total_sum")))
                .window("ranking", "rank", null, List.of("s_state"), List.of("-profit"))
                .filter(le(col("ranking"), lit(5)))
                .project(PlanNode.as("top_state", col("s_state")));
        return ranked(rollup(base.semiJoin(states, List.of("s_state"), List.of("top_state")), List.of("s_state", "s_county"), "total_sum"),
                "total_sum", col("total_sum"), "-total_sum", "s_state", "s_county", "");
    }

    /** Average catalog sales figures in 1998 for some customers, rolled up from item through country, state and county. */
    public static PlanNode q18() {
        String[] v = {"cs_quantity", "cs_list_price", "cs_coupon_amt", "cs_sales_price", "cs_net_profit", "c_birth_year", "cd_dep_count"};
        List<Agg> aggs = new java.util.ArrayList<>();
        String[] sums = new String[2 * v.length];
        for (int i = 0; i < v.length; i++) {
            aggs.add(Agg.sum("s" + i, col(v[i])));
            aggs.add(Agg.count("n" + i, col(v[i])));
            sums[2 * i] = "s" + i;
            sums[2 * i + 1] = "n" + i;
        }
        PlanNode customers = PlanNode.scan("customer")
                .filter(in(col("c_birth_month"), lit(1), lit(6), lit(8), lit(9), lit(12), lit(2)))
                .semiJoin(PlanNode.scan("customer_demographics"), "c_current_cdemo_sk", "cd_demo_sk")
                .join(PlanNode.scan("customer_address").filter(in(col("ca_state"), str("MS"), str("IN"), str("ND"), str("OK"), str("NM"), str("VA"))),
                        "c_current_addr_sk", "ca_address_sk");
        PlanNode base = PlanNode.scan("catalog_sales")
                .semiJoin(year(1998), "cs_sold_date_sk", "d_date_sk")
                .join(PlanNode.scan("customer_demographics").filter(and(eq(col("cd_gender"), str("F")), eq(col("cd_education_status"), str("Unknown")))),
                        "cs_bill_cdemo_sk", "cd_demo_sk")
                .join(customers, "cs_bill_customer_sk", "c_customer_sk")
                .aggregate(List.of("cs_item_sk", "ca_country", "ca_state", "ca_county"), aggs.toArray(Agg[]::new))
                .join(PlanNode.scan("item"), "cs_item_sk", "i_item_sk");
        List<PlanNode.Out> outs = new java.util.ArrayList<>();
        for (String k : List.of("i_item_id", "ca_country", "ca_state", "ca_county")) {
            outs.add(PlanNode.as(k, col(k)));
        }
        for (int i = 0; i < v.length; i++) {
            outs.add(PlanNode.as("agg" + (i + 1), div(col("s" + i), col("n" + i))));
        }
        return rollup(base, List.of("i_item_id", "ca_country", "ca_state", "ca_county"), sums)
                .project(outs.toArray(PlanNode.Out[]::new))
                .orderBy("ca_country nulls first", "ca_state nulls first", "ca_county nulls first", "i_item_id nulls first")
                .limit(100);
    }

    /** Store sales in a year rolled up over eight levels from category to store, the top 100 per category. */
    public static PlanNode q67() {
        List<String> keys = List.of("i_category", "i_class", "i_brand", "i_product_name", "d_year", "d_qoy", "d_moy", "s_store_id");
        PlanNode base = PlanNode.scan("store_sales")
                .join(PlanNode.scan("date_dim").filter(between(col("d_month_seq"), lit(1200), lit(1211))), "ss_sold_date_sk", "d_date_sk")
                .aggregate(List.of("ss_item_sk", "ss_store_sk", "d_year", "d_qoy", "d_moy"),
                        Agg.sum("sumsales", coalesce(mul(col("ss_sales_price"), col("ss_quantity")), lit(0))))
                .join(PlanNode.scan("item"), "ss_item_sk", "i_item_sk")
                .join(PlanNode.scan("store"), "ss_store_sk", "s_store_sk");
        List<String> order = new java.util.ArrayList<>();
        keys.forEach(k -> order.add(k + " nulls first"));
        order.add("sumsales nulls first");
        order.add("rk nulls first");
        List<String> out = new java.util.ArrayList<>(keys);
        out.add("sumsales");
        out.add("rk");
        return rollup(base, keys, "sumsales")
                .window("rk", "rank", null, List.of("i_category"), List.of("-sumsales"))
                .filter(le(col("rk"), lit(100)))
                .orderBy(order.toArray(String[]::new))
                .limit(100)
                .select(out.toArray(String[]::new));
    }

    /**
     * Sales, returns and profit of two weeks per store, catalog page and web site, rolled up by channel and id.
     * Each channel's sales and returns are device aggregates per outlet, united on the host.
     */
    public static PlanNode q5() {
        PlanNode days = PlanNode.scan("date_dim").filter(between(col("d_date"), date("2000-08-23"), date("2000-09-06")));
        PlanNode store = outlet(PlanNode.scan("store_sales").semiJoin(days, "ss_sold_date_sk", "d_date_sk")
                        .aggregate(List.of("ss_store_sk"), Agg.sum("sales", col("ss_ext_sales_price")), Agg.sum("profit", col("ss_net_profit"))),
                PlanNode.scan("store_returns").semiJoin(days, "sr_returned_date_sk", "d_date_sk")
                        .aggregate(List.of("sr_store_sk"), Agg.sum("returns_", col("sr_return_amt")), Agg.sum("loss", col("sr_net_loss"))),
                "ss_store_sk", "sr_store_sk", "store", "s_store_sk", "s_store_id", "store channel", "store");
        PlanNode catalog = outlet(PlanNode.scan("catalog_sales").semiJoin(days, "cs_sold_date_sk", "d_date_sk")
                        .aggregate(List.of("cs_catalog_page_sk"), Agg.sum("sales", col("cs_ext_sales_price")), Agg.sum("profit", col("cs_net_profit"))),
                PlanNode.scan("catalog_returns").semiJoin(days, "cr_returned_date_sk", "d_date_sk")
                        .aggregate(List.of("cr_catalog_page_sk"), Agg.sum("returns_", col("cr_return_amount")), Agg.sum("loss", col("cr_net_loss"))),
                "cs_catalog_page_sk", "cr_catalog_page_sk", "catalog_page", "cp_catalog_page_sk", "cp_catalog_page_id", "catalog channel", "catalog_page");
        PlanNode web = outlet(PlanNode.scan("web_sales").semiJoin(days, "ws_sold_date_sk", "d_date_sk")
                        .aggregate(List.of("ws_web_site_sk"), Agg.sum("sales", col("ws_ext_sales_price")), Agg.sum("profit", col("ws_net_profit"))),
                PlanNode.scan("web_returns").semiJoin(days, "wr_returned_date_sk", "d_date_sk")
                        .join(PlanNode.scan("web_sales").derive("site_sk", col("ws_web_site_sk")), List.of("wr_item_sk", "wr_order_number"), List.of("ws_item_sk", "ws_order_number"))
                        .aggregate(List.of("site_sk"), Agg.sum("returns_", col("wr_return_amt")), Agg.sum("loss", col("wr_net_loss"))),
                "ws_web_site_sk", "site_sk", "web_site", "web_site_sk", "web_site_id", "web channel", "web_site");
        return rollup(PlanNode.unionAll(store, catalog, web), List.of("channel", "id"), "sales", "returns_", "profit")
                .orderBy("channel nulls first", "id nulls first")
                .limit(100)
                .select("channel", "id", "sales", "returns_", "profit");
    }

    /**
     * A channel's sales and returns per outlet, each NULL-free sum taken as 0 where the other side has a row,
     * summed per outlet id: channel, id ({@code prefix} and the outlet's id), sales, returns_, profit.
     */
    private static PlanNode outlet(PlanNode sales, PlanNode returns, String saleKey, String returnKey, String dim, String dimKey, String dimId, String channel,
            String prefix) {
        PlanNode s = sales.project(PlanNode.as("sk", col(saleKey)), PlanNode.as("sales", col("sales")), PlanNode.as("returns_", lit(0)),
                PlanNode.as("profit", col("profit")));
        PlanNode r = returns.project(PlanNode.as("sk", col(returnKey)), PlanNode.as("sales", lit(0)), PlanNode.as("returns_", col("returns_")),
                PlanNode.as("profit", sub(lit(0), col("loss"))));
        return PlanNode.unionAll(s, r)
                .join(PlanNode.scan(dim), "sk", dimKey)
                .aggregate(List.of(dimId), Agg.sum("sales", col("sales")), Agg.sum("returns_", col("returns_")), Agg.sum("profit", col("profit")))
                .project(PlanNode.as("channel", str(channel)), PlanNode.as("id", concat(str(prefix), col(dimId))), PlanNode.as("sales", col("sales")),
                        PlanNode.as("returns_", col("returns_")), PlanNode.as("profit", col("profit")));
    }

    /** Sales, returns and profit of a month per store, call center and web page, rolled up by channel and id. */
    public static PlanNode q77() {
        PlanNode days = PlanNode.scan("date_dim").filter(between(col("d_date"), date("2000-08-23"), date("2000-09-22")));
        PlanNode ss = PlanNode.scan("store_sales").semiJoin(days, "ss_sold_date_sk", "d_date_sk").semiJoin(PlanNode.scan("store"), "ss_store_sk", "s_store_sk")
                .aggregate(List.of("ss_store_sk"), Agg.sum("sales", col("ss_ext_sales_price")), Agg.sum("profit", col("ss_net_profit")));
        PlanNode sr = PlanNode.scan("store_returns").semiJoin(days, "sr_returned_date_sk", "d_date_sk").semiJoin(PlanNode.scan("store"), "sr_store_sk", "s_store_sk")
                .aggregate(List.of("sr_store_sk"), Agg.sum("returns_", col("sr_return_amt")), Agg.sum("profit_loss", col("sr_net_loss")));
        PlanNode cs = PlanNode.scan("catalog_sales").semiJoin(days, "cs_sold_date_sk", "d_date_sk")
                .aggregate(List.of("cs_call_center_sk"), Agg.sum("sales", col("cs_ext_sales_price")), Agg.sum("profit", col("cs_net_profit")));
        PlanNode cr = PlanNode.scan("catalog_returns").semiJoin(days, "cr_returned_date_sk", "d_date_sk")
                .aggregate(List.of("cr_call_center_sk"), Agg.sum("returns_", col("cr_return_amount")), Agg.sum("profit_loss", col("cr_net_loss")));
        PlanNode ws = PlanNode.scan("web_sales").semiJoin(days, "ws_sold_date_sk", "d_date_sk").semiJoin(PlanNode.scan("web_page"), "ws_web_page_sk", "wp_web_page_sk")
                .aggregate(List.of("ws_web_page_sk"), Agg.sum("sales", col("ws_ext_sales_price")), Agg.sum("profit", col("ws_net_profit")));
        PlanNode wr = PlanNode.scan("web_returns").semiJoin(days, "wr_returned_date_sk", "d_date_sk").semiJoin(PlanNode.scan("web_page"), "wr_web_page_sk", "wp_web_page_sk")
                .aggregate(List.of("wr_web_page_sk"), Agg.sum("returns_", col("wr_return_amt")), Agg.sum("profit_loss", col("wr_net_loss")));
        PlanNode store = ss.leftJoin(sr, List.of("ss_store_sk"), List.of("sr_store_sk"))
                .project(PlanNode.as("channel", str("store channel")), PlanNode.as("id", col("ss_store_sk")), PlanNode.as("sales", col("sales")),
                        PlanNode.as("returns_", coalesce(col("returns_"), lit(0))), PlanNode.as("profit", sub(col("profit"), coalesce(col("profit_loss"), lit(0)))));
        PlanNode catalog = cs.crossJoin(cr)
                .project(PlanNode.as("channel", str("catalog channel")), PlanNode.as("id", col("cs_call_center_sk")), PlanNode.as("sales", col("sales")),
                        PlanNode.as("returns_", col("returns_")), PlanNode.as("profit", sub(col("profit"), col("profit_loss"))));
        PlanNode web = ws.leftJoin(wr, List.of("ws_web_page_sk"), List.of("wr_web_page_sk"))
                .project(PlanNode.as("channel", str("web channel")), PlanNode.as("id", col("ws_web_page_sk")), PlanNode.as("sales", col("sales")),
                        PlanNode.as("returns_", coalesce(col("returns_"), lit(0))), PlanNode.as("profit", sub(col("profit"), coalesce(col("profit_loss"), lit(0)))));
        return rollup(PlanNode.unionAll(store, catalog, web), List.of("channel", "id"), "sales", "returns_", "profit")
                .orderBy("channel nulls first", "id nulls first", "-returns_")
                .limit(100)
                .select("channel", "id", "sales", "returns_", "profit");
    }

    /**
     * Sales of dear items without TV promotion in a month, less their returns, per store, catalog page and web
     * site, rolled up by channel and id. Each sale (item and ticket or order) is a device aggregate, as are the
     * returns; they join on the host.
     */
    public static PlanNode q80() {
        return rollup(PlanNode.unionAll(
                        promoted("store_sales", "ss_", "ss_ticket_number", "ss_store_sk", "store_returns", "sr_", "sr_ticket_number", "sr_return_amt",
                                "store", "s_store_sk", "s_store_id", "store channel", "store"),
                        promoted("catalog_sales", "cs_", "cs_order_number", "cs_catalog_page_sk", "catalog_returns", "cr_", "cr_order_number", "cr_return_amount",
                                "catalog_page", "cp_catalog_page_sk", "cp_catalog_page_id", "catalog channel", "catalog_page"),
                        promoted("web_sales", "ws_", "ws_order_number", "ws_web_site_sk", "web_returns", "wr_", "wr_order_number", "wr_return_amt",
                                "web_site", "web_site_sk", "web_site_id", "web channel", "web_site")),
                        List.of("channel", "id"), "sales", "returns_", "profit")
                .orderBy("channel nulls first", "id nulls first")
                .limit(100)
                .select("channel", "id", "sales", "returns_", "profit");
    }

    private static PlanNode promoted(String sales, String p, String ticket, String outlet, String returns, String rp, String rticket, String amount, String dim,
            String dimKey, String dimId, String channel, String prefix) {
        PlanNode sold = PlanNode.scan(sales)
                .semiJoin(PlanNode.scan("date_dim").filter(between(col("d_date"), date("2000-08-23"), date("2000-09-22"))), p + "sold_date_sk", "d_date_sk")
                .semiJoin(PlanNode.scan("item").filter(gt(col("i_current_price"), lit(50))), p + "item_sk", "i_item_sk")
                .semiJoin(PlanNode.scan("promotion").filter(eq(col("p_channel_tv"), str("N"))), p + "promo_sk", "p_promo_sk")
                .aggregate(List.of(outlet, p + "item_sk", ticket), Agg.sum("sales", col(p + "ext_sales_price")), Agg.sum("profit", col(p + "net_profit")));
        PlanNode back = PlanNode.scan(returns)
                .aggregate(List.of(rp + "item_sk", rticket), Agg.sum("returned", col(amount)), Agg.sum("loss", col(rp + "net_loss")));
        return sold.leftJoin(back, List.of(p + "item_sk", ticket), List.of(rp + "item_sk", rticket))
                .join(PlanNode.scan(dim), outlet, dimKey)
                .aggregate(List.of(dimId), Agg.sum("sales", col("sales")), Agg.sum("returns_", coalesce(col("returned"), lit(0))),
                        Agg.sum("profit", sub(col("profit"), coalesce(col("loss"), lit(0)))))
                .project(PlanNode.as("channel", str(channel)), PlanNode.as("id", concat(str(prefix), col(dimId))), PlanNode.as("sales", col("sales")),
                        PlanNode.as("returns_", col("returns_")), PlanNode.as("profit", col("profit")));
    }

    /** Sales with a missing store, ship customer or ship address, per channel, quarter and category. */
    public static PlanNode q76() {
        List<PlanNode> parts = new java.util.ArrayList<>();
        for (String[] c : new String[][] {{"store_sales", "ss_", "ss_store_sk", "store"}, {"web_sales", "ws_", "ws_ship_customer_sk", "web"},
                {"catalog_sales", "cs_", "cs_ship_addr_sk", "catalog"}}) {
            parts.add(PlanNode.scan(c[0])
                    .filter(isNull(col(c[2])))
                    .join(PlanNode.scan("date_dim"), c[1] + "sold_date_sk", "d_date_sk")
                    .join(PlanNode.scan("item"), c[1] + "item_sk", "i_item_sk")
                    .aggregate(List.of("d_year", "d_qoy", "i_category"), Agg.count("sales_cnt"), Agg.sum("sales_amt", col(c[1] + "ext_sales_price")))
                    .project(PlanNode.as("channel", str(c[3])), PlanNode.as("col_name", str(c[2])), PlanNode.as("d_year", col("d_year")),
                            PlanNode.as("d_qoy", col("d_qoy")), PlanNode.as("i_category", col("i_category")), PlanNode.as("sales_cnt", col("sales_cnt")),
                            PlanNode.as("sales_amt", col("sales_amt"))));
        }
        return PlanNode.unionAll(parts.toArray(PlanNode[]::new))
                .orderBy("channel nulls first", "col_name nulls first", "d_year nulls first", "d_qoy nulls first", "i_category nulls first")
                .limit(100);
    }

    /** Sales of one manager's brands in November 1999 at breakfast and dinner, per brand and minute, over three channels. */
    public static PlanNode q71() {
        PlanNode month = PlanNode.scan("date_dim").filter(and(eq(col("d_moy"), lit(11)), eq(col("d_year"), lit(1999))));
        List<PlanNode> parts = new java.util.ArrayList<>();
        for (String[] c : new String[][] {{"web_sales", "ws_"}, {"catalog_sales", "cs_"}, {"store_sales", "ss_"}}) {
            parts.add(PlanNode.scan(c[0])
                    .semiJoin(month, c[1] + "sold_date_sk", "d_date_sk")
                    .join(PlanNode.scan("item").filter(eq(col("i_manager_id"), lit(1))), c[1] + "item_sk", "i_item_sk")
                    .join(PlanNode.scan("time_dim").filter(or(eq(col("t_meal_time"), str("breakfast")), eq(col("t_meal_time"), str("dinner")))),
                            c[1] + "sold_time_sk", "t_time_sk")
                    .aggregate(List.of("i_brand", "i_brand_id", "t_hour", "t_minute"), Agg.sum("ext_price", col(c[1] + "ext_sales_price"))));
        }
        return PlanNode.unionAll(parts.toArray(PlanNode[]::new))
                .aggregate(List.of("i_brand", "i_brand_id", "t_hour", "t_minute"), Agg.sum("ext_price", col("ext_price")))
                .orderBy("-ext_price nulls first", "i_brand_id nulls first", "t_hour nulls first")
                .project(PlanNode.as("brand_id", col("i_brand_id")), PlanNode.as("brand", col("i_brand")), PlanNode.as("t_hour", col("t_hour")),
                        PlanNode.as("t_minute", col("t_minute")), PlanNode.as("ext_price", col("ext_price")));
    }

    private static final String[] DAYS = {"Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"};

    /** Day-of-week sums ({@code sun} .. {@code sat}) of column {@code s} over rows with {@code d_day_name}, per {@code keys}. */
    private static PlanNode weekdays(PlanNode perDay, List<String> keys) {
        Agg[] aggs = new Agg[DAYS.length];
        for (int i = 0; i < DAYS.length; i++) {
            aggs[i] = Agg.sum(DAYS[i].substring(0, 3).toLowerCase(java.util.Locale.ROOT), when(eq(col("d_day_name"), str(DAYS[i])), col("s"), nullValue()));
        }
        return perDay.aggregate(keys, aggs);
    }

    /** The days (one row each) of the weeks in {@code range} of date_dim, by week as {@code dw}. */
    private static PlanNode daysOfWeeks(Expr range) {
        return PlanNode.scan("date_dim").filter(range).aggregate(List.of("d_week_seq", "d_date_sk"), Agg.count("n"))
                .project(PlanNode.as("dw", col("d_week_seq")), PlanNode.as("dsk", col("d_date_sk")));
    }

    /** Web and catalog sales per day of week in 2001 against the same week of 2002. */
    public static PlanNode q2() {
        List<PlanNode> parts = new java.util.ArrayList<>();
        for (String[] c : new String[][] {{"web_sales", "ws_"}, {"catalog_sales", "cs_"}}) {
            parts.add(PlanNode.scan(c[0]).join(PlanNode.scan("date_dim"), c[1] + "sold_date_sk", "d_date_sk")
                    .aggregate(List.of("d_week_seq", "d_day_name"), Agg.sum("s", col(c[1] + "ext_sales_price"))));
        }
        PlanNode week = weekdays(PlanNode.unionAll(parts.toArray(PlanNode[]::new)), List.of("d_week_seq"));
        PlanNode y = week.join(daysOfWeeks(eq(col("d_year"), lit(2001))), List.of("d_week_seq"), List.of("dw"));
        List<PlanNode.Out> zs = new java.util.ArrayList<>(List.of(PlanNode.as("wk", sub(col("d_week_seq"), lit(53)))));
        List<PlanNode.Out> outs = new java.util.ArrayList<>(List.of(PlanNode.as("d_week_seq1", col("d_week_seq"))));
        for (int i = 0; i < DAYS.length; i++) {
            String d = DAYS[i].substring(0, 3).toLowerCase(java.util.Locale.ROOT);
            zs.add(PlanNode.as(d + "2", col(d)));
            outs.add(PlanNode.as(i < 6 ? "r" + (i + 1) : "round((sat_sales1 / sat_sales2), 2)", round(div(col(d), col(d + "2")), 2)));
        }
        PlanNode z = week.join(daysOfWeeks(eq(col("d_year"), lit(2002))), List.of("d_week_seq"), List.of("dw")).project(zs.toArray(PlanNode.Out[]::new));
        return y.join(z, List.of("d_week_seq"), List.of("wk")).project(outs.toArray(PlanNode.Out[]::new)).orderBy("d_week_seq1 nulls first");
    }

    /** Store sales per day of week in one year against the same week of the next, per store. */
    public static PlanNode q59() {
        PlanNode wss = weekdays(PlanNode.scan("store_sales").join(PlanNode.scan("date_dim"), "ss_sold_date_sk", "d_date_sk")
                .aggregate(List.of("d_week_seq", "ss_store_sk", "d_day_name"), Agg.sum("s", col("ss_sales_price"))), List.of("d_week_seq", "ss_store_sk"))
                .join(PlanNode.scan("store"), "ss_store_sk", "s_store_sk");
        PlanNode y = wss.join(daysOfWeeks(between(col("d_month_seq"), lit(1212), lit(1223))), List.of("d_week_seq"), List.of("dw"));
        List<PlanNode.Out> zs = new java.util.ArrayList<>(List.of(PlanNode.as("wk", sub(col("d_week_seq"), lit(52))), PlanNode.as("s_store_id2", col("s_store_id"))));
        List<PlanNode.Out> outs = new java.util.ArrayList<>(List.of(PlanNode.as("s_store_name1", col("s_store_name")), PlanNode.as("s_store_id1", col("s_store_id")),
                PlanNode.as("d_week_seq1", col("d_week_seq"))));
        for (String day : DAYS) {
            String d = day.substring(0, 3).toLowerCase(java.util.Locale.ROOT);
            zs.add(PlanNode.as(d + "2", col(d)));
            outs.add(PlanNode.as(d + "_sales_ratio", div(col(d), col(d + "2"))));
        }
        PlanNode z = wss.join(daysOfWeeks(between(col("d_month_seq"), lit(1224), lit(1235))), List.of("d_week_seq"), List.of("dw")).project(zs.toArray(PlanNode.Out[]::new));
        return y.join(z, List.of("s_store_id", "d_week_seq"), List.of("s_store_id2", "wk"))
                .project(outs.toArray(PlanNode.Out[]::new))
                .orderBy("s_store_name1 nulls first", "s_store_id1 nulls first", "d_week_seq1 nulls first")
                .limit(100);
    }

    /**
     * Average, count and distinct count of list prices in six buckets of store sales. Each bucket counts sales
     * per list price on the device; the host sums them, counting the prices for the distinct count.
     */
    public static PlanNode q28() {
        int[][] b = {{0, 8, 459, 57}, {6, 90, 2323, 31}, {11, 142, 12214, 79}, {16, 135, 6071, 38}, {21, 122, 836, 17}, {26, 154, 7326, 7}};
        PlanNode out = null;
        for (int i = 0; i < b.length; i++) {
            String n = "B" + (i + 1);
            PlanNode bucket = PlanNode.scan("store_sales")
                    .filter(and(between(col("ss_quantity"), lit(b[i][0] == 0 ? 0 : b[i][0]), lit(b[i][0] == 0 ? 5 : b[i][0] + 4)),
                            or(between(col("ss_list_price"), lit(b[i][1]), lit(b[i][1] + 10)), between(col("ss_coupon_amt"), lit(b[i][2]), lit(b[i][2] + 1000)),
                                    between(col("ss_wholesale_cost"), lit(b[i][3]), lit(b[i][3] + 20)))))
                    .aggregate(List.of("ss_list_price"), Agg.count("n"))
                    .filter(isNotNull(col("ss_list_price")))
                    .aggregate(List.of(), Agg.sum("total", mul(col("ss_list_price"), col("n"))), Agg.sum(n + "_CNT", col("n")), Agg.count(n + "_CNTD"))
                    .project(PlanNode.as(n + "_LP", div(col("total"), col(n + "_CNT"))), PlanNode.as(n + "_CNT", col(n + "_CNT")), PlanNode.as(n + "_CNTD", col(n + "_CNTD")));
            out = out == null ? bucket : out.crossJoin(bucket);
        }
        return out;
    }

    private static final String[] Q8_ZIPS = {"24128", "76232", "65084", "87816", "83926", "77556", "20548", "26231", "43848", "15126", "91137", "61265", "98294", "25782", "17920", "18426", "98235", "40081", "84093", "28577", "55565", "17183", "54601", "67897", "22752", "86284", "18376", "38607", "45200", "21756", "29741", "96765", "23932", "89360", "29839", "25989", "28898", "91068", "72550", "10390", "18845", "47770", "82636", "41367", "76638", "86198", "81312", "37126", "39192", "88424", "72175", "81426", "53672", "10445", "42666", "66864", "66708", "41248", "48583", "82276", "18842", "78890", "49448", "14089", "38122", "34425", "79077", "19849", "43285", "39861", "66162", "77610", "13695", "99543", "83444", "83041", "12305", "57665", "68341", "25003", "57834", "62878", "49130", "81096", "18840", "27700", "23470", "50412", "21195", "16021", "76107", "71954", "68309", "18119", "98359", "64544", "10336", "86379", "27068", "39736", "98569", "28915", "24206", "56529", "57647", "54917", "42961", "91110", "63981", "14922", "36420", "23006", "67467", "32754", "30903", "20260", "31671", "51798", "72325", "85816", "68621", "13955", "36446", "41766", "68806", "16725", "15146", "22744", "35850", "88086", "51649", "18270", "52867", "39972", "96976", "63792", "11376", "94898", "13595", "10516", "90225", "58943", "39371", "94945", "28587", "96576", "57855", "28488", "26105", "83933", "25858", "34322", "44438", "73171", "30122", "34102", "22685", "71256", "78451", "54364", "13354", "45375", "40558", "56458", "28286", "45266", "47305", "69399", "83921", "26233", "11101", "15371", "69913", "35942", "15882", "25631", "24610", "44165", "99076", "33786", "70738", "26653", "14328", "72305", "62496", "22152", "10144", "64147", "48425", "14663", "21076", "18799", "30450", "63089", "81019", "68893", "24996", "51200", "51211", "45692", "92712", "70466", "79994", "22437", "25280", "38935", "71791", "73134", "56571", "14060", "19505", "72425", "56575", "74351", "68786", "51650", "20004", "18383", "76614", "11634", "18906", "15765", "41368", "73241", "76698", "78567", "97189", "28545", "76231", "75691", "22246", "51061", "90578", "56691", "68014", "51103", "94167", "57047", "14867", "73520", "15734", "63435", "25733", "35474", "24676", "94627", "53535", "17879", "15559", "53268", "59166", "11928", "59402", "33282", "45721", "43933", "68101", "33515", "36634", "71286", "19736", "58058", "55253", "67473", "41918", "19515", "36495", "19430", "22351", "77191", "91393", "49156", "50298", "87501", "18652", "53179", "18767", "63193", "23968", "65164", "68880", "21286", "72823", "58470", "67301", "13394", "31016", "70372", "67030", "40604", "24317", "45748", "39127", "26065", "77721", "31029", "31880", "60576", "24671", "45549", "13376", "50016", "33123", "19769", "22927", "97789", "46081", "72151", "15723", "46136", "51949", "68100", "96888", "64528", "14171", "79777", "28709", "11489", "25103", "32213", "78668", "22245", "15798", "27156", "37930", "62971", "21337", "51622", "67853", "10567", "38415", "15455", "58263", "42029", "60279", "37125", "56240", "88190", "50308", "26859", "64457", "89091", "82136", "62377", "36233", "63837", "58078", "17043", "30010", "60099", "28810", "98025", "29178", "87343", "73273", "30469", "64034", "39516", "86057", "21309", "90257", "67875", "40162", "11356", "73650", "61810", "72013", "30431", "22461", "19512", "13375", "55307", "30625", "83849", "68908", "26689", "96451", "38193", "46820", "88885", "84935", "69035", "83144", "47537", "56616", "94983", "48033", "69952", "25486", "61547", "27385", "61860", "58048", "56910", "16807", "17871", "35258", "31387", "35458", "35576"};

    /**
     * Store profit in a quarter, once for each zip code, among some listed ones that have addresses and more than
     * ten preferred customers, that shares the store zip's first two digits. Zips are cut to five digits on the host.
     */
    public static PlanNode q8() {
        Expr[] listed = java.util.Arrays.stream(Q8_ZIPS).map(Expr::str).toArray(Expr[]::new);
        PlanNode a = PlanNode.scan("customer_address").aggregate(List.of("ca_zip"), Agg.count("n"))
                .project(PlanNode.as("zip", substr(col("ca_zip"), 1, 5)))
                .filter(in(col("zip"), listed));
        PlanNode b = PlanNode.scan("customer").filter(eq(col("c_preferred_cust_flag"), str("Y")))
                .join(PlanNode.scan("customer_address"), "c_current_addr_sk", "ca_address_sk")
                .aggregate(List.of("ca_zip"), Agg.count("cnt"))
                .filter(gt(col("cnt"), lit(10)))
                .project(PlanNode.as("zip2", substr(col("ca_zip"), 1, 5)));
        PlanNode prefixes = a.semiJoin(b, List.of("zip"), List.of("zip2"))
                .aggregate(List.of("zip"), Agg.count("n"))
                .project(PlanNode.as("p2", substr(col("zip"), 1, 2)))
                .aggregate(List.of("p2"), Agg.count("m"));
        return PlanNode.scan("store_sales")
                .semiJoin(PlanNode.scan("date_dim").filter(and(eq(col("d_qoy"), lit(2)), eq(col("d_year"), lit(1998)))), "ss_sold_date_sk", "d_date_sk")
                .aggregate(List.of("ss_store_sk"), Agg.sum("profit", col("ss_net_profit")))
                .join(PlanNode.scan("store"), "ss_store_sk", "s_store_sk")
                .project(PlanNode.as("s_store_name", col("s_store_name")), PlanNode.as("p", substr(col("s_zip"), 1, 2)), PlanNode.as("profit", col("profit")))
                .join(prefixes, List.of("p"), List.of("p2"))
                .aggregate(List.of("s_store_name"), Agg.sum("sum(ss_net_profit)", mul(col("profit"), col("m"))))
                .orderBy("s_store_name")
                .limit(100);
    }

    /**
     * Item and warehouse pairs whose inventory varies by more than its mean in January 2001, with February's
     * figures. The standard deviation comes from the device's count, sum and sum of squares.
     */
    public static PlanNode q39() {
        Expr n = col("n");
        Expr mean = div(col("s"), n);
        Expr stdev = mul(sqrt(div(sub(col("ss"), div(mul(col("s"), col("s")), n)), sub(n, lit(1)))), dec("1.000"));
        PlanNode inv = PlanNode.scan("inventory")
                .join(PlanNode.scan("date_dim").filter(and(eq(col("d_year"), lit(2001)), in(col("d_moy"), lit(1), lit(2)))), "inv_date_sk", "d_date_sk")
                .semiJoin(PlanNode.scan("warehouse"), "inv_warehouse_sk", "w_warehouse_sk")
                .semiJoin(PlanNode.scan("item"), "inv_item_sk", "i_item_sk")
                .aggregate(List.of("inv_warehouse_sk", "inv_item_sk", "d_moy"), Agg.count("n", col("inv_quantity_on_hand")), Agg.sum("s", col("inv_quantity_on_hand")),
                        Agg.sum("ss", mul(col("inv_quantity_on_hand"), col("inv_quantity_on_hand"))))
                .project(PlanNode.as("w", col("inv_warehouse_sk")), PlanNode.as("i", col("inv_item_sk")), PlanNode.as("moy", col("d_moy")),
                        PlanNode.as("mean", mean), PlanNode.as("stdev", stdev))
                .project(PlanNode.as("w", col("w")), PlanNode.as("i", col("i")), PlanNode.as("moy", col("moy")), PlanNode.as("mean", col("mean")),
                        PlanNode.as("cov", when(eq(col("mean"), lit(0)), nullValue(), div(col("stdev"), col("mean")))))
                .filter(gt(when(eq(col("mean"), lit(0)), lit(0), col("cov")), lit(1)));
        PlanNode inv1 = inv.filter(eq(col("moy"), lit(1)))
                .project(PlanNode.as("wsk1", col("w")), PlanNode.as("isk1", col("i")), PlanNode.as("dmoy1", col("moy")), PlanNode.as("mean1", col("mean")),
                        PlanNode.as("cov1", col("cov")));
        PlanNode inv2 = inv.filter(eq(col("moy"), lit(2)))
                .project(PlanNode.as("w_warehouse_sk", col("w")), PlanNode.as("i_item_sk", col("i")), PlanNode.as("d_moy", col("moy")), PlanNode.as("mean", col("mean")),
                        PlanNode.as("cov", col("cov")));
        return inv1.join(inv2, List.of("isk1", "wsk1"), List.of("i_item_sk", "w_warehouse_sk"))
                .orderBy("wsk1 nulls first", "isk1 nulls first", "dmoy1 nulls first", "mean1 nulls first", "cov1 nulls first", "d_moy nulls first",
                        "mean nulls first", "cov nulls first");
    }

    /** Product names of some manufacturers that make an item of some colours, units and sizes. */
    public static PlanNode q41() {
        String[][] w = {{"Women", "powder", "khaki", "Ounce", "Oz", "medium", "extra large"}, {"Women", "brown", "honeydew", "Bunch", "Ton", "N/A", "small"},
                {"Men", "floral", "deep", "N/A", "Dozen", "petite", "petite"}, {"Men", "light", "cornflower", "Box", "Pound", "medium", "extra large"},
                {"Women", "midnight", "snow", "Pallet", "Gross", "medium", "extra large"}, {"Women", "cyan", "papaya", "Cup", "Dram", "N/A", "small"},
                {"Men", "orange", "frosted", "Each", "Tbl", "petite", "petite"}, {"Men", "forest", "ghost", "Lb", "Bundle", "medium", "extra large"}};
        Expr any = null;
        for (String[] c : w) {
            Expr one = and(eq(col("i_category"), str(c[0])), or(eq(col("i_color"), str(c[1])), eq(col("i_color"), str(c[2]))),
                    or(eq(col("i_units"), str(c[3])), eq(col("i_units"), str(c[4]))), or(eq(col("i_size"), str(c[5])), eq(col("i_size"), str(c[6]))));
            any = any == null ? one : or(any, one);
        }
        return PlanNode.scan("item")
                .filter(between(col("i_manufact_id"), lit(738), lit(778)))
                .semiJoin(PlanNode.scan("item").filter(any).derive("made_by", col("i_manufact")), "i_manufact", "made_by")
                .aggregate(List.of("i_product_name"), Agg.count("n"))
                .orderBy("i_product_name")
                .limit(100)
                .select("i_product_name");
    }

    /** Web sales in a quarter per zip and city, for some zips or some items. */
    public static PlanNode q45() {
        Expr zips = in(substr(col("ca_zip"), 1, 5), str("85669"), str("86197"), str("88274"), str("83405"), str("86475"), str("85392"), str("85460"), str("80348"),
                str("81792"));
        PlanNode ids = PlanNode.scan("item").filter(in(col("i_item_sk"), lit(2), lit(3), lit(5), lit(7), lit(11), lit(13), lit(17), lit(19), lit(23), lit(29)))
                .aggregate(List.of("i_item_id"), Agg.count("hit")).project(PlanNode.as("listed_id", col("i_item_id")), PlanNode.as("hit", col("hit")));
        return PlanNode.scan("web_sales")
                .semiJoin(PlanNode.scan("date_dim").filter(and(eq(col("d_qoy"), lit(2)), eq(col("d_year"), lit(2001)))), "ws_sold_date_sk", "d_date_sk")
                .join(PlanNode.scan("customer").join(PlanNode.scan("customer_address"), "c_current_addr_sk", "ca_address_sk"), "ws_bill_customer_sk", "c_customer_sk")
                .semiJoin(PlanNode.scan("item"), "ws_item_sk", "i_item_sk")
                .aggregate(List.of("ca_zip", "ca_city", "ws_item_sk"), Agg.sum("s", col("ws_sales_price")))
                .join(PlanNode.scan("item"), "ws_item_sk", "i_item_sk")
                .leftJoin(ids, List.of("i_item_id"), List.of("listed_id"))
                .filter(or(zips, isNotNull(col("hit"))))
                .aggregate(List.of("ca_zip", "ca_city"), Agg.sum("sum(ws_sales_price)", col("s")))
                .orderBy("ca_zip", "ca_city")
                .limit(100);
    }

    /** Item revenue in the week of 2000-01-03, for items whose three channels' revenues are within a tenth of each other. */
    public static PlanNode q58() {
        PlanNode week = PlanNode.scan("date_dim")
                .semiJoin(PlanNode.scan("date_dim").filter(eq(col("d_date"), date("2000-01-03"))).derive("wk", col("d_week_seq")), "d_week_seq", "wk");
        PlanNode ss = itemTotals("store_sales", "ss_", "ss_sold_date_sk", "ss_ext_sales_price", week, "item_id", "ss_item_rev");
        PlanNode cs = itemTotals("catalog_sales", "cs_", "cs_sold_date_sk", "cs_ext_sales_price", week, "cs_id", "cs_item_rev");
        PlanNode ws = itemTotals("web_sales", "ws_", "ws_sold_date_sk", "ws_ext_sales_price", week, "ws_id", "ws_item_rev");
        Expr s = col("ss_item_rev");
        Expr c = col("cs_item_rev");
        Expr w = col("ws_item_rev");
        Expr avg = div(add(add(s, c), w), lit(3));
        return ss.join(cs, List.of("item_id"), List.of("cs_id")).join(ws, List.of("item_id"), List.of("ws_id"))
                .filter(and(within(s, c), within(s, w), within(c, s), within(c, w), within(w, s), within(w, c)))
                .project(PlanNode.as("item_id", col("item_id")), PlanNode.as("ss_item_rev", s), PlanNode.as("ss_dev", mul(div(s, avg), lit(100))),
                        PlanNode.as("cs_item_rev", c), PlanNode.as("cs_dev", mul(div(c, avg), lit(100))), PlanNode.as("ws_item_rev", w),
                        PlanNode.as("ws_dev", mul(div(w, avg), lit(100))), PlanNode.as("average", avg))
                .orderBy("item_id nulls first", "ss_item_rev nulls first")
                .limit(100);
    }

    /** {@code a BETWEEN 0.9 * b AND 1.1 * b}. */
    private static Expr within(Expr a, Expr b) {
        return between(a, mul(dec("0.9"), b), mul(dec("1.1"), b));
    }

    /** Column {@code value} summed per item id over the days of {@code days}, as columns {@code id} and {@code total}. */
    private static PlanNode itemTotals(String table, String p, String dateKey, String value, PlanNode days, String id, String total) {
        return PlanNode.scan(table)
                .semiJoin(days, dateKey, "d_date_sk")
                .join(PlanNode.scan("item"), p + "item_sk", "i_item_sk")
                .aggregate(List.of("i_item_id"), Agg.sum(total, col(value)))
                .project(PlanNode.as(id, col("i_item_id")), PlanNode.as(total, col(total)));
    }

    /** Returned quantities per item in three weeks of 2000 over three channels, with each channel's share. */
    public static PlanNode q83() {
        PlanNode weeks = PlanNode.scan("date_dim")
                .semiJoin(PlanNode.scan("date_dim").filter(in(col("d_date"), date("2000-06-30"), date("2000-09-27"), date("2000-11-17"))).derive("wk", col("d_week_seq")),
                        "d_week_seq", "wk");
        PlanNode sr = itemTotals("store_returns", "sr_", "sr_returned_date_sk", "sr_return_quantity", weeks, "item_id", "sr_item_qty");
        PlanNode cr = itemTotals("catalog_returns", "cr_", "cr_returned_date_sk", "cr_return_quantity", weeks, "cr_id", "cr_item_qty");
        PlanNode wr = itemTotals("web_returns", "wr_", "wr_returned_date_sk", "wr_return_quantity", weeks, "wr_id", "wr_item_qty");
        Expr s = col("sr_item_qty");
        Expr c = col("cr_item_qty");
        Expr w = col("wr_item_qty");
        Expr all = add(add(s, c), w);
        return sr.join(cr, List.of("item_id"), List.of("cr_id")).join(wr, List.of("item_id"), List.of("wr_id"))
                .project(PlanNode.as("item_id", col("item_id")), PlanNode.as("sr_item_qty", s), PlanNode.as("sr_dev", share(s, all)), PlanNode.as("cr_item_qty", c),
                        PlanNode.as("cr_dev", share(c, all)), PlanNode.as("wr_item_qty", w), PlanNode.as("wr_dev", share(w, all)),
                        PlanNode.as("average", div(all, dec("3.0"))))
                .orderBy("item_id nulls first", "sr_item_qty nulls first")
                .limit(100);
    }

    /** {@code (part * 1.0000) / all / 3.0000 * 100}. */
    private static Expr share(Expr part, Expr all) {
        return mul(div(div(mul(part, dec("1.0000")), all), dec("3.0000")), lit(100));
    }

    /** Counties whose web sales grew faster than store sales from the first to the second and second to the third quarter of 2000. */
    public static PlanNode q31() {
        PlanNode ss = quarters("store_sales", "ss_sold_date_sk", "ss_addr_sk", "ss_ext_sales_price", "s");
        PlanNode ws = quarters("web_sales", "ws_sold_date_sk", "ws_bill_addr_sk", "ws_ext_sales_price", "w")
                .project(PlanNode.as("w_county", col("ca_county")), PlanNode.as("w1", col("w1")), PlanNode.as("w2", col("w2")), PlanNode.as("w3", col("w3")));
        Expr web12 = div(mul(col("w2"), dec("1.0000")), col("w1"));
        Expr store12 = div(mul(col("s2"), dec("1.0000")), col("s1"));
        Expr web23 = div(mul(col("w3"), dec("1.0000")), col("w2"));
        Expr store23 = div(mul(col("s3"), dec("1.0000")), col("s2"));
        return ss.join(ws, List.of("ca_county"), List.of("w_county"))
                .filter(and(gt(when(gt(col("w1"), lit(0)), web12, nullValue()), when(gt(col("s1"), lit(0)), store12, nullValue())),
                        gt(when(gt(col("w2"), lit(0)), web23, nullValue()), when(gt(col("s2"), lit(0)), store23, nullValue()))))
                .project(PlanNode.as("ca_county", col("ca_county")), PlanNode.as("d_year", lit(2000)), PlanNode.as("web_q1_q2_increase", web12),
                        PlanNode.as("store_q1_q2_increase", store12), PlanNode.as("web_q2_q3_increase", web23), PlanNode.as("store_q2_q3_increase", store23))
                .orderBy("ca_county");
    }

    /**
     * A channel's sales in each of the first three quarters of 2000 per county ({@code p}1 .. {@code p}3), for
     * counties with sales rows in all three.
     */
    private static PlanNode quarters(String table, String dateKey, String addrKey, String value, String p) {
        Agg[] aggs = new Agg[6];
        for (int q = 1; q <= 3; q++) {
            aggs[q - 1] = Agg.sum(p + q, when(eq(col("d_qoy"), lit(q)), col("v"), nullValue()));
            aggs[q + 2] = Agg.sum("n" + q, when(eq(col("d_qoy"), lit(q)), col("n"), lit(0)));
        }
        return PlanNode.scan(table)
                .join(PlanNode.scan("date_dim").filter(and(eq(col("d_year"), lit(2000)), le(col("d_qoy"), lit(3)))), dateKey, "d_date_sk")
                .join(PlanNode.scan("customer_address"), addrKey, "ca_address_sk")
                .aggregate(List.of("ca_county", "d_qoy"), Agg.sum("v", col(value)), Agg.count("n"))
                .filter(isNotNull(col("ca_county")))
                .aggregate(List.of("ca_county"), aggs)
                .filter(and(gt(col("n1"), lit(0)), gt(col("n2"), lit(0)), gt(col("n3"), lit(0))));
    }

    /** Monthly store sales in 1999 per brand and store deviating from their yearly average, with the months before and after. */
    public static PlanNode q47() {
        return neighbours("store_sales", "ss_", "ss_store_sk", "store", "s_store_sk", List.of("i_category", "i_brand", "s_store_name", "s_company_name"), "");
    }

    /** As {@link #q47}, for catalog sales per call center. */
    public static PlanNode q57() {
        return neighbours("catalog_sales", "cs_", "cs_call_center_sk", "call_center", "cc_call_center_sk", List.of("i_category", "i_brand", "cc_name"), " nulls first");
    }

    /**
     * Monthly sales per {@code keys} around 1999 (a device aggregate), with the average of the year (a window)
     * and each month's rank; the months of 1999 that deviate by more than a tenth join the months ranked just
     * before and after.
     */
    private static PlanNode neighbours(String table, String p, String outletKey, String outlet, String outletSk, List<String> keys, String nulls) {
        List<String> group = new java.util.ArrayList<>(keys);
        group.add("d_year");
        group.add("d_moy");
        List<String> partition = new java.util.ArrayList<>(keys);
        partition.add("d_year");
        PlanNode v1 = PlanNode.scan(table)
                .join(PlanNode.scan("date_dim").filter(or(eq(col("d_year"), lit(1999)), and(eq(col("d_year"), lit(1998)), eq(col("d_moy"), lit(12))),
                        and(eq(col("d_year"), lit(2000)), eq(col("d_moy"), lit(1))))), p + "sold_date_sk", "d_date_sk")
                .join(PlanNode.scan("item"), p + "item_sk", "i_item_sk")
                .join(PlanNode.scan(outlet), outletKey, outletSk)
                .aggregate(group, Agg.sum("sum_sales", col(p + "sales_price")))
                .window("avg_monthly_sales", "avg", col("sum_sales"), partition, List.of())
                .window("rn", "rank", null, keys, List.of("d_year", "d_moy"));
        List<String> keyed = new java.util.ArrayList<>(keys);
        keyed.add("rn");
        List<String> lagKeys = new java.util.ArrayList<>();
        List<String> leadKeys = new java.util.ArrayList<>();
        List<PlanNode.Out> lag = new java.util.ArrayList<>();
        List<PlanNode.Out> lead = new java.util.ArrayList<>();
        for (String k : keys) {
            lagKeys.add("lag_" + k);
            leadKeys.add("lead_" + k);
            lag.add(PlanNode.as("lag_" + k, col(k)));
            lead.add(PlanNode.as("lead_" + k, col(k)));
        }
        lagKeys.add("lag_rn");
        leadKeys.add("lead_rn");
        lag.add(PlanNode.as("lag_rn", add(col("rn"), lit(1))));
        lag.add(PlanNode.as("psum", col("sum_sales")));
        lead.add(PlanNode.as("lead_rn", sub(col("rn"), lit(1))));
        lead.add(PlanNode.as("nsum", col("sum_sales")));
        Expr avg = col("avg_monthly_sales");
        List<String> out = new java.util.ArrayList<>(group);
        out.addAll(List.of("avg_monthly_sales", "sum_sales", "psum", "nsum"));
        List<PlanNode.Out> outs = new java.util.ArrayList<>();
        out.forEach(c -> outs.add(PlanNode.as(c, col(c))));
        outs.add(PlanNode.as("deviation", sub(col("sum_sales"), avg)));
        List<String> order = new java.util.ArrayList<>(List.of("deviation" + nulls));
        order.addAll(out);
        return v1.filter(and(eq(col("d_year"), lit(1999)), gt(avg, lit(0)), gt(div(abs(sub(col("sum_sales"), avg)), avg), dec("0.1"))))
                .join(v1.project(lag.toArray(PlanNode.Out[]::new)), keyed, lagKeys)
                .join(v1.project(lead.toArray(PlanNode.Out[]::new)), keyed, leadKeys)
                .project(outs.toArray(PlanNode.Out[]::new))
                .orderBy(order.toArray(String[]::new))
                .limit(100)
                .select(out.toArray(String[]::new));
    }

    /**
     * A channel's totals ({@code value}) per customer in 2001 and 2002, as columns {@code p}1 and {@code p}2 by
     * customer {@code p}_sk: per customer and year on the device, side by side on the host.
     */
    private static PlanNode yearTotals(String table, String p, String customer, Expr value, String name) {
        return PlanNode.scan(table)
                .join(PlanNode.scan("date_dim").filter(in(col("d_year"), lit(2001), lit(2002))), p + "sold_date_sk", "d_date_sk")
                .filter(isNotNull(col(customer)))
                .aggregate(List.of(customer, "d_year"), Agg.sum("t", value))
                .aggregate(List.of(customer), Agg.sum(name + "1", when(eq(col("d_year"), lit(2001)), col("t"), nullValue())),
                        Agg.sum(name + "2", when(eq(col("d_year"), lit(2002)), col("t"), nullValue())))
                .project(PlanNode.as(name + "_sk", col(customer)), PlanNode.as(name + "1", col(name + "1")), PlanNode.as(name + "2", col(name + "2")));
    }

    /** {@code CASE WHEN a1 > 0 THEN a2 * scale / a1 ELSE otherwise END}. */
    private static Expr growth(String a, Expr scale, Expr otherwise) {
        return when(gt(col(a + "1"), lit(0)), div(scale == null ? col(a + "2") : mul(col(a + "2"), scale), col(a + "1")), otherwise);
    }

    /** Customers whose web spending grew faster than their store spending from 2001 to 2002. */
    public static PlanNode q11() {
        return yearTotals("store_sales", "ss_", "ss_customer_sk", sub(col("ss_ext_list_price"), col("ss_ext_discount_amt")), "s")
                .join(yearTotals("web_sales", "ws_", "ws_bill_customer_sk", sub(col("ws_ext_list_price"), col("ws_ext_discount_amt")), "w"), List.of("s_sk"), List.of("w_sk"))
                .filter(and(gt(col("s1"), lit(0)), gt(col("w1"), lit(0)), gt(growth("w", dec("1.0000"), dec("0.0")), growth("s", dec("1.0000"), dec("0.0")))))
                .join(PlanNode.scan("customer"), "s_sk", "c_customer_sk")
                .project(PlanNode.as("customer_id", col("c_customer_id")), PlanNode.as("customer_first_name", col("c_first_name")),
                        PlanNode.as("customer_last_name", col("c_last_name")), PlanNode.as("customer_preferred_cust_flag", col("c_preferred_cust_flag")))
                .orderBy("customer_id nulls first", "customer_first_name nulls first", "customer_last_name nulls first", "customer_preferred_cust_flag nulls first")
                .limit(100);
    }

    /** As {@link #q11}, on net paid, with names only. */
    public static PlanNode q74() {
        return yearTotals("store_sales", "ss_", "ss_customer_sk", col("ss_net_paid"), "s")
                .join(yearTotals("web_sales", "ws_", "ws_bill_customer_sk", col("ws_net_paid"), "w"), List.of("s_sk"), List.of("w_sk"))
                .filter(and(gt(col("s1"), lit(0)), gt(col("w1"), lit(0)), gt(growth("w", null, nullValue()), growth("s", null, nullValue()))))
                .join(PlanNode.scan("customer"), "s_sk", "c_customer_sk")
                .project(PlanNode.as("customer_id", col("c_customer_id")), PlanNode.as("customer_first_name", col("c_first_name")),
                        PlanNode.as("customer_last_name", col("c_last_name")))
                .orderBy("customer_id nulls first")
                .limit(100);
    }

    /** Customers whose catalog spending grew faster than both their store and web spending from 2001 to 2002. */
    public static PlanNode q4() {
        return yearTotals("store_sales", "ss_", "ss_customer_sk", net("ss_"), "s")
                .join(yearTotals("catalog_sales", "cs_", "cs_bill_customer_sk", net("cs_"), "c"), List.of("s_sk"), List.of("c_sk"))
                .join(yearTotals("web_sales", "ws_", "ws_bill_customer_sk", net("ws_"), "w"), List.of("s_sk"), List.of("w_sk"))
                .filter(and(gt(col("s1"), lit(0)), gt(col("c1"), lit(0)), gt(col("w1"), lit(0)), gt(growth("c", null, nullValue()), growth("s", null, nullValue())),
                        gt(growth("c", null, nullValue()), growth("w", null, nullValue()))))
                .join(PlanNode.scan("customer"), "s_sk", "c_customer_sk")
                .project(PlanNode.as("customer_id", col("c_customer_id")), PlanNode.as("customer_first_name", col("c_first_name")),
                        PlanNode.as("customer_last_name", col("c_last_name")), PlanNode.as("customer_preferred_cust_flag", col("c_preferred_cust_flag")))
                .orderBy("customer_id nulls first", "customer_first_name nulls first", "customer_last_name nulls first", "customer_preferred_cust_flag nulls first")
                .limit(100);
    }

    /**
     * {@code (list - wholesale - discount) + sales} of a channel's sales: the query halves it, which changes no
     * sign or ratio it compares, so the plan leaves the halving out.
     */
    private static Expr net(String p) {
        return add(sub(sub(col(p + "ext_list_price"), col(p + "ext_wholesale_cost")), col(p + "ext_discount_amt")), col(p + "ext_sales_price"));
    }

    /** The customers (column {@code k}) with a sale in {@code table} on the days of {@code days}, a device aggregate. */
    private static PlanNode buyers(String table, String dateKey, String customer, PlanNode days) {
        return PlanNode.scan(table).semiJoin(days, dateKey, "d_date_sk").aggregate(List.of(customer), Agg.count("n")).project(PlanNode.as("k", col(customer)));
    }

    /**
     * Customers of {@code addresses} (any address if null) with a store purchase on {@code days} (a semi join on the device), as
     * customer, demographics and address keys; with a web or catalog purchase too if {@code online}, else with
     * neither (joins on the host).
     */
    private static PlanNode shoppers(Expr addresses, PlanNode days, boolean online) {
        PlanNode c = PlanNode.scan("customer")
                .semiJoin(addresses == null ? PlanNode.scan("customer_address") : PlanNode.scan("customer_address").filter(addresses), "c_current_addr_sk", "ca_address_sk")
                .semiJoin(PlanNode.scan("store_sales").semiJoin(days, "ss_sold_date_sk", "d_date_sk").aggregate(List.of("ss_customer_sk"), Agg.count("n")),
                        "c_customer_sk", "ss_customer_sk")
                .aggregate(List.of("c_customer_sk", "c_current_cdemo_sk", "c_current_addr_sk"), Agg.count("n"));
        PlanNode web = buyers("web_sales", "ws_sold_date_sk", "ws_bill_customer_sk", days);
        PlanNode catalog = buyers("catalog_sales", "cs_sold_date_sk", "cs_ship_customer_sk", days);
        List<String> k = List.of("c_customer_sk");
        List<String> b = List.of("k");
        PlanNode chosen = online ? c.semiJoin(PlanNode.unionAll(web, catalog), k, b) : c.antiJoin(web, k, b).antiJoin(catalog, k, b);
        return chosen.join(PlanNode.scan("customer_demographics"), "c_current_cdemo_sk", "cd_demo_sk");
    }

    /** Demographics of customers in five counties who bought in stores and online in early 2002. */
    public static PlanNode q10() {
        PlanNode days = PlanNode.scan("date_dim").filter(and(eq(col("d_year"), lit(2002)), between(col("d_moy"), lit(1), lit(4))));
        List<String> keys = List.of("cd_gender", "cd_marital_status", "cd_education_status", "cd_purchase_estimate", "cd_credit_rating", "cd_dep_count",
                "cd_dep_employed_count", "cd_dep_college_count");
        return shoppers(in(col("ca_county"), str("Rush County"), str("Toole County"), str("Jefferson County"), str("Dona Ana County"), str("La Porte County")), days, true)
                .aggregate(keys, Agg.count("cnt"))
                .orderBy(keys.toArray(String[]::new))
                .limit(100)
                .project(PlanNode.as("cd_gender", col("cd_gender")), PlanNode.as("cd_marital_status", col("cd_marital_status")),
                        PlanNode.as("cd_education_status", col("cd_education_status")), PlanNode.as("cnt1", col("cnt")),
                        PlanNode.as("cd_purchase_estimate", col("cd_purchase_estimate")), PlanNode.as("cnt2", col("cnt")),
                        PlanNode.as("cd_credit_rating", col("cd_credit_rating")), PlanNode.as("cnt3", col("cnt")), PlanNode.as("cd_dep_count", col("cd_dep_count")),
                        PlanNode.as("cnt4", col("cnt")), PlanNode.as("cd_dep_employed_count", col("cd_dep_employed_count")), PlanNode.as("cnt5", col("cnt")),
                        PlanNode.as("cd_dep_college_count", col("cd_dep_college_count")), PlanNode.as("cnt6", col("cnt")));
    }

    /** Demographics of customers in three states who bought in stores but not online in spring 2001. */
    public static PlanNode q69() {
        PlanNode days = PlanNode.scan("date_dim").filter(and(eq(col("d_year"), lit(2001)), between(col("d_moy"), lit(4), lit(6))));
        List<String> keys = List.of("cd_gender", "cd_marital_status", "cd_education_status", "cd_purchase_estimate", "cd_credit_rating");
        return shoppers(in(col("ca_state"), str("KY"), str("GA"), str("NM")), days, false)
                .aggregate(keys, Agg.count("cnt"))
                .orderBy(keys.toArray(String[]::new))
                .limit(100)
                .project(PlanNode.as("cd_gender", col("cd_gender")), PlanNode.as("cd_marital_status", col("cd_marital_status")),
                        PlanNode.as("cd_education_status", col("cd_education_status")), PlanNode.as("cnt1", col("cnt")),
                        PlanNode.as("cd_purchase_estimate", col("cd_purchase_estimate")), PlanNode.as("cnt2", col("cnt")),
                        PlanNode.as("cd_credit_rating", col("cd_credit_rating")), PlanNode.as("cnt3", col("cnt")));
    }

    /** Dependants of customers who bought in stores and online in 2002, per state and demographics. */
    public static PlanNode q35() {
        PlanNode days = PlanNode.scan("date_dim").filter(and(eq(col("d_year"), lit(2002)), lt(col("d_qoy"), lit(4))));
        List<String> keys = List.of("ca_state", "cd_gender", "cd_marital_status", "cd_dep_count", "cd_dep_employed_count", "cd_dep_college_count");
        String[] d = {"cd_dep_count", "cd_dep_employed_count", "cd_dep_college_count"};
        List<Agg> aggs = new java.util.ArrayList<>(List.of(Agg.count("cnt")));
        for (int i = 0; i < 3; i++) {
            aggs.add(Agg.min("min" + i, col(d[i])));
            aggs.add(Agg.max("max" + i, col(d[i])));
            aggs.add(Agg.avg("avg" + i, col(d[i])));
        }
        List<PlanNode.Out> outs = new java.util.ArrayList<>(List.of(PlanNode.as("ca_state", col("ca_state")), PlanNode.as("cd_gender", col("cd_gender")),
                PlanNode.as("cd_marital_status", col("cd_marital_status"))));
        for (int i = 0; i < 3; i++) {
            boolean named = i < 2;
            outs.add(PlanNode.as(d[i], col(d[i])));
            outs.add(PlanNode.as("cnt" + (i + 1), col("cnt")));
            outs.add(PlanNode.as(named ? "min" + (i + 1) : "min(" + d[i] + ")", col("min" + i)));
            outs.add(PlanNode.as(named ? "max" + (i + 1) : "max(" + d[i] + ")", col("max" + i)));
            outs.add(PlanNode.as(named ? "avg" + (i + 1) : "avg(" + d[i] + ")", col("avg" + i)));
        }
        return shoppers(null, days, true)
                .join(PlanNode.scan("customer_address"), "c_current_addr_sk", "ca_address_sk")
                .aggregate(keys, aggs.toArray(Agg[]::new))
                .orderBy(keys.stream().map(c -> c + " nulls first").toArray(String[]::new))
                .limit(100)
                .project(outs.toArray(PlanNode.Out[]::new));
    }

    /** Catalog orders shipped to Georgia from one county's call centers, from several warehouses, never returned. */
    public static PlanNode q16() {
        PlanNode shipped = shipments("catalog_sales", "cs_", "2002-02-01", "2002-04-02", "GA", "cs_call_center_sk",
                PlanNode.scan("call_center").filter(eq(col("cc_county"), str("Williamson County"))), "cc_call_center_sk");
        return orderTotals(shipped.filter(isNotNull(col("cs_warehouse_sk")))
                .semiJoin(severalWarehouses("catalog_sales", "cs_"), List.of("cs_order_number"), List.of("multi"))
                .antiJoin(returnedOrders("catalog_returns", "cr_order_number"), List.of("cs_order_number"), List.of("returned")), "cs_order_number");
    }

    /** As {@link #q16}, for web orders to Illinois from one company's sites. */
    public static PlanNode q94() {
        PlanNode shipped = shipments("web_sales", "ws_", "1999-02-01", "1999-04-02", "IL", "ws_web_site_sk",
                PlanNode.scan("web_site").filter(eq(col("web_company_name"), str("pri"))), "web_site_sk");
        return orderTotals(shipped.filter(isNotNull(col("ws_warehouse_sk")))
                .semiJoin(severalWarehouses("web_sales", "ws_"), List.of("ws_order_number"), List.of("multi"))
                .antiJoin(returnedOrders("web_returns", "wr_order_number"), List.of("ws_order_number"), List.of("returned")), "ws_order_number");
    }

    /** Web orders to Illinois from one company's sites, from several warehouses, and returned. */
    public static PlanNode q95() {
        PlanNode shipped = shipments("web_sales", "ws_", "1999-02-01", "1999-04-02", "IL", "ws_web_site_sk",
                PlanNode.scan("web_site").filter(eq(col("web_company_name"), str("pri"))), "web_site_sk");
        PlanNode multi = severalWarehouses("web_sales", "ws_");
        return orderTotals(shipped
                .semiJoin(multi, List.of("ws_order_number"), List.of("multi"))
                .semiJoin(returnedOrders("web_returns", "wr_order_number").semiJoin(multi, List.of("returned"), List.of("multi")), List.of("ws_order_number"),
                        List.of("returned")), "ws_order_number");
    }

    /**
     * A channel's sales shipped in a date range to a state through some outlets, summed per order and warehouse
     * on the device (ship cost and net profit).
     */
    private static PlanNode shipments(String table, String p, String from, String to, String state, String outletKey, PlanNode outlets, String outletSk) {
        return PlanNode.scan(table)
                .semiJoin(PlanNode.scan("date_dim").filter(between(col("d_date"), date(from), date(to))), p + "ship_date_sk", "d_date_sk")
                .semiJoin(PlanNode.scan("customer_address").filter(eq(col("ca_state"), str(state))), p + "ship_addr_sk", "ca_address_sk")
                .semiJoin(outlets, outletKey, outletSk)
                .aggregate(List.of(p + "order_number", p + "warehouse_sk"), Agg.sum("cost", col(p + "ext_ship_cost")), Agg.sum("profit", col(p + "net_profit")));
    }

    /** Orders (column {@code multi}) with rows from two or more warehouses. */
    private static PlanNode severalWarehouses(String table, String p) {
        return PlanNode.scan(table).filter(isNotNull(col(p + "warehouse_sk")))
                .aggregate(List.of(p + "order_number", p + "warehouse_sk"), Agg.count("n"))
                .aggregate(List.of(p + "order_number"), Agg.count("w"))
                .filter(gt(col("w"), lit(1)))
                .project(PlanNode.as("multi", col(p + "order_number")));
    }

    /** Orders (column {@code returned}) with a return. */
    private static PlanNode returnedOrders(String table, String order) {
        return PlanNode.scan(table).aggregate(List.of(order), Agg.count("n")).project(PlanNode.as("returned", col(order)));
    }

    /** The distinct orders of {@code rows}, their ship cost and net profit. */
    private static PlanNode orderTotals(PlanNode rows, String order) {
        return rows.aggregate(List.of(order), Agg.sum("cost", col("cost")), Agg.sum("profit", col("profit")))
                .aggregate(List.of(), Agg.count("order count"), Agg.sum("total shipping cost", col("cost")), Agg.sum("total net profit", col("profit")));
    }

    /** Items with the highest return ratios, by quantity and by amount, of large returns in December 2001, per channel. */
    public static PlanNode q49() {
        return PlanNode.unionAll(
                        returnRanks("web", "web_returns", "wr_", "wr_order_number", "wr_return_amt", "web_sales", "ws_", "ws_order_number"),
                        returnRanks("catalog", "catalog_returns", "cr_", "cr_order_number", "cr_return_amount", "catalog_sales", "cs_", "cs_order_number"),
                        returnRanks("store", "store_returns", "sr_", "sr_ticket_number", "sr_return_amt", "store_sales", "ss_", "ss_ticket_number"))
                .orderBy("channel nulls first", "return_rank nulls first", "currency_rank nulls first", "item nulls first")
                .limit(100);
    }

    /**
     * A channel's large returns joined to their profitable sales in December 2001, summed per item on the
     * device; ranked by return ratios on the host, the ten best by either.
     */
    private static PlanNode returnRanks(String channel, String returns, String rp, String rorder, String amount, String sales, String p, String order) {
        return PlanNode.scan(returns)
                .filter(gt(col(amount), lit(10000)))
                .join(PlanNode.scan(sales).filter(and(gt(col(p + "net_profit"), lit(1)), gt(col(p + "net_paid"), lit(0)), gt(col(p + "quantity"), lit(0)))),
                        List.of(rorder, rp + "item_sk"), List.of(order, p + "item_sk"))
                .semiJoin(PlanNode.scan("date_dim").filter(and(eq(col("d_year"), lit(2001)), eq(col("d_moy"), lit(12)))), p + "sold_date_sk", "d_date_sk")
                .aggregate(List.of(p + "item_sk"), Agg.sum("rq", coalesce(col(rp + "return_quantity"), lit(0))), Agg.sum("q", coalesce(col(p + "quantity"), lit(0))),
                        Agg.sum("ra", coalesce(col(amount), lit(0))), Agg.sum("pa", coalesce(col(p + "net_paid"), lit(0))))
                .project(PlanNode.as("item", col(p + "item_sk")), PlanNode.as("return_ratio", div(col("rq"), col("q"))),
                        PlanNode.as("currency_ratio", div(col("ra"), col("pa"))))
                .window("return_rank", "rank", null, List.of(), List.of("return_ratio"))
                .window("currency_rank", "rank", null, List.of(), List.of("currency_ratio"))
                .filter(or(le(col("return_rank"), lit(10)), le(col("currency_rank"), lit(10))))
                .project(PlanNode.as("channel", str(channel)), PlanNode.as("item", col("item")), PlanNode.as("return_ratio", col("return_ratio")),
                        PlanNode.as("return_rank", col("return_rank")), PlanNode.as("currency_rank", col("currency_rank")));
    }

    /**
     * Store revenue segments, in the three months after December 1998, of customers who bought maternity wear
     * online that December; each sale counted once per store in the customer's county and state.
     */
    public static PlanNode q54() {
        PlanNode december = PlanNode.scan("date_dim").filter(and(eq(col("d_year"), lit(1998)), eq(col("d_moy"), lit(12))));
        PlanNode maternity = PlanNode.scan("item").filter(and(eq(col("i_category"), str("Women")), eq(col("i_class"), str("maternity"))));
        PlanNode customers = PlanNode.unionAll(
                        PlanNode.scan("catalog_sales").semiJoin(december, "cs_sold_date_sk", "d_date_sk").semiJoin(maternity, "cs_item_sk", "i_item_sk")
                                .aggregate(List.of("cs_bill_customer_sk"), Agg.count("n")).project(PlanNode.as("k", col("cs_bill_customer_sk"))),
                        PlanNode.scan("web_sales").semiJoin(december, "ws_sold_date_sk", "d_date_sk").semiJoin(maternity, "ws_item_sk", "i_item_sk")
                                .aggregate(List.of("ws_bill_customer_sk"), Agg.count("n")).project(PlanNode.as("k", col("ws_bill_customer_sk"))))
                .aggregate(List.of("k"), Agg.count("n"))
                .join(PlanNode.scan("customer"), "k", "c_customer_sk");
        // The months after December 1998: d_month_seq * n between s + n and s + 3n, for the sum s and count n of
        // December's month numbers (all the same).
        PlanNode months = PlanNode.scan("date_dim")
                .crossJoin(december.aggregate(List.of(), Agg.sum("s", col("d_month_seq")), Agg.count("n")))
                .filter(between(mul(col("d_month_seq"), col("n")), add(col("s"), col("n")), add(col("s"), mul(lit(3), col("n")))));
        PlanNode stores = PlanNode.scan("store").aggregate(List.of("s_county", "s_state"), Agg.count("m"));
        return PlanNode.scan("store_sales")
                .semiJoin(months, "ss_sold_date_sk", "d_date_sk")
                .aggregate(List.of("ss_customer_sk"), Agg.sum("revenue", col("ss_ext_sales_price")))
                .join(customers.project(PlanNode.as("my_sk", col("k")), PlanNode.as("my_addr", col("c_current_addr_sk"))), List.of("ss_customer_sk"), List.of("my_sk"))
                .join(PlanNode.scan("customer_address"), "my_addr", "ca_address_sk")
                .join(stores, List.of("ca_county", "ca_state"), List.of("s_county", "s_state"))
                .aggregate(List.of("ss_customer_sk"), Agg.sum("revenue", mul(col("revenue"), col("m"))))
                .project(PlanNode.as("SEGMENT", round(div(col("revenue"), lit(50)), 0)))
                .aggregate(List.of("SEGMENT"), Agg.count("num_customers"))
                .project(PlanNode.as("SEGMENT", col("SEGMENT")), PlanNode.as("num_customers", col("num_customers")), PlanNode.as("segment_base", mul(col("SEGMENT"), lit(50))))
                .orderBy("SEGMENT nulls first", "num_customers nulls first", "segment_base")
                .limit(100);
    }

    private static final String[] MONTHS = {"jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"};

    /** Monthly web and catalog sales and net in 2001 through two carriers in an eight-hour window, per warehouse. */
    public static PlanNode q66() {
        List<String> w = List.of("w_warehouse_name", "w_warehouse_sq_ft", "w_city", "w_county", "w_state", "w_country");
        PlanNode both = PlanNode.unionAll(warehouseMonths("web_sales", "ws_", col("ws_ext_sales_price"), col("ws_net_paid")),
                warehouseMonths("catalog_sales", "cs_", col("cs_sales_price"), col("cs_net_paid_inc_tax")));
        List<Agg> aggs = new java.util.ArrayList<>();
        for (String m : MONTHS) {
            aggs.add(Agg.sum(m + "_sales", col(m + "_sales")));
        }
        for (String m : MONTHS) {
            aggs.add(Agg.sum(m + "_sales_per_sq_foot", div(col(m + "_sales"), col("w_warehouse_sq_ft"))));
        }
        for (String m : MONTHS) {
            aggs.add(Agg.sum(m + "_net", col(m + "_net")));
        }
        List<String> keys = new java.util.ArrayList<>(w);
        keys.add("ship_carriers");
        keys.add("year_");
        return both.aggregate(keys, aggs.toArray(Agg[]::new)).orderBy("w_warehouse_name nulls first").limit(100);
    }

    /** A channel's monthly sales and net (each times quantity) per warehouse, months side by side, with the warehouse's details. */
    private static PlanNode warehouseMonths(String table, String p, Expr sales, Expr net) {
        List<Agg> aggs = new java.util.ArrayList<>();
        for (int i = 0; i < 12; i++) {
            aggs.add(Agg.sum(MONTHS[i] + "_sales", when(eq(col("d_moy"), lit(i + 1)), col("s"), lit(0))));
        }
        for (int i = 0; i < 12; i++) {
            aggs.add(Agg.sum(MONTHS[i] + "_net", when(eq(col("d_moy"), lit(i + 1)), col("n"), lit(0))));
        }
        List<PlanNode.Out> outs = new java.util.ArrayList<>();
        for (String c : List.of("w_warehouse_name", "w_warehouse_sq_ft", "w_city", "w_county", "w_state", "w_country")) {
            outs.add(PlanNode.as(c, col(c)));
        }
        outs.add(PlanNode.as("ship_carriers", str("DHL,BARIAN")));
        outs.add(PlanNode.as("year_", lit(2001)));
        for (String m : MONTHS) {
            outs.add(PlanNode.as(m + "_sales", col(m + "_sales")));
        }
        for (String m : MONTHS) {
            outs.add(PlanNode.as(m + "_net", col(m + "_net")));
        }
        return PlanNode.scan(table)
                .join(PlanNode.scan("date_dim").filter(eq(col("d_year"), lit(2001))), p + "sold_date_sk", "d_date_sk")
                .semiJoin(PlanNode.scan("time_dim").filter(between(col("t_time"), lit(30838), lit(30838 + 28800))), p + "sold_time_sk", "t_time_sk")
                .semiJoin(PlanNode.scan("ship_mode").filter(in(col("sm_carrier"), str("DHL"), str("BARIAN"))), p + "ship_mode_sk", "sm_ship_mode_sk")
                .aggregate(List.of(p + "warehouse_sk", "d_moy"), Agg.sum("s", mul(sales, col(p + "quantity"))), Agg.sum("n", mul(net, col(p + "quantity"))))
                .aggregate(List.of(p + "warehouse_sk"), aggs.toArray(Agg[]::new))
                .join(PlanNode.scan("warehouse"), p + "warehouse_sk", "w_warehouse_sk")
                .project(outs.toArray(PlanNode.Out[]::new));
    }

    /** Average quantity, refund and fee of web returns in 2000 per reason, for some demographics, prices, states and profits. */
    public static PlanNode q85() {
        String[][] people = {{"M", "Advanced Degree", "100.00", "150.00"}, {"S", "College", "50.00", "100.00"}, {"W", "2 yr Degree", "150.00", "200.00"}};
        Expr who = null;
        for (String[] c : people) {
            Expr one = and(eq(col("cd_marital_status"), str(c[0])), eq(col("cd2_marital_status"), str(c[0])), eq(col("cd_education_status"), str(c[1])),
                    eq(col("cd2_education_status"), str(c[1])), between(col("ws_sales_price"), dec(c[2]), dec(c[3])));
            who = who == null ? one : or(who, one);
        }
        Expr where = or(and(in(col("ca_state"), str("IN"), str("OH"), str("NJ")), between(col("ws_net_profit"), lit(100), lit(200))),
                and(in(col("ca_state"), str("WI"), str("CT"), str("KY")), between(col("ws_net_profit"), lit(150), lit(300))),
                and(in(col("ca_state"), str("LA"), str("IA"), str("AR")), between(col("ws_net_profit"), lit(50), lit(250))));
        return PlanNode.scan("web_returns")
                .join(PlanNode.scan("web_sales"), List.of("wr_order_number", "wr_item_sk"), List.of("ws_order_number", "ws_item_sk"))
                .semiJoin(PlanNode.scan("date_dim").filter(eq(col("d_year"), lit(2000))), "ws_sold_date_sk", "d_date_sk")
                .semiJoin(PlanNode.scan("web_page"), "ws_web_page_sk", "wp_web_page_sk")
                .join(PlanNode.scan("customer_demographics"), "wr_refunded_cdemo_sk", "cd_demo_sk")
                .join(PlanNode.scan("customer_demographics").derive("cd2_sk", col("cd_demo_sk")).derive("cd2_marital_status", col("cd_marital_status"))
                        .derive("cd2_education_status", col("cd_education_status")), "wr_returning_cdemo_sk", "cd2_sk")
                .join(PlanNode.scan("customer_address").filter(eq(col("ca_country"), str("United States"))), "wr_refunded_addr_sk", "ca_address_sk")
                .semiJoin(PlanNode.scan("reason"), "wr_reason_sk", "r_reason_sk")
                .filter(and(who, where))
                .aggregate(List.of("wr_reason_sk"), Agg.sum("q", col("ws_quantity")), Agg.count("qn", col("ws_quantity")), Agg.sum("c", col("wr_refunded_cash")),
                        Agg.count("cn", col("wr_refunded_cash")), Agg.sum("f", col("wr_fee")), Agg.count("fn", col("wr_fee")))
                .join(PlanNode.scan("reason"), "wr_reason_sk", "r_reason_sk")
                .aggregate(List.of("r_reason_desc"), Agg.sum("q", col("q")), Agg.sum("qn", col("qn")), Agg.sum("c", col("c")), Agg.sum("cn", col("cn")),
                        Agg.sum("f", col("f")), Agg.sum("fn", col("fn")))
                .project(PlanNode.as("reason", substr(col("r_reason_desc"), 1, 20)), PlanNode.as("avg1", div(col("q"), col("qn"))),
                        PlanNode.as("avg2", div(col("c"), col("cn"))), PlanNode.as("avg(wr_fee)", div(col("f"), col("fn"))))
                .orderBy("reason", "avg1", "avg2", "avg(wr_fee)")
                .limit(100);
    }

    /**
     * Catalog orders in 1999 for some demographics, shipped more than five days after the sale, whose quantity
     * exceeded a warehouse's stock of the item that week. The sales (per item, week and quantity) and the stock
     * (per item, week and warehouse) are device aggregates; they join on the host. The stock keeps only rows with
     * less than 100 on hand: TPC-DS quantities are at most 100, so no other row can be below a sale's quantity.
     * Without that filter the stock has 27M groups at SF10, more than the hash group-by holds.
     */
    public static PlanNode q72() {
        PlanNode sold = PlanNode.scan("date_dim").filter(eq(col("d_year"), lit(1999)));
        PlanNode shipped = PlanNode.scan("date_dim").derive("ship_sk", col("d_date_sk")).derive("ship_date", col("d_date"));
        PlanNode sales = PlanNode.scan("catalog_sales")
                .semiJoin(PlanNode.scan("customer_demographics").filter(eq(col("cd_marital_status"), str("D"))), "cs_bill_cdemo_sk", "cd_demo_sk")
                .semiJoin(PlanNode.scan("household_demographics").filter(eq(col("hd_buy_potential"), str(">10000"))), "cs_bill_hdemo_sk", "hd_demo_sk")
                .semiJoin(PlanNode.scan("item"), "cs_item_sk", "i_item_sk")
                .join(sold, "cs_sold_date_sk", "d_date_sk")
                .join(shipped, "cs_ship_date_sk", "ship_sk")
                .filter(gt(col("ship_date"), add(col("d_date"), lit(5))))
                .leftJoin(PlanNode.scan("promotion").aggregate(List.of("p_promo_sk"), Agg.count("pc")), "cs_promo_sk", "p_promo_sk")
                .aggregate(List.of("cs_item_sk", "d_week_seq", "cs_quantity"), Agg.sum("no_promo", when(isNull(col("pc")), lit(1), lit(0))),
                        Agg.sum("promo", when(isNull(col("pc")), lit(0), lit(1))), Agg.count("total_cnt"));
        PlanNode weeks = PlanNode.scan("date_dim").semiJoin(sold.derive("week99", col("d_week_seq")), "d_week_seq", "week99");
        PlanNode stock = PlanNode.scan("inventory")
                .filter(lt(col("inv_quantity_on_hand"), lit(100)))
                .join(weeks, "inv_date_sk", "d_date_sk")
                .semiJoin(PlanNode.scan("catalog_sales").semiJoin(sold, "cs_sold_date_sk", "d_date_sk").aggregate(List.of("cs_item_sk"), Agg.count("n")),
                        "inv_item_sk", "cs_item_sk")
                .semiJoin(PlanNode.scan("warehouse"), "inv_warehouse_sk", "w_warehouse_sk")
                .aggregate(List.of("inv_item_sk", "d_week_seq", "inv_warehouse_sk"), Agg.sum("qoh", col("inv_quantity_on_hand")))
                .project(PlanNode.as("inv_item", col("inv_item_sk")), PlanNode.as("inv_week", col("d_week_seq")), PlanNode.as("inv_warehouse_sk", col("inv_warehouse_sk")),
                        PlanNode.as("qoh", col("qoh")));
        return sales.join(stock, List.of("cs_item_sk", "d_week_seq"), List.of("inv_item", "inv_week"))
                .filter(lt(col("qoh"), col("cs_quantity")))
                .join(PlanNode.scan("item"), "cs_item_sk", "i_item_sk")
                .join(PlanNode.scan("warehouse"), "inv_warehouse_sk", "w_warehouse_sk")
                .aggregate(List.of("i_item_desc", "w_warehouse_name", "d_week_seq"), Agg.sum("no_promo", col("no_promo")), Agg.sum("promo", col("promo")),
                        Agg.sum("total_cnt", col("total_cnt")))
                .orderBy("-total_cnt nulls first", "i_item_desc nulls first", "w_warehouse_name nulls first", "d_week_seq nulls first")
                .limit(100);
    }

    /**
     * Book brands whose net sales count (sales less returns) fell by more than a tenth from 2001 to 2002. The
     * query unites distinct sale rows of three channels: each sale (order or ticket and item) is a device
     * aggregate, joined on the host to its returns, made distinct, then summed.
     */
    public static PlanNode q75() {
        List<String> keys = List.of("d_year", "i_brand_id", "i_class_id", "i_category_id", "i_manufact_id");
        PlanNode all = PlanNode.unionAll(
                        bookSales("catalog_sales", "cs_", "cs_order_number", "catalog_returns", "cr_", "cr_order_number", "cr_return_amount"),
                        bookSales("store_sales", "ss_", "ss_ticket_number", "store_returns", "sr_", "sr_ticket_number", "sr_return_amt"),
                        bookSales("web_sales", "ws_", "ws_order_number", "web_returns", "wr_", "wr_order_number", "wr_return_amt"))
                .aggregate(List.of("d_year", "i_brand_id", "i_class_id", "i_category_id", "i_manufact_id", "sales_cnt", "sales_amt"), Agg.count("n"))
                .aggregate(keys, Agg.sum("sales_cnt", col("sales_cnt")), Agg.sum("sales_amt", col("sales_amt")));
        PlanNode prev = all.filter(eq(col("d_year"), lit(2001)))
                .project(PlanNode.as("prev_year", col("d_year")), PlanNode.as("p_brand", col("i_brand_id")), PlanNode.as("p_class", col("i_class_id")),
                        PlanNode.as("p_category", col("i_category_id")), PlanNode.as("p_manufact", col("i_manufact_id")), PlanNode.as("prev_yr_cnt", col("sales_cnt")),
                        PlanNode.as("prev_amt", col("sales_amt")));
        return all.filter(eq(col("d_year"), lit(2002)))
                .join(prev, List.of("i_brand_id", "i_class_id", "i_category_id", "i_manufact_id"), List.of("p_brand", "p_class", "p_category", "p_manufact"))
                .filter(lt(div(col("sales_cnt"), col("prev_yr_cnt")), dec("0.9")))
                .project(PlanNode.as("prev_year", col("prev_year")), PlanNode.as("year_", col("d_year")), PlanNode.as("i_brand_id", col("i_brand_id")),
                        PlanNode.as("i_class_id", col("i_class_id")), PlanNode.as("i_category_id", col("i_category_id")), PlanNode.as("i_manufact_id", col("i_manufact_id")),
                        PlanNode.as("prev_yr_cnt", col("prev_yr_cnt")), PlanNode.as("curr_yr_cnt", col("sales_cnt")),
                        PlanNode.as("sales_cnt_diff", sub(col("sales_cnt"), col("prev_yr_cnt"))), PlanNode.as("sales_amt_diff", sub(col("sales_amt"), col("prev_amt"))))
                .orderBy("sales_cnt_diff", "sales_amt_diff")
                .limit(100);
    }

    /** A channel's book sales less their returns, one row per sale: year, the item's ids, count and amount. */
    private static PlanNode bookSales(String sales, String p, String order, String returns, String rp, String rorder, String amount) {
        PlanNode books = PlanNode.scan("item").filter(eq(col("i_category"), str("Books")));
        PlanNode sold = PlanNode.scan(sales)
                .semiJoin(books, p + "item_sk", "i_item_sk")
                .join(PlanNode.scan("date_dim"), p + "sold_date_sk", "d_date_sk")
                .aggregate(List.of(order, p + "item_sk", "d_year"), Agg.sum("q", col(p + "quantity")), Agg.sum("a", col(p + "ext_sales_price")));
        PlanNode back = PlanNode.scan(returns)
                .semiJoin(books, rp + "item_sk", "i_item_sk")
                .aggregate(List.of(rorder, rp + "item_sk"), Agg.sum("rq", col(rp + "return_quantity")), Agg.sum("ra", col(amount)));
        return sold.leftJoin(back, List.of(order, p + "item_sk"), List.of(rorder, rp + "item_sk"))
                .join(PlanNode.scan("item"), p + "item_sk", "i_item_sk")
                .project(PlanNode.as("d_year", col("d_year")), PlanNode.as("i_brand_id", col("i_brand_id")), PlanNode.as("i_class_id", col("i_class_id")),
                        PlanNode.as("i_category_id", col("i_category_id")), PlanNode.as("i_manufact_id", col("i_manufact_id")),
                        PlanNode.as("sales_cnt", sub(col("q"), coalesce(col("rq"), lit(0)))), PlanNode.as("sales_amt", sub(col("a"), coalesce(col("ra"), lit(0)))));
    }

    /** Store sales in 2000, never returned, per item and customer, against the same customer's web and catalog purchases. */
    public static PlanNode q78() {
        PlanNode ss = unreturned("store_sales", "ss_", "ss_ticket_number", "ss_customer_sk", "store_returns", "sr_ticket_number", "sr_item_sk", "ss");
        PlanNode ws = unreturned("web_sales", "ws_", "ws_order_number", "ws_bill_customer_sk", "web_returns", "wr_order_number", "wr_item_sk", "ws");
        PlanNode cs = unreturned("catalog_sales", "cs_", "cs_order_number", "cs_bill_customer_sk", "catalog_returns", "cr_order_number", "cr_item_sk", "cs");
        Expr qty = add(coalesce(col("ws_qty"), lit(0)), coalesce(col("cs_qty"), lit(0)));
        return ss.leftJoin(ws, List.of("ss_item", "ss_customer"), List.of("ws_item", "ws_customer"))
                .leftJoin(cs, List.of("ss_item", "ss_customer"), List.of("cs_item", "cs_customer"))
                .filter(or(gt(coalesce(col("ws_qty"), lit(0)), lit(0)), gt(coalesce(col("cs_qty"), lit(0)), lit(0))))
                .project(PlanNode.as("ss_sold_year", lit(2000)), PlanNode.as("ss_item_sk", col("ss_item")), PlanNode.as("ss_customer_sk", col("ss_customer")),
                        PlanNode.as("ratio", round(div(mul(col("ss_qty"), dec("1.00")), qty), 2)), PlanNode.as("store_qty", col("ss_qty")),
                        PlanNode.as("store_wholesale_cost", col("ss_wc")), PlanNode.as("store_sales_price", col("ss_sp")), PlanNode.as("other_chan_qty", qty),
                        PlanNode.as("other_chan_wholesale_cost", add(coalesce(col("ws_wc"), lit(0)), coalesce(col("cs_wc"), lit(0)))),
                        PlanNode.as("other_chan_sales_price", add(coalesce(col("ws_sp"), lit(0)), coalesce(col("cs_sp"), lit(0)))))
                .orderBy("ss_sold_year", "ss_item_sk", "ss_customer_sk", "-store_qty", "-store_wholesale_cost", "-store_sales_price", "other_chan_qty",
                        "other_chan_wholesale_cost", "other_chan_sales_price", "ratio")
                .limit(100);
    }

    /**
     * A channel's sales in 2000 without a return (an anti join on the device), summed per item and customer as
     * {@code n}_item, {@code n}_customer, {@code n}_qty, {@code n}_wc and {@code n}_sp.
     */
    private static PlanNode unreturned(String sales, String p, String order, String customer, String returns, String rorder, String ritem, String n) {
        return PlanNode.scan(sales)
                .semiJoin(year(2000), p + "sold_date_sk", "d_date_sk")
                .antiJoin(PlanNode.scan(returns), List.of(order, p + "item_sk"), List.of(rorder, ritem))
                .aggregate(List.of(p + "item_sk", customer), Agg.sum(n + "_qty", col(p + "quantity")), Agg.sum(n + "_wc", col(p + "wholesale_cost")),
                        Agg.sum(n + "_sp", col(p + "sales_price")))
                .project(PlanNode.as(n + "_item", col(p + "item_sk")), PlanNode.as(n + "_customer", col(customer)), PlanNode.as(n + "_qty", col(n + "_qty")),
                        PlanNode.as(n + "_wc", col(n + "_wc")), PlanNode.as(n + "_sp", col(n + "_sp")));
    }

    /**
     * Catalog and web sales in February 2000 to the best store customers, of items often sold in stores, per
     * customer name. A sale counts once for each day its item sold more than four times in stores in 2000-2003.
     */
    public static PlanNode q23() {
        PlanNode years = PlanNode.scan("date_dim").filter(in(col("d_year"), lit(2000), lit(2001), lit(2002), lit(2003)));
        PlanNode frequent = PlanNode.scan("store_sales")
                .semiJoin(years, "ss_sold_date_sk", "d_date_sk")
                .semiJoin(PlanNode.scan("item"), "ss_item_sk", "i_item_sk")
                .aggregate(List.of("ss_item_sk", "ss_sold_date_sk"), Agg.count("cnt"))
                .filter(gt(col("cnt"), lit(4)))
                .aggregate(List.of("ss_item_sk"), Agg.count("m"))
                .project(PlanNode.as("frequent_sk", col("ss_item_sk")), PlanNode.as("m", col("m")));
        PlanNode most = PlanNode.scan("store_sales")
                .semiJoin(years, "ss_sold_date_sk", "d_date_sk")
                .semiJoin(PlanNode.scan("customer"), "ss_customer_sk", "c_customer_sk")
                .aggregate(List.of("ss_customer_sk"), Agg.sum("csales", mul(col("ss_quantity"), col("ss_sales_price"))))
                .aggregate(List.of(), Agg.max("tpcds_cmax", col("csales")));
        PlanNode best = PlanNode.scan("store_sales")
                .semiJoin(PlanNode.scan("customer"), "ss_customer_sk", "c_customer_sk")
                .aggregate(List.of("ss_customer_sk"), Agg.sum("ssales", mul(col("ss_quantity"), col("ss_sales_price"))))
                .crossJoin(most)
                .filter(gt(col("ssales"), mul(dec("0.5"), col("tpcds_cmax"))))
                .project(PlanNode.as("best_sk", col("ss_customer_sk")));
        PlanNode february = PlanNode.scan("date_dim").filter(and(eq(col("d_year"), lit(2000)), eq(col("d_moy"), lit(2))));
        List<PlanNode> parts = new java.util.ArrayList<>();
        for (String[] c : new String[][] {{"catalog_sales", "cs_", "cs_bill_customer_sk"}, {"web_sales", "ws_", "ws_bill_customer_sk"}}) {
            parts.add(PlanNode.scan(c[0])
                    .semiJoin(february, c[1] + "sold_date_sk", "d_date_sk")
                    .aggregate(List.of(c[2], c[1] + "item_sk"), Agg.sum("s", mul(col(c[1] + "quantity"), col(c[1] + "list_price"))))
                    .join(frequent, List.of(c[1] + "item_sk"), List.of("frequent_sk"))
                    .semiJoin(best, List.of(c[2]), List.of("best_sk"))
                    .join(PlanNode.scan("customer"), c[2], "c_customer_sk")
                    .aggregate(List.of("c_last_name", "c_first_name"), Agg.sum("sales", mul(col("s"), col("m")))));
        }
        return PlanNode.unionAll(parts.toArray(PlanNode[]::new))
                .orderBy("c_last_name nulls first", "c_first_name nulls first", "sales nulls first")
                .limit(100);
    }

    /**
     * Customers' peach purchases from market-8 stores in their own zip, later returned, by customers born outside
     * their address's country, where above a twentieth of the average per customer, store and item kind. The
     * returned sales per customer, store and item are a device aggregate; the rest runs on the host.
     */
    public static PlanNode q24() {
        List<String> keys = List.of("c_last_name", "c_first_name", "s_store_name", "ca_state", "s_state", "i_color", "i_current_price", "i_manager_id", "i_units",
                "i_size");
        PlanNode ssales = PlanNode.scan("store_returns")
                .join(PlanNode.scan("store_sales"), List.of("sr_ticket_number", "sr_item_sk"), List.of("ss_ticket_number", "ss_item_sk"))
                .semiJoin(PlanNode.scan("store").filter(eq(col("s_market_id"), lit(8))), "ss_store_sk", "s_store_sk")
                .aggregate(List.of("ss_customer_sk", "ss_store_sk", "ss_item_sk"), Agg.sum("netpaid", col("ss_net_paid")))
                .join(PlanNode.scan("customer"), "ss_customer_sk", "c_customer_sk")
                .join(PlanNode.scan("customer_address"), "c_current_addr_sk", "ca_address_sk")
                .join(PlanNode.scan("store"), "ss_store_sk", "s_store_sk")
                .filter(and(ne(col("c_birth_country"), upper(col("ca_country"))), eq(col("s_zip"), col("ca_zip"))))
                .join(PlanNode.scan("item"), "ss_item_sk", "i_item_sk")
                .aggregate(keys, Agg.sum("netpaid", col("netpaid")));
        return ssales.filter(eq(col("i_color"), str("peach")))
                .aggregate(List.of("c_last_name", "c_first_name", "s_store_name"), Agg.sum("paid", col("netpaid")))
                .crossJoin(ssales.aggregate(List.of(), Agg.avg("average", col("netpaid"))))
                .filter(gt(col("paid"), mul(dec("0.05"), col("average"))))
                .orderBy("c_last_name", "c_first_name", "s_store_name")
                .select("c_last_name", "c_first_name", "s_store_name", "paid");
    }

    /**
     * November 2001 sales, per channel and brand, class and category, of items whose brand, class and category
     * sell in all three channels in 1999-2001, where above the average sale of those years; rolled up.
     */
    public static PlanNode q14() {
        PlanNode years = PlanNode.scan("date_dim").filter(between(col("d_year"), lit(1999), lit(2001)));
        List<String> triple = List.of("i_brand_id", "i_class_id", "i_category_id");
        String[][] channels = {{"store_sales", "ss_", "store"}, {"catalog_sales", "cs_", "catalog"}, {"web_sales", "ws_", "web"}};
        PlanNode common = null;
        List<PlanNode> averages = new java.util.ArrayList<>();
        for (String[] c : channels) {
            PlanNode kinds = PlanNode.scan(c[0]).semiJoin(years, c[1] + "sold_date_sk", "d_date_sk")
                    .aggregate(List.of(c[1] + "item_sk"), Agg.count("n"))
                    .join(PlanNode.scan("item"), c[1] + "item_sk", "i_item_sk")
                    .filter(and(isNotNull(col("i_brand_id")), isNotNull(col("i_class_id")), isNotNull(col("i_category_id"))))
                    .aggregate(triple, Agg.count("n"));
            if (common == null) {
                common = kinds;
            } else {
                PlanNode other = kinds.project(PlanNode.as("b", col("i_brand_id")), PlanNode.as("c", col("i_class_id")), PlanNode.as("g", col("i_category_id")));
                common = common.semiJoin(other, triple, List.of("b", "c", "g"));
            }
            Expr sale = mul(col(c[1] + "quantity"), col(c[1] + "list_price"));
            averages.add(PlanNode.scan(c[0]).semiJoin(years, c[1] + "sold_date_sk", "d_date_sk").aggregate(List.of(), Agg.sum("s", sale), Agg.count("n", sale)));
        }
        PlanNode crossItems = PlanNode.scan("item").aggregate(List.of("i_item_sk"), Agg.count("n"))
                .join(PlanNode.scan("item"), "i_item_sk", "i_item_sk")
                .semiJoin(common.project(PlanNode.as("b", col("i_brand_id")), PlanNode.as("c", col("i_class_id")), PlanNode.as("g", col("i_category_id"))), triple,
                        List.of("b", "c", "g"))
                .project(PlanNode.as("cross_sk", col("i_item_sk")));
        PlanNode average = PlanNode.unionAll(averages.toArray(PlanNode[]::new))
                .aggregate(List.of(), Agg.sum("s", col("s")), Agg.sum("n", col("n")))
                .project(PlanNode.as("average_sales", div(col("s"), col("n"))));
        PlanNode november = PlanNode.scan("date_dim").filter(and(eq(col("d_year"), lit(2001)), eq(col("d_moy"), lit(11))));
        List<PlanNode> parts = new java.util.ArrayList<>();
        for (String[] c : channels) {
            parts.add(PlanNode.scan(c[0]).semiJoin(november, c[1] + "sold_date_sk", "d_date_sk")
                    .aggregate(List.of(c[1] + "item_sk"), Agg.sum("sales", mul(col(c[1] + "quantity"), col(c[1] + "list_price"))), Agg.count("number_sales"))
                    .semiJoin(crossItems, List.of(c[1] + "item_sk"), List.of("cross_sk"))
                    .join(PlanNode.scan("item"), c[1] + "item_sk", "i_item_sk")
                    .aggregate(triple, Agg.sum("sales", col("sales")), Agg.sum("number_sales", col("number_sales")))
                    .crossJoin(average)
                    .filter(gt(col("sales"), col("average_sales")))
                    .project(PlanNode.as("channel", str(c[2])), PlanNode.as("i_brand_id", col("i_brand_id")), PlanNode.as("i_class_id", col("i_class_id")),
                            PlanNode.as("i_category_id", col("i_category_id")), PlanNode.as("sales", col("sales")), PlanNode.as("number_sales", col("number_sales"))));
        }
        return rollup(PlanNode.unionAll(parts.toArray(PlanNode[]::new)), List.of("channel", "i_brand_id", "i_class_id", "i_category_id"), "sales", "number_sales")
                .orderBy("channel nulls first", "i_brand_id nulls first", "i_class_id nulls first", "i_category_id nulls first")
                .limit(100)
                .project(PlanNode.as("channel", col("channel")), PlanNode.as("i_brand_id", col("i_brand_id")), PlanNode.as("i_class_id", col("i_class_id")),
                        PlanNode.as("i_category_id", col("i_category_id")), PlanNode.as("sum_sales", col("sales")), PlanNode.as("sum_number_sales", col("number_sales")));
    }

    /** Keeps columns of a result: each spec is a column, or {@code new=old} to rename one. */
    private static PlanNode pick(PlanNode n, String... spec) {
        return n.project(java.util.Arrays.stream(spec).map(c -> {
            int eq = c.indexOf('=');
            return eq < 0 ? PlanNode.as(c, col(c)) : PlanNode.as(c.substring(0, eq), col(c.substring(eq + 1)));
        }).toArray(PlanNode.Out[]::new));
    }

    /**
     * Returned store sales of some items whose catalog refunds are under half their sales, per item, store, both
     * addresses and years; 1999 against 2000. Each returned sale (ticket and item, the key of both tables) is
     * one group of a device aggregate whose sums are the sale's own values; the dimensions join on the host,
     * renamed where the same table joins twice.
     */
    public static PlanNode q64() {
        PlanNode csUi = PlanNode.scan("catalog_returns")
                .join(PlanNode.scan("catalog_sales"), List.of("cr_order_number", "cr_item_sk"), List.of("cs_order_number", "cs_item_sk"))
                .aggregate(List.of("cs_item_sk"), Agg.sum("sale", col("cs_ext_list_price")),
                        Agg.sum("refund", add(add(col("cr_refunded_cash"), col("cr_reversed_charge")), col("cr_store_credit"))))
                .filter(gt(col("sale"), mul(lit(2), col("refund"))))
                .project(PlanNode.as("ui_sk", col("cs_item_sk")));
        String[] v = {"store", "sold", "customer", "cdemo", "hdemo", "addr", "promo"};
        List<Agg> aggs = new java.util.ArrayList<>();
        for (String c : v) {
            aggs.add(Agg.sum(c, col("ss_" + (c.equals("sold") ? "sold_date" : c) + "_sk")));
        }
        aggs.add(Agg.sum("s1", col("ss_wholesale_cost")));
        aggs.add(Agg.sum("s2", col("ss_list_price")));
        aggs.add(Agg.sum("s3", col("ss_coupon_amt")));
        PlanNode rows = PlanNode.scan("store_returns")
                .join(PlanNode.scan("store_sales"), List.of("sr_ticket_number", "sr_item_sk"), List.of("ss_ticket_number", "ss_item_sk"))
                .semiJoin(PlanNode.scan("item").filter(and(in(col("i_color"), str("purple"), str("burlywood"), str("indian"), str("spring"), str("floral"), str("medium")),
                        between(col("i_current_price"), lit(64), lit(74)), between(col("i_current_price"), lit(65), lit(79)))), "ss_item_sk", "i_item_sk")
                .aggregate(List.of("sr_ticket_number", "sr_item_sk"), aggs.toArray(Agg[]::new))
                .semiJoin(csUi, List.of("sr_item_sk"), List.of("ui_sk"));
        String[] base = {"sr_item_sk", "store", "sold", "customer", "cdemo", "hdemo", "addr", "promo", "s1", "s2", "s3"};
        PlanNode x = pick(rows.join(PlanNode.scan("promotion"), "promo", "p_promo_sk"), base);
        x = pick(x.join(PlanNode.scan("store"), "store", "s_store_sk"), concatArr(base, "store_name=s_store_name", "store_zip=s_zip"));
        String[] a1 = concatArr(base, "store_name", "store_zip");
        x = pick(x.join(PlanNode.scan("date_dim"), "sold", "d_date_sk"), concatArr(a1, "syear=d_year"));
        String[] a2 = concatArr(a1, "syear");
        x = pick(x.join(PlanNode.scan("customer_demographics"), "cdemo", "cd_demo_sk"), concatArr(a2, "m1=cd_marital_status"));
        String[] a3 = concatArr(a2, "m1");
        x = pick(x.join(PlanNode.scan("household_demographics"), "hdemo", "hd_demo_sk"), concatArr(a3, "band1=hd_income_band_sk"));
        x = pick(x.join(PlanNode.scan("income_band"), "band1", "ib_income_band_sk"), a3);
        x = pick(x.join(PlanNode.scan("customer_address"), "addr", "ca_address_sk"),
                concatArr(a3, "b_street_number=ca_street_number", "b_street_name=ca_street_name", "b_city=ca_city", "b_zip=ca_zip"));
        String[] a4 = concatArr(a3, "b_street_number", "b_street_name", "b_city", "b_zip");
        x = pick(x.join(PlanNode.scan("customer"), "customer", "c_customer_sk"),
                concatArr(a4, "cdemo2=c_current_cdemo_sk", "hdemo2=c_current_hdemo_sk", "addr2=c_current_addr_sk", "first_sales=c_first_sales_date_sk",
                        "first_ship=c_first_shipto_date_sk"));
        String[] a5 = concatArr(a4, "cdemo2", "hdemo2", "addr2", "first_sales", "first_ship");
        x = pick(x.join(PlanNode.scan("customer_demographics"), "cdemo2", "cd_demo_sk"), concatArr(a5, "m2=cd_marital_status"))
                .filter(ne(col("m1"), col("m2")));
        x = pick(x.join(PlanNode.scan("household_demographics"), "hdemo2", "hd_demo_sk"), concatArr(a5, "band2=hd_income_band_sk"));
        x = pick(x.join(PlanNode.scan("income_band"), "band2", "ib_income_band_sk"), a5);
        x = pick(x.join(PlanNode.scan("customer_address"), "addr2", "ca_address_sk"),
                concatArr(a5, "c_street_number=ca_street_number", "c_street_name=ca_street_name", "c_city=ca_city", "c_zip=ca_zip"));
        String[] a6 = concatArr(a5, "c_street_number", "c_street_name", "c_city", "c_zip");
        x = pick(x.join(PlanNode.scan("date_dim"), "first_sales", "d_date_sk"), concatArr(a6, "fsyear=d_year"));
        String[] a7 = concatArr(a6, "fsyear");
        x = pick(x.join(PlanNode.scan("date_dim"), "first_ship", "d_date_sk"), concatArr(a7, "s2year=d_year"));
        x = x.join(PlanNode.scan("item"), "sr_item_sk", "i_item_sk");
        PlanNode cross = x.aggregate(List.of("i_product_name", "sr_item_sk", "store_name", "store_zip", "b_street_number", "b_street_name", "b_city", "b_zip",
                        "c_street_number", "c_street_name", "c_city", "c_zip", "syear", "fsyear", "s2year"), Agg.count("cnt"), Agg.sum("s1", col("s1")),
                Agg.sum("s2", col("s2")), Agg.sum("s3", col("s3")));
        PlanNode cs2 = pick(cross.filter(eq(col("syear"), lit(2000))), "item2=sr_item_sk", "store_name2=store_name", "store_zip2=store_zip", "s12=s1", "s22=s2", "s32=s3",
                "syear2=syear", "cnt2=cnt");
        return cross.filter(eq(col("syear"), lit(1999)))
                .join(cs2, List.of("sr_item_sk", "store_name", "store_zip"), List.of("item2", "store_name2", "store_zip2"))
                .filter(le(col("cnt2"), col("cnt")))
                .orderBy("i_product_name", "store_name", "cnt2", "s1", "s12")
                .project(PlanNode.as("product_name", col("i_product_name")), PlanNode.as("store_name", col("store_name")), PlanNode.as("store_zip", col("store_zip")),
                        PlanNode.as("b_street_number", col("b_street_number")), PlanNode.as("b_street_name", col("b_street_name")), PlanNode.as("b_city", col("b_city")),
                        PlanNode.as("b_zip", col("b_zip")), PlanNode.as("c_street_number", col("c_street_number")), PlanNode.as("c_street_name", col("c_street_name")),
                        PlanNode.as("c_city", col("c_city")), PlanNode.as("c_zip", col("c_zip")), PlanNode.as("cs1syear", col("syear")), PlanNode.as("cs1cnt", col("cnt")),
                        PlanNode.as("s11", col("s1")), PlanNode.as("s21", col("s2")), PlanNode.as("s31", col("s3")), PlanNode.as("s12", col("s12")),
                        PlanNode.as("s22", col("s22")), PlanNode.as("s32", col("s32")), PlanNode.as("syear", col("syear2")), PlanNode.as("cnt", col("cnt2")));
    }

    private static String[] concatArr(String[] a, String... b) {
        String[] out = java.util.Arrays.copyOf(a, a.length + b.length);
        System.arraycopy(b, 0, out, a.length, b.length);
        return out;
    }

    /** Counts of {@code days} in five ranges of days, named {@code names}. */
    private static Agg[] delays(Expr days, String[] names) {
        return new Agg[] {
                Agg.sum(names[0], when(le(days, lit(30)), lit(1), lit(0))),
                Agg.sum(names[1], when(and(gt(days, lit(30)), le(days, lit(60))), lit(1), lit(0))),
                Agg.sum(names[2], when(and(gt(days, lit(60)), le(days, lit(90))), lit(1), lit(0))),
                Agg.sum(names[3], when(and(gt(days, lit(90)), le(days, lit(120))), lit(1), lit(0))),
                Agg.sum(names[4], when(gt(days, lit(120)), lit(1), lit(0)))};
    }

    private static PlanNode demographics(String gender, String marital, String education) {
        return PlanNode.scan("customer_demographics").filter(and(eq(col("cd_gender"), str(gender)), eq(col("cd_marital_status"), str(marital)),
                eq(col("cd_education_status"), str(education))));
    }

    private static PlanNode promotions() {
        return PlanNode.scan("promotion").filter(or(eq(col("p_channel_email"), str("N")), eq(col("p_channel_event"), str("N"))));
    }

    private static PlanNode year(int year) {
        return PlanNode.scan("date_dim").filter(eq(col("d_year"), lit(year)));
    }

    private static PlanNode november(int year) {
        return PlanNode.scan("date_dim").filter(and(eq(col("d_moy"), lit(11)), eq(col("d_year"), lit(year))));
    }

    /** The plan of query {@code q}. */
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
            case 33 -> q33();
            case 34 -> q34();
            case 44 -> q44();
            case 45 -> q45();
            case 46 -> q46();
            case 49 -> q49();
            case 50 -> q50();
            case 64 -> q64();
            case 65 -> q65();
            case 66 -> q66();
            case 67 -> q67();
            case 68 -> q68();
            case 69 -> q69();
            case 70 -> q70();
            case 71 -> q71();
            case 72 -> q72();
            case 73 -> q73();
            case 74 -> q74();
            case 75 -> q75();
            case 76 -> q76();
            case 77 -> q77();
            case 78 -> q78();
            case 79 -> q79();
            case 86 -> q86();
            case 87 -> q87();
            case 88 -> q88();
            case 89 -> q89();
            case 99 -> q99();
            case 31 -> q31();
            case 32 -> q32();
            case 30 -> q30();
            case 35 -> q35();
            case 36 -> q36();
            case 37 -> q37();
            case 40 -> q40();
            case 38 -> q38();
            case 43 -> q43();
            case 62 -> q62();
            case 80 -> q80();
            case 81 -> q81();
            case 82 -> q82();
            case 83 -> q83();
            case 84 -> q84();
            case 85 -> q85();
            case 23 -> q23();
            case 24 -> q24();
            case 25 -> q25();
            case 26 -> q26();
            case 27 -> q27();
            case 28 -> q28();
            case 29 -> q29();
            case 47 -> q47();
            case 48 -> q48();
            case 39 -> q39();
            case 41 -> q41();
            case 42 -> q42();
            case 51 -> q51();
            case 52 -> q52();
            case 53 -> q53();
            case 54 -> q54();
            case 55 -> q55();
            case 56 -> q56();
            case 60 -> q60();
            case 57 -> q57();
            case 58 -> q58();
            case 59 -> q59();
            case 61 -> q61();
            case 63 -> q63();
            case 90 -> q90();
            case 91 -> q91();
            case 92 -> q92();
            case 93 -> q93();
            case 94 -> q94();
            case 95 -> q95();
            case 96 -> q96();
            case 97 -> q97();
            case 98 -> q98();
            default -> throw new UnsupportedOperationException("TPC-DS query " + q + " has no plan yet");
        };
    }
}

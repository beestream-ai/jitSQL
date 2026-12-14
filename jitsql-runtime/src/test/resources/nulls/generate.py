# Copyright (c) 2026 Beestream Ltd.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Writes the Parquet tables with NULLs that NullsTest reads, and DuckDB's answers to its queries.

Run from this directory with the duckdb Python package: python generate.py
"""
import duckdb

con = duckdb.connect()
con.execute("""
create table t as
select k,
       case when k % 7 = 0 then null else k % 5 end as g,
       case when k % 3 = 0 then null else ((k % 100) * 125) / 100.0 end as x,
       case when k % 11 = 0 then null else ['a', 'b', 'c'][(k % 3) + 1] end as s,
       case when k % 13 = 0 then null else date '2020-01-01' + (k % 400)::integer end as d,
       case when k % 17 = 0 then null else (k % 50) + 1 end as fk
from range(1, 10001) r(k)
""")
con.execute("""
create table u as
select case when uk = 45 then null else uk end as uk,
       case when uk % 4 = 0 then null else (uk * 2.5)::double end as uv,
       'n' || (uk % 6) as un
from range(1, 46) r(uk)
""")
con.execute("copy t to 't/part-0.parquet' (format parquet, row_group_size 3000)")
con.execute("create table t2 as select k as k2, g as g2, x as x2, s as s2, d as d2, fk as fk2 from t")
con.execute("copy t2 to 't2/part-0.parquet' (format parquet, row_group_size 3000, parquet_version v2)")
con.execute("copy u to 'u/part-0.parquet' (format parquet)")
con.execute("""
create table w as
select k as wk, k % 4 as wg,
       (case when k % 9 = 0 then null when k % 2 = 0 then 2147483647 else k end)::integer as wb
from range(1, 1001) r(k)
""")
con.execute("copy w to 'w/part-0.parquet' (format parquet)")

queries = {
    "groups": "select g, count(*) as n, count(x) as nx, sum(x) as sx, avg(x) as ax from t group by g order by g",
    "filter": "select count(*) as n, sum(x) as sx from t where x > 50 and s = 'a'",
    "not": "select count(*) as n from t where not (x > 50)",
    "isnull": "select count(*) as n from t where s is null or (d is not null and d < date '2020-06-01')",
    "join": "select count(*) as n, sum(x) as sx, sum(uv) as su from t join u on fk = uk",
    "anti": "select count(*) as n from t where not exists (select 1 from u where uk = fk)",
    "semi": "select count(*) as n from t where exists (select 1 from u where uk = fk)",
    "coalesce": "select sum(coalesce(x, 0)) as sx, sum(case when x is null then 1 else 0 end) as nulls from t",
    "in": "select count(*) as n from t where s in ('a', 'b') or x is null",
    "strings": "select s, count(*) as n, sum(x) as sx from t group by s order by s",
    "big": "select wg, count(*) as n, count(wb) as nb, sum(wb) as sb from w group by wg order by wg",
    "bigfilter": "select count(*) as n, sum(case when wb is null then 1 else 0 end) as nulls from w where wb is null or wb = 2147483647",
    "v2": "select g2, count(*) as n, sum(x2) as sx from t2 where s2 <> 'c' group by g2 order by g2",
}
for name, q in queries.items():
    con.execute(f"copy ({q}) to 'answers/{name}.csv' (header)")

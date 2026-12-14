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
"""Generate TPC-DS with DuckDB's dsdgen, write one Parquet directory per table, and DuckDB's answers.

Layout: <out>/<table>/part-<i>.parquet, as gen_tpch.py. With --answers, also runs DuckDB's version of the 99
queries on the data and writes <answers>/qNN.csv (NULL as an empty field) and <answers>/qNN.sql.
"""
import argparse, os, time, duckdb
ap = argparse.ArgumentParser()
ap.add_argument("--sf", type=int, required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--answers")
ap.add_argument("--row-group", type=int, default=262_144)
ap.add_argument("--file-rows", type=int, default=4_000_000, help="rows per Parquet file")
ap.add_argument("--double", action="store_true", help="cast DECIMAL columns to DOUBLE")
ap.add_argument("--extension-dir", help="where DuckDB keeps its extensions")
ap.add_argument("--threads", type=int, default=os.cpu_count())
ap.add_argument("--mem", default="16GB")
a = ap.parse_args()
os.makedirs(a.out, exist_ok=True)
config = {"extension_directory": a.extension_dir} if a.extension_dir else {}
con = duckdb.connect(config=config)
con.execute(f"SET memory_limit='{a.mem}'")
con.execute(f"SET threads={a.threads}")
con.execute("LOAD tpcds")
t0 = time.time()
con.execute(f"CALL dsdgen(sf={a.sf})")
print(f"dsdgen sf={a.sf}: {time.time()-t0:.0f}s", flush=True)
tables = [r[0] for r in con.execute("SELECT table_name FROM duckdb_tables() ORDER BY table_name").fetchall()]
for t in tables:
    cols = con.execute(f"DESCRIBE {t}").fetchall()
    sel = ", ".join(f"CAST({c} AS DOUBLE) AS {c}" if (a.double and ty.startswith("DECIMAL")) else c for c, ty, *_ in cols)
    d = os.path.join(a.out, t); os.makedirs(d, exist_ok=True)
    n = con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
    for i, lo in enumerate(range(0, max(n, 1), a.file_rows)):
        con.execute(f"COPY (SELECT {sel} FROM {t} WHERE rowid >= {lo} AND rowid < {lo+a.file_rows}) "
                    f"TO '{d}/part-{i}.parquet' (FORMAT parquet, ROW_GROUP_SIZE {a.row_group})")
    print(f"{t}: {n} rows", flush=True)
with open(os.path.join(a.out, "_SPEC"), "w") as f:
    f.write(f"generator=duckdb-{duckdb.__version__} dsdgen sf={a.sf} row_group={a.row_group} file_rows={a.file_rows} double={a.double}\n")
if a.answers:
    os.makedirs(a.answers, exist_ok=True)
    if a.double:
        # Answer from the same values the Parquet files hold.
        for t in tables:
            con.execute(f"CREATE OR REPLACE VIEW {t}_d AS SELECT * FROM read_parquet('{a.out}/{t}/*.parquet')")
            con.execute(f"DROP TABLE {t}")
            con.execute(f"CREATE VIEW {t} AS SELECT * FROM {t}_d")
    for nr, q in con.execute("SELECT query_nr, query FROM tpcds_queries()").fetchall():
        with open(os.path.join(a.answers, f"q{nr:02d}.sql"), "w") as f:
            f.write(q)
        t1 = time.time()
        con.execute(f"COPY ({q.strip().rstrip(';')}) TO '{a.answers}/q{nr:02d}.csv' (HEADER)")
        print(f"q{nr:02d}: {(time.time()-t1)*1000:.0f} ms", flush=True)
print("done", flush=True)

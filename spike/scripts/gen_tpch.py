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
"""Generate TPC-H with DuckDB's dbgen and write one Parquet directory per table.

Layout: <out>/<table>/part-<i>.parquet, which jitSQL, DuckDB and Spark all read.
Prices stay Parquet DECIMAL(15,2) unless --double is given, which writes them as DOUBLE.
"""
import argparse, os, time, duckdb
TABLES = ["lineitem", "orders", "customer", "part", "partsupp", "supplier", "nation", "region"]
ap = argparse.ArgumentParser()
ap.add_argument("--sf", type=int, required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--row-group", type=int, default=1_000_000)
ap.add_argument("--file-rows", type=int, default=20_000_000, help="rows per Parquet file")
ap.add_argument("--double", action="store_true", help="cast DECIMAL columns to DOUBLE")
ap.add_argument("--threads", type=int, default=os.cpu_count())
ap.add_argument("--mem", default="250GB")
a = ap.parse_args()
os.makedirs(a.out, exist_ok=True)
con = duckdb.connect()  # in memory: the root disk is nearly full, RAM is not
con.execute(f"SET memory_limit='{a.mem}'")
con.execute(f"SET temp_directory='{a.out}/_tmp'")
con.execute(f"SET threads={a.threads}")
con.execute("INSTALL tpch; LOAD tpch")
t0 = time.time()
if not con.execute("SELECT count(*) FROM duckdb_tables() WHERE table_name='lineitem'").fetchone()[0]:
    con.execute(f"CALL dbgen(sf={a.sf})")
print(f"dbgen sf={a.sf}: {time.time()-t0:.0f}s", flush=True)
for t in TABLES:
    cols = con.execute(f"DESCRIBE {t}").fetchall()
    sel = ", ".join(f"CAST({c} AS DOUBLE) AS {c}" if (a.double and ty.startswith("DECIMAL")) else c for c, ty, *_ in cols)
    d = os.path.join(a.out, t); os.makedirs(d, exist_ok=True)
    n = con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
    t1 = time.time()
    if n <= a.file_rows:
        con.execute(f"COPY (SELECT {sel} FROM {t}) TO '{d}/part-0.parquet' (FORMAT parquet, ROW_GROUP_SIZE {a.row_group})")
    else:  # split by rowid so every engine gets several files to read in parallel
        for i, lo in enumerate(range(0, n, a.file_rows)):
            con.execute(f"COPY (SELECT {sel} FROM {t} WHERE rowid >= {lo} AND rowid < {lo+a.file_rows}) "
                        f"TO '{d}/part-{i}.parquet' (FORMAT parquet, ROW_GROUP_SIZE {a.row_group})")
    print(f"{t}: {n} rows, {time.time()-t1:.0f}s", flush=True)
con.close()
with open(os.path.join(a.out, "_SPEC"), "w") as f:
    f.write(f"generator=duckdb-{duckdb.__version__} dbgen sf={a.sf} row_group={a.row_group} file_rows={a.file_rows} double={a.double}\n")
print("done", flush=True)

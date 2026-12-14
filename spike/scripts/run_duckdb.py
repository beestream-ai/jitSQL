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
"""DuckDB baseline and answer key: TPC-H queries over the shared Parquet files.

Appends one JSON line per run to <res>/duckdb.jsonl and writes each query's answer to
<res>/answers/sf<N>/q<NN>.csv, which every other engine's result is diffed against.
"""
import argparse, csv, json, os, socket, statistics, time, duckdb
ap = argparse.ArgumentParser()
ap.add_argument("--sf", type=int, required=True); ap.add_argument("--data", required=True)
ap.add_argument("--res", required=True); ap.add_argument("--queries", default="1 3 6 12")
ap.add_argument("--runs", type=int, default=9); ap.add_argument("--threads", type=int, default=os.cpu_count())
a = ap.parse_args()
con = duckdb.connect()
con.execute(f"SET threads={a.threads}"); con.execute("INSTALL tpch; LOAD tpch")
for t in ["lineitem", "orders", "customer", "part", "partsupp", "supplier", "nation", "region"]:
    con.execute(f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{a.data}/{t}/*.parquet')")
ans = os.path.join(a.res, "answers", f"sf{a.sf}"); os.makedirs(ans, exist_ok=True)
out = open(os.path.join(a.res, "duckdb.jsonl"), "a")
base = dict(engine="duckdb", version=duckdb.__version__, host=socket.gethostname(), sf=a.sf,
            scope="end_to_end_page_cache", threads=a.threads)
for q in map(int, a.queries.split()):
    sql = con.execute(f"SELECT query FROM tpch_queries() WHERE query_nr={q}").fetchone()[0]
    times = []
    for r in range(a.runs + 1):            # run 0 is the warm-up
        t0 = time.perf_counter(); cur = con.execute(sql); rows = cur.fetchall(); ms = (time.perf_counter() - t0) * 1e3
        if r == 0:
            with open(os.path.join(ans, f"q{q:02d}.csv"), "w", newline="") as f:
                w = csv.writer(f); w.writerow([d[0] for d in cur.description]); w.writerows(rows)
        else:
            times.append(ms)
        out.write(json.dumps({**base, "query": q, "run": r, "warmup": r == 0, "ms": round(ms, 3), "rows": len(rows),
                              "ts": time.strftime("%Y-%m-%dT%H:%M:%S")}) + "\n"); out.flush()
    print(f"q{q:02d} median {statistics.median(times):.1f} ms  min {min(times):.1f} ms  rows {len(rows)}", flush=True)

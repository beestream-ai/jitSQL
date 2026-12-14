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
"""Baseline summary per scale factor: median or per-iteration ms per engine and query, answers checked.

  python3 summarize.py <results-dir> <sf>
DuckDB: median of warm runs. Velox (CPU, cuDF): folly time/iter in one process, best of the driver counts tried.
Spark CPU and jitSparkSql: medians from jitSparkSql's runner (logs/jitsparksql-sf<N>.summary).
Velox prints the first five fields of each result row; those are compared with DuckDB's answer to 1e-9 relative.
"""
import csv, json, os, re, statistics, sys
R, SF = sys.argv[1], int(sys.argv[2])
def load(f):
    p = os.path.join(R, f); return [json.loads(l) for l in open(p)] if os.path.exists(p) else []
def ms(s):
    m = re.match(r"([\d.]+)\s*(ns|us|ms|s)", s); v = float(m[1])
    return {"ns": v / 1e6, "us": v / 1e3, "ms": v, "s": v * 1e3}[m[2]]
t = {}
for r in load("duckdb.jsonl"):
    if r["sf"] == SF and not r["warmup"]: t.setdefault(("DuckDB", r["query"]), []).append(r["ms"])
best = {}
for r in load("velox.jsonl"):
    if r["sf"] != SF or "time_per_iter" not in r: continue
    k = ("Velox CPU" if r["engine"] == "velox-cpu" else "Velox cuDF", r["query"]); v = ms(r["time_per_iter"])
    if k not in best or v < best[k][0]: best[k] = (v, r["drivers"])
med = {k: statistics.median(v) for k, v in t.items()}
med.update({k: v[0] for k, v in best.items()})
p = os.path.join(R, "logs", f"jitsparksql-sf{SF}.summary"); same = {}
if os.path.exists(p):
    for l in open(p):
        m = re.match(r"q(\d+): cpu (\d+) ms, (?:jitsql|jitSparkSql) (\d+) ms, [\d.]+x, (\w+)", l)
        if m: q = int(m[1]); med[("Spark CPU", q)] = int(m[2]); med[("jitSparkSql", q)] = int(m[3]); same[q] = m[4]
def close(a, b):
    try: x, y = float(a), float(b); return abs(x - y) <= 1e-9 * max(1.0, abs(x), abs(y))
    except ValueError: return a.strip() == b.strip()
def check(engine, q):
    log = os.path.join(R, "logs", f"{engine}-sf{SF}-q{q}-results.log"); ans = os.path.join(R, "answers", f"sf{SF}", f"q{q:02d}.csv")
    if not (os.path.exists(log) and os.path.exists(ans)): return "-"
    got = re.findall(r"^\{(.*)\}$", open(log).read().split("Results:", 1)[-1], re.M); want = list(csv.reader(open(ans)))[1:]
    if len(got) != len(want): return f"rows {len(got)}/{len(want)}"
    bad = sum(not close(a, b) for g, w in zip(got, want) for a, b in zip([x.strip() for x in g.split(",") if "more" not in x], w))
    return "ok" if bad == 0 else f"{bad} differ"
E = ["DuckDB", "Velox CPU", "Velox cuDF", "Spark CPU", "jitSparkSql"]
qs = sorted({q for _, q in med})
print(f"### SF{SF}\n\n| Query | " + " | ".join(E) + " | Velox CPU answer | Velox cuDF answer | jitSparkSql vs Spark |")
print("|---" * (len(E) + 4) + "|")
for q in qs:
    cells = [f"{med[(e, q)]:.0f}" if (e, q) in med else "-" for e in E]
    print(f"| Q{q} | " + " | ".join(cells) + f" | {check('velox-cpu', q)} | {check('velox-cudf', q)} | {same.get(q, '-')} |")

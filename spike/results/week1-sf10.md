<!--
  Copyright (c) 2026 Beestream Ltd.

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

| Query | DuckDB | Velox CPU | Velox process | Spark CPU | jitSparkSql | jitSparkSql vs Velox | Velox vs DuckDB answer |
|---|---|---|---|---|---|---|---|
| Q1 | 61 (60) | 249 (224) | 720 | 490 | 913 (DIFFER) | 0.27x | match (first 5 fields) |
| Q3 | 117 (115) | 829 (819) | 1786 | 1337 | 1263 (match) | 0.66x | match (first 5 fields) |
| Q6 | 46 (43) | 174 (158) | 547 | 186 | 657 (DIFFER) | 0.26x | match (first 5 fields) |
| Q12 | 109 (102) | 254 (246) | 715 | 773 | 1152 (match) | 0.22x | match (first 5 fields) |

ms: median (fastest) of 9 warm runs; Spark CPU and jitSparkSql: jitSparkSql runner's medians. jitSparkSql vs Velox above 1 means jitSparkSql is faster.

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

# Baselines on all 22 TPC-H queries

caprica: NVIDIA A100, 128-core Arm host. Times in ms. DuckDB: median of warm runs. Velox: time per iteration, best driver count. Spark CPU and jitSparkSql: medians from jitSparkSql's runner.

- Velox's TPC-H benchmark has no Q11 or Q20.
- Spark Q17 at SF100 failed: executor heartbeat timeout (`RpcTimeoutException`).
- The last column compares jitSparkSql's answers with Spark's; it says nothing about Velox or DuckDB.

### SF10

| Query | DuckDB | Velox CPU | Velox cuDF | Spark CPU | jitSparkSql | Velox CPU answer | Velox cuDF answer | jitSparkSql vs Spark |
|---|---|---|---|---|---|---|---|---|
| Q1 | 63 | 132 | 462 | 515 | 1032 | ok | ok | DIFFER |
| Q2 | 62 | 322 | 396 | 844 | 703 | ok | ok | match |
| Q3 | 114 | 512 | 499 | 1436 | 1232 | ok | ok | match |
| Q4 | 115 | 3630 | 376 | 869 | 11036 | ok | ok | match |
| Q5 | 140 | 283 | 506 | 2819 | 2509 | ok | ok | DIFFER |
| Q6 | 43 | 63 | 394 | 276 | 778 | ok | ok | DIFFER |
| Q7 | 136 | 279 | 560 | 1850 | 1598 | ok | ok | DIFFER |
| Q8 | 192 | 421 | 667 | 1040 | 1356 | ok | ok | DIFFER |
| Q9 | 224 | 537 | 706 | 1811 | 2157 | ok | ok | DIFFER |
| Q10 | 268 | 848 | 889 | 1530 | 1557 | ok | ok | match |
| Q11 | 31 | - | - | 628 | 790 | - | - | match |
| Q12 | 105 | 141 | 538 | 845 | 1190 | ok | ok | match |
| Q13 | 198 | 1510 | 558 | 1039 | 5327 | ok | ok | match |
| Q14 | 98 | 174 | 521 | 509 | 819 | ok | ok | DIFFER |
| Q15 | 87 | 301 | 596 | 1012 | 1892 | 3 differ | 3 differ | match |
| Q16 | 99 | 299 | 434 | 1081 | 1053 | ok | ok | match |
| Q17 | 118 | 737 | 738 | 1852 | 3632 | ok | ok | match |
| Q18 | 175 | 572 | 473 | 2455 | 2244 | ok | ok | match |
| Q19 | 95 | 192 | 719 | 554 | 787 | ok | ok | DIFFER |
| Q20 | 116 | - | - | 910 | 1110 | - | - | match |
| Q21 | 566 | 809 | 780 | 3470 | 2401 | ok | ok | match |
| Q22 | 104 | 400 | 576 | 753 | 3900 | ok | ok | DIFFER |

### SF100

| Query | DuckDB | Velox CPU | Velox cuDF | Spark CPU | jitSparkSql | Velox CPU answer | Velox cuDF answer | jitSparkSql vs Spark |
|---|---|---|---|---|---|---|---|---|
| Q1 | 454 | 912 | 1530 | 2697 | 3953 | ok | ok | DIFFER |
| Q2 | 269 | 2930 | 777 | 4930 | 5586 | ok | ok | match |
| Q3 | 844 | 1730 | 1570 | 9188 | 7771 | ok | ok | match |
| Q4 | 470 | 35370 | 1300 | 4848 | 3733 | ok | ok | match |
| Q5 | 1010 | 1530 | 1840 | 18293 | 15335 | ok | ok | DIFFER |
| Q6 | 431 | 380 | 1120 | 992 | 3085 | ok | ok | DIFFER |
| Q7 | 1036 | 1240 | 1930 | 9343 | 9134 | ok | ok | DIFFER |
| Q8 | 1274 | 1490 | 2480 | 15243 | 18469 | ok | ok | DIFFER |
| Q9 | 2302 | 3000 | 2520 | 27804 | 29881 | ok | ok | DIFFER |
| Q10 | 1074 | 6490 | 2560 | 8464 | 8201 | ok | ok | match |
| Q11 | 206 | - | - | 5106 | 4798 | - | - | match |
| Q12 | 538 | 666 | 1580 | 3368 | 3454 | ok | ok | match |
| Q13 | 1600 | 15750 | 2090 | 6351 | 12520 | ok | ok | match |
| Q14 | 785 | 773 | 1500 | 2122 | 2230 | ok | ok | DIFFER |
| Q15 | 801 | 5220 | 2990 | 3473 | 11468 | ok | rows 0/1 | match |
| Q16 | 342 | 794 | 769 | 3295 | 3393 | ok | ok | match |
| Q17 | 966 | 5670 | 4300 | - | - | ok | ok | - |
| Q18 | 1557 | 2580 | 3230 | 17245 | 21431 | ok | ok | match |
| Q19 | 764 | 885 | 2160 | 1873 | 2413 | ok | ok | DIFFER |
| Q20 | 895 | - | - | 5210 | 5702 | - | - | match |
| Q21 | 3191 | 5960 | 4560 | 26456 | 17820 | ok | ok | match |
| Q22 | 368 | 1190 | 900 | 2715 | 2061 | ok | ok | DIFFER |

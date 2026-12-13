### SF10

| Query | DuckDB | Velox CPU | Velox cuDF | Spark CPU | jitSparkSql | Velox CPU answer | Velox cuDF answer | jitSparkSql vs Spark |
|---|---|---|---|---|---|---|---|---|
| Q1 | 61 | 134 | 486 | 490 | 913 | ok | ok | DIFFER |
| Q3 | 117 | 542 | 249 | 1337 | 1263 | ok | ok | match |
| Q6 | 46 | 64 | 172 | 186 | 657 | ok | ok | DIFFER |
| Q12 | 109 | 137 | 330 | 773 | 1152 | ok | ok | match |

### SF100

| Query | DuckDB | Velox CPU | Velox cuDF | Spark CPU | jitSparkSql | Velox CPU answer | Velox cuDF answer | jitSparkSql vs Spark |
|---|---|---|---|---|---|---|---|---|
| Q1 | 456 | 935 | 1590 | 2695 | 3937 | ok | ok | DIFFER |
| Q3 | 866 | 1760 | 1310 | 9368 | 7838 | ok | ok | match |
| Q6 | 436 | 358 | 915 | 1010 | 3077 | ok | ok | DIFFER |
| Q12 | 550 | 643 | 1370 | 3601 | 3514 | ok | ok | match |


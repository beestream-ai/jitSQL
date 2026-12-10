package ai.beestream.jitexec.runtime;

import java.util.List;

/**
 * Rows of a query result. Values are {@code String} (string columns), {@code Long} (integers and counts),
 * {@code java.math.BigDecimal} (exact sums) or {@code Double} (averages).
 */
public record Result(List<String> columns, List<Object[]> rows) {
    public Result {
        columns = List.copyOf(columns);
        rows = List.copyOf(rows);
    }
}

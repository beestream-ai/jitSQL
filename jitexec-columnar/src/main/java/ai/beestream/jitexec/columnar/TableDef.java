package ai.beestream.jitexec.columnar;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** A table's name and its columns' logical types. */
public record TableDef(String name, List<ColumnDef> columns) {
    public record ColumnDef(String name, SqlType type) {
    }

    public TableDef {
        columns = List.copyOf(columns);
    }

    public ColumnDef column(String column) {
        for (ColumnDef c : columns) {
            if (c.name().equals(column)) {
                return c;
            }
        }
        throw new IllegalArgumentException("no column " + column + " in " + name);
    }

    public boolean has(String column) {
        return columns.stream().anyMatch(c -> c.name().equals(column));
    }

    /** Builds a table definition column by column. */
    public static Builder table(String name) {
        return new Builder(name);
    }

    public static final class Builder {
        private final String name;
        private final Map<String, ColumnDef> columns = new LinkedHashMap<>();

        Builder(String name) {
            this.name = name;
        }

        public Builder col(String column, SqlType type) {
            if (columns.put(column, new ColumnDef(column, type)) != null) {
                throw new IllegalArgumentException("column " + column + " twice in " + name);
            }
            return this;
        }

        public TableDef build() {
            return new TableDef(name, List.copyOf(columns.values()));
        }
    }
}

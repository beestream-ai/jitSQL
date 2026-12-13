package ai.beestream.jitsql.columnar;

import java.util.LinkedHashMap;
import java.util.Map;

/** Table definitions by name. */
public final class Catalog {
    private final Map<String, TableDef> tables = new LinkedHashMap<>();

    public Catalog add(TableDef t) {
        if (tables.put(t.name(), t) != null) {
            throw new IllegalArgumentException("table " + t.name() + " twice");
        }
        return this;
    }

    /** Every table, in the order they were added. */
    public java.util.Collection<TableDef> tables() {
        return java.util.Collections.unmodifiableCollection(tables.values());
    }

    public TableDef table(String name) {
        TableDef t = tables.get(name);
        if (t == null) {
            throw new IllegalArgumentException("no table " + name);
        }
        return t;
    }

    /** The table that defines {@code column}; column names are unique across tables, as in TPC-H. */
    public TableDef tableOf(String column) {
        TableDef found = null;
        for (TableDef t : tables.values()) {
            if (t.has(column)) {
                if (found != null) {
                    throw new IllegalArgumentException("column " + column + " is in " + found.name() + " and " + t.name());
                }
                found = t;
            }
        }
        if (found == null) {
            throw new IllegalArgumentException("no table has column " + column);
        }
        return found;
    }
}

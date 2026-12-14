/*
 * Copyright (c) 2026 Beestream Ltd.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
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

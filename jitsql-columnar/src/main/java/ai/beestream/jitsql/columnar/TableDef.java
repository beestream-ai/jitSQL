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

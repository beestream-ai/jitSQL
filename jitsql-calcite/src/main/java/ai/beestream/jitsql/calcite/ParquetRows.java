package ai.beestream.jitsql.calcite;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.Stream;

import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;

import ai.beestream.jitsql.columnar.TableDef;

/**
 * A jitSQL table's rows read one by one from its Parquet files, for the host engine's own path: values as
 * Calcite's internal ones ({@code INTEGER} and {@code DATE} as {@code int}, the date in days, {@code DECIMAL} as
 * {@link BigDecimal} at the column's scale, strings as {@link String}, NULL as null).
 */
public final class ParquetRows {
    private ParquetRows() {
    }

    /** Passes each row of the table in {@code dir} to {@code sink}. */
    public static void read(TableDef def, Path dir, Consumer<Object[]> sink) {
        List<TableDef.ColumnDef> cols = def.columns();
        try (Stream<Path> files = Files.list(dir)) {
            for (Path f : files.filter(p -> p.toString().endsWith(".parquet")).sorted().toList()) {
                try (ParquetReader<Group> r = ParquetReader.builder(new GroupReadSupport(), new org.apache.hadoop.fs.Path(f.toUri())).build()) {
                    for (Group g = r.read(); g != null; g = r.read()) {
                        Object[] row = new Object[cols.size()];
                        for (int i = 0; i < row.length; i++) {
                            row[i] = value(g, cols.get(i));
                        }
                        sink.accept(row);
                    }
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Object value(Group g, TableDef.ColumnDef c) {
        String n = c.name();
        if (g.getFieldRepetitionCount(n) == 0) {
            return null;
        }
        PrimitiveTypeName p = g.getType().getType(n).asPrimitiveType().getPrimitiveTypeName();
        return switch (c.type().kind()) {
            case INTEGER, DATE -> p == PrimitiveTypeName.INT64 ? Math.toIntExact(g.getLong(n, 0)) : g.getInteger(n, 0);
            case DECIMAL -> switch (p) {
                case DOUBLE -> BigDecimal.valueOf(g.getDouble(n, 0)).setScale(c.type().scale(), RoundingMode.HALF_UP);
                case INT32 -> BigDecimal.valueOf(g.getInteger(n, 0), c.type().scale());
                case INT64 -> BigDecimal.valueOf(g.getLong(n, 0), c.type().scale());
                default -> throw new UnsupportedOperationException("decimal stored as " + p + " in " + n);
            };
            case STRING -> g.getString(n, 0);
        };
    }
}

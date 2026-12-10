package ai.beestream.jitexec.columnar;

/**
 * The logical type of a column. Every value is carried on the device as an exact integer: an integer as
 * itself, a decimal unscaled ({@code value * 10^scale}), a date as days since 1970-01-01, and a string as its
 * code in the column's {@link Dictionary}.
 */
public record SqlType(Kind kind, int scale) {
    public enum Kind {
        INTEGER, DECIMAL, DATE, STRING
    }

    public static final SqlType INTEGER = new SqlType(Kind.INTEGER, 0);
    public static final SqlType DATE = new SqlType(Kind.DATE, 0);
    public static final SqlType STRING = new SqlType(Kind.STRING, 0);

    public SqlType {
        if (scale < 0 || scale > 18 || (kind != Kind.DECIMAL && scale != 0)) {
            throw new IllegalArgumentException(kind + " with scale " + scale);
        }
    }

    /** A decimal with {@code scale} digits after the point. */
    public static SqlType decimal(int scale) {
        return new SqlType(Kind.DECIMAL, scale);
    }

    public boolean isNumeric() {
        return kind == Kind.INTEGER || kind == Kind.DECIMAL;
    }

    @Override
    public String toString() {
        return kind == Kind.DECIMAL ? "decimal(" + scale + ")" : kind.name().toLowerCase(java.util.Locale.ROOT);
    }
}

package ai.beestream.jitexec.columnar;

/**
 * A column as it travels to the device: its logical type, its wire width, the range of its device values
 * ({@code [lo, hi]}, from the files' statistics) and, for strings, its dictionary.
 */
public record Column(String table, String name, SqlType type, WireType wire, long lo, long hi, Dictionary dictionary) {
    public Column {
        if (!wire.holds(lo, hi)) {
            throw new IllegalArgumentException(name + ": range [" + lo + ", " + hi + "] does not fit " + wire);
        }
        if ((type.kind() == SqlType.Kind.STRING) != (dictionary != null)) {
            throw new IllegalArgumentException(name + ": a string column needs a dictionary, and only it");
        }
    }
}

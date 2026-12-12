package ai.beestream.jitexec.expr;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.LocalDate;
import java.util.List;

import org.junit.jupiter.api.Test;

import ai.beestream.jitexec.columnar.Column;
import ai.beestream.jitexec.columnar.SqlType;
import ai.beestream.jitexec.columnar.WireType;

class CompositeKeyTest {
    final Column part = AggregateKernelTest.num("l_partkey", SqlType.INTEGER, 1, 2000);
    final Column supp = AggregateKernelTest.num("l_suppkey", SqlType.INTEGER, 1, 100);
    final Column psPart = new Column("partsupp", "ps_partkey", SqlType.INTEGER, WireType.I16, 1, 2000, null);
    final Column psSupp = new Column("partsupp", "ps_suppkey", SqlType.INTEGER, WireType.I8, 1, 100, null);
    final Column cost = new Column("partsupp", "ps_supplycost", SqlType.decimal(2), WireType.I32, 100, 100000, null);
    final Column table = new Column("partsupp", "$hash_ps_partkey_ps_suppkey", SqlType.INTEGER, WireType.I32, 0, 7999, null);

    @Test
    void hashProbeComparesBothKeysAndReadsThePayloadAtTheRow() {
        Inputs in = Inputs.builder().row(part).row(supp).hashProbe(List.of("l_partkey", "l_suppkey"), table, 14, List.of(psPart, psSupp), List.of(cost), false)
                .build();
        String open = in.gate(in.codegen(), null).open();
        assertTrue(open.contains("} else if ((c3.get(id) == c0.get(row)) && (c4.get(id) == c1.get(row))) {"), open);
        assertTrue(open.contains("if ((j0 >= 0)) {"), open);
        assertTrue(open.contains("int v2 = j0;"), open);
        assertTrue(open.contains("int v5 = c5.get(j0);"), open);
        assertEquals("v5", in.read("ps_supplycost"));
    }

    @Test
    void buildAndProbeHashAlike() {
        String h = HashBuildKernel.hash(List.of("a", "b"), 10);
        assertTrue(h.endsWith(">>> 54))"), h);
        assertEquals(h, HashBuildKernel.hash(List.of("a", "b"), 10));
    }

    @Test
    void yearOfStepsAtNewYear() {
        long lo = LocalDate.of(1992, 1, 1).toEpochDay();
        long hi = LocalDate.of(1994, 12, 31).toEpochDay();
        String y = Codegen.yearOf("d", lo, hi);
        assertEquals("(d >= " + LocalDate.of(1994, 1, 1).toEpochDay() + " ? 1994 : (d >= " + LocalDate.of(1993, 1, 1).toEpochDay() + " ? 1993 : 1992))", y);
    }
}

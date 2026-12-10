package ai.beestream.jitexec.expr;

import static ai.beestream.jitexec.expr.Expr.col;
import static ai.beestream.jitexec.expr.Expr.lt;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;

import org.junit.jupiter.api.Test;

import ai.beestream.jitexec.columnar.Column;
import ai.beestream.jitexec.columnar.SqlType;
import ai.beestream.jitexec.columnar.WireType;

class SemiAntiTest {
    final Column key = AggregateKernelTest.num("o_custkey", SqlType.INTEGER, 1, 1000);
    final Column date = AggregateKernelTest.num("o_orderdate", SqlType.DATE, 8000, 10000);
    final Column present = new Column("customer", "$present_c_custkey", SqlType.INTEGER, WireType.I8, 0, 1, null);

    @Test
    void antiPassesRowsOutOfRangeOrNotStored() {
        // The build's keys span [10, 500]: keys outside it have no match and pass.
        Inputs in = Inputs.builder().row(key).row(date).probe("o_custkey", 10, 500, present, 0, List.of(), true).build();
        Inputs.Gate g = in.gate(in.codegen(), lt(col("o_orderdate"), Expr.date("1995-01-01")));
        assertEquals("if (((c1.get(row) < 9131))) {\n"
                + "if (!(((c0.get(row) >= 10) && (c0.get(row) <= 500)) && (c2.get((c0.get(row) - 10)) != 0))) {\n", g.open());
        assertEquals("}\n}\n", g.close());
    }

    @Test
    void antiBringsInNoColumns() {
        assertThrows(IllegalArgumentException.class,
                () -> Inputs.builder().row(key).probe("o_custkey", 1, 1000, present, 0, List.of(date), true));
    }
}

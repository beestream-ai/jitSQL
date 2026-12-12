package ai.beestream.jitexec.expr;

import static ai.beestream.jitexec.expr.Expr.col;
import static ai.beestream.jitexec.expr.Expr.div;
import static ai.beestream.jitexec.expr.Expr.like;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.junit.jupiter.api.Test;

import ai.beestream.jitexec.columnar.Column;
import ai.beestream.jitexec.columnar.SqlType;

class LikeTest {
    @Test
    void patterns() {
        assertTrue(Expr.matches("PROMO BURNISHED COPPER", "PROMO%"));
        assertFalse(Expr.matches("STANDARD PROMO", "PROMO%"));
        assertTrue(Expr.matches("the special pending requests", "%special%requests%"));
        assertFalse(Expr.matches("requests that are special", "%special%requests%"));
        assertTrue(Expr.matches("abab", "a%b%ab"));
        assertFalse(Expr.matches("aab", "a%ab%b"));
        assertTrue(Expr.matches("aabb", "a%ab%b"));
        assertTrue(Expr.matches("forest green", "forest%"));
        assertFalse(Expr.matches("xx", "x%x%x"));
        assertTrue(Expr.matches("", "%"));
        assertTrue(Expr.matches("exact", "exact"));
        assertTrue(Expr.matches("STANDARD PROMO", "%PROMO"));
        assertTrue(Expr.matches("abc", "a_c"));
        assertFalse(Expr.matches("abbc", "a_c"));
        assertTrue(Expr.matches("", "%"));
        assertTrue(Expr.matches("special requests", "%special%requests%"));
        assertFalse(Expr.matches("requests special", "%special%requests%"));
    }

    @Test
    void likeBecomesTheMatchingCodes() {
        Column type = AggregateKernelTest.strCol("p_type", "STANDARD BRASS", "PROMO TIN", "ECONOMY TIN", "PROMO COPPER");
        Codegen cg = new Codegen(List.of(type), null);
        assertEquals("((c0.get(row) == 1) || (c0.get(row) == 3))", cg.condition(like(col("p_type"), "PROMO%")).src());
        assertEquals("false", cg.condition(like(col("p_type"), "LARGE%")).src());
    }

    @Test
    void divisionStaysOffTheDevice() {
        Column a = AggregateKernelTest.num("a", SqlType.INTEGER, 0, 10);
        Codegen cg = new Codegen(List.of(a), null);
        assertThrows(UnsupportedOperationException.class, () -> cg.number(div(col("a"), col("a"))));
    }
}

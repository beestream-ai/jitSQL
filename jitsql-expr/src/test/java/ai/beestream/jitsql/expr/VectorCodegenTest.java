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
package ai.beestream.jitsql.expr;

import static ai.beestream.jitsql.expr.Expr.add;
import static ai.beestream.jitsql.expr.Expr.and;
import static ai.beestream.jitsql.expr.Expr.between;
import static ai.beestream.jitsql.expr.Expr.coalesce;
import static ai.beestream.jitsql.expr.Expr.col;
import static ai.beestream.jitsql.expr.Expr.dec;
import static ai.beestream.jitsql.expr.Expr.eq;
import static ai.beestream.jitsql.expr.Expr.ge;
import static ai.beestream.jitsql.expr.Expr.gt;
import static ai.beestream.jitsql.expr.Expr.in;
import static ai.beestream.jitsql.expr.Expr.isNotNull;
import static ai.beestream.jitsql.expr.Expr.isNull;
import static ai.beestream.jitsql.expr.Expr.le;
import static ai.beestream.jitsql.expr.Expr.like;
import static ai.beestream.jitsql.expr.Expr.lit;
import static ai.beestream.jitsql.expr.Expr.lt;
import static ai.beestream.jitsql.expr.Expr.mul;
import static ai.beestream.jitsql.expr.Expr.ne;
import static ai.beestream.jitsql.expr.Expr.neg;
import static ai.beestream.jitsql.expr.Expr.not;
import static ai.beestream.jitsql.expr.Expr.or;
import static ai.beestream.jitsql.expr.Expr.str;
import static ai.beestream.jitsql.expr.Expr.sub;
import static ai.beestream.jitsql.expr.Expr.when;
import static ai.beestream.jitsql.expr.Expr.year;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.Dictionary;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.WireType;
import ai.beestream.jitsql.kernels.Params;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.api.types.arrays.ShortArray;

/** Host kernels with a vector prefilter keep exactly the rows of the scalar kernel, NULLs included. */
class VectorCodegenTest {
    static final int ROWS = 10_007;
    static final int THREADS = 7;

    static Dictionary dict(String... values) {
        Dictionary d = new Dictionary();
        for (String v : values) {
            d.add(v);
        }
        d.freeze();
        return d;
    }

    // Every wire width, nullable and not; NULL is stored as hi.
    static final Column A = new Column("t", "a", SqlType.INTEGER, WireType.I8, -5, 51, null, true);
    static final Column B = new Column("t", "b", SqlType.decimal(2), WireType.I16, 0, 20000, null);
    static final Column C = new Column("t", "c", SqlType.INTEGER, WireType.I32, -1_000_000, 1_000_001, null, true);
    static final Column D = new Column("t", "d", SqlType.INTEGER, WireType.I64, 0, 5_000_000_000L, null);
    static final Column S = new Column("t", "s", SqlType.STRING, WireType.I8, 0, 6, dict("AIR", "AIR REG", "MAIL", "RAIL", "SHIP", "TRUCK"), true);
    static final Column T = new Column("t", "day", SqlType.DATE, WireType.I16, 8000, 10600, null);
    static final List<Column> COLS = List.of(A, B, C, D, S, T);

    static Object[] arrays;
    static ExecutorService pool;

    @BeforeAll
    static void data() {
        Random r = new Random(7);
        ByteArray a = new ByteArray(ROWS);
        ShortArray b = new ShortArray(ROWS);
        IntArray c = new IntArray(ROWS);
        LongArray d = new LongArray(ROWS);
        ByteArray s = new ByteArray(ROWS);
        ShortArray t = new ShortArray(ROWS);
        for (int i = 0; i < ROWS; i++) {
            a.set(i, (byte) (r.nextInt(10) == 0 ? 51 : -5 + r.nextInt(56)));
            b.set(i, (short) r.nextInt(20001));
            c.set(i, r.nextInt(10) == 0 ? 1_000_001 : -1_000_000 + r.nextInt(2_000_001));
            d.set(i, (long) (r.nextDouble() * 5_000_000_000L));
            s.set(i, (byte) r.nextInt(7));
            t.set(i, (short) (8000 + r.nextInt(2601)));
        }
        arrays = new Object[] { a, b, c, d, s, t };
        pool = Executors.newFixedThreadPool(4);
    }

    @AfterAll
    static void stop() {
        pool.shutdown();
    }

    /** The count of rows passing {@code predicate}, with and without the prefilter; both must agree. */
    static void check(Expr predicate) {
        assumeTrue(VectorCodegen.ENABLED, "the Vector API is not available");
        AggregateKernel k = AggregateKernel.generate(new AggregateKernel.Spec(COLS, predicate, List.of(), List.of(col("b"))));
        VectorCodegen.Prefilter pre = VectorCodegen.prefilter(k.spec.inputs(), predicate, 1.0);
        assertNotNull(pre, "no prefilter for " + predicate);
        long[] scalar = run(new CpuKernel(k.className, k.source, "partial", null), k.slots);
        long[] vector = run(new CpuKernel(k.className, k.source, "partial", pre), k.slots);
        assertEquals(scalar[0], vector[0], "rows passing " + predicate);
        assertEquals(scalar[1], vector[1], "sum over rows passing " + predicate);
    }

    static long[] run(CpuKernel k, int slots) {
        LongArray lp = new LongArray(slots * THREADS);
        IntArray p = new IntArray(Params.SIZE);
        p.set(Params.ROWS, ROWS);
        p.set(Params.THREADS, THREADS);
        Object[] args = new Object[arrays.length + 2];
        System.arraycopy(arrays, 0, args, 0, arrays.length);
        args[arrays.length] = lp;
        args[arrays.length + 1] = p;
        k.run(pool, 4, THREADS, args);
        long[] out = new long[slots];
        for (int s = 0; s < slots; s++) {
            for (int t = 0; t < THREADS; t++) {
                out[s] += lp.get(s * THREADS + t);
            }
        }
        return out;
    }

    @Test
    void rangesOnEveryWidth() {
        check(and(ge(col("a"), lit(3)), lt(col("a"), lit(20))));
        check(between(col("b"), dec("10.00"), dec("50.50")));
        check(gt(col("c"), lit(250_000)));
        check(le(col("d"), lit(1_000_000_000L)));
        check(and(ge(col("day"), Expr.date("1995-01-01")), lt(col("day"), Expr.date("1996-01-01"))));
    }

    @Test
    void nullsMakeTestsUnknown() {
        check(not(gt(col("a"), lit(10))));
        check(or(lt(col("a"), lit(0)), gt(col("c"), lit(0))));
        check(not(or(lt(col("a"), lit(0)), gt(col("c"), lit(0)))));
        check(isNull(col("a")));
        check(and(isNotNull(col("c")), ne(col("a"), lit(7))));
        check(gt(coalesce(col("a"), lit(100)), lit(40)));
    }

    @Test
    void stringsThroughTheirCodes() {
        check(eq(col("s"), str("MAIL")));
        check(not(eq(col("s"), str("MAIL"))));
        check(in(col("s"), str("AIR"), str("AIR REG"), str("NOPE")));
        check(like(col("s"), "%AIL"));
    }

    @Test
    void arithmeticRescalesAndWidens() {
        check(gt(mul(col("a"), col("b")), dec("100.00")));
        check(lt(add(col("c"), mul(col("d"), lit(3))), lit(4_000_000_000L)));
        check(gt(sub(lit(10), col("a")), neg(col("a"))));
        check(eq(year(col("day")), lit(1996)));
        check(gt(when(gt(col("a"), lit(10)), col("b"), dec("1.5")), dec("75.00")));
        check(lt(sub(col("day"), lit(30)), Expr.date("1993-06-01")));
    }
}

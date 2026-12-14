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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Kernel bytecode kept on disk, so a later JVM loads it instead of compiling it again. */
class KernelCompilerTest {
    @TempDir
    Path dir;

    @AfterEach
    void noDiskCache() {
        KernelCompiler.useDiskCache(null);
    }

    static Generated kernel(int value) {
        return new Generated("Cached", "put", List.of("IntArray"), List.of("a"), "        a.set(0, " + value + ");\n");
    }

    @Test
    void aSecondLoadReadsTheBytecodeFromDisk() throws Exception {
        KernelCompiler.useDiskCache(dir);
        Generated k = kernel(41);
        var before = KernelCompiler.stats();
        KernelCompiler.compile(AggregateKernel.PACKAGE + "." + k.className, k.source);
        var compiled = KernelCompiler.stats();
        assertEquals(before.compiled() + 1, compiled.compiled());
        try (var entries = Files.list(dir)) {
            assertEquals(1, entries.filter(Files::isDirectory).count());
        }

        // A new JVM: nothing loaded yet, the same cache directory.
        KernelCompiler.useDiskCache(dir);
        Class<?> c = KernelCompiler.compile(AggregateKernel.PACKAGE + "." + k.className, k.source);
        var loaded = KernelCompiler.stats();
        assertEquals(compiled.compiled(), loaded.compiled());
        assertEquals(compiled.fromDisk() + 1, loaded.fromDisk());
        var a = new uk.ac.manchester.tornado.api.types.arrays.IntArray(1);
        c.getMethod("put", uk.ac.manchester.tornado.api.KernelContext.class, uk.ac.manchester.tornado.api.types.arrays.IntArray.class)
                .invoke(null, null, a);
        assertEquals(41, a.get(0));
    }

    @Test
    void entriesAreKeyedBySource() {
        assertNotEquals(KernelCompiler.key(kernel(1).source), KernelCompiler.key(kernel(2).source));
        assertEquals(KernelCompiler.key(kernel(1).source), KernelCompiler.key(kernel(1).source));
    }

    @Test
    void anUnwritableCacheOnlyCostsTheCache() throws Exception {
        Path file = Files.writeString(dir.resolve("not-a-directory"), "x");
        KernelCompiler.useDiskCache(file);
        Generated k = kernel(7);
        assertTrue(KernelCompiler.compile(AggregateKernel.PACKAGE + "." + k.className, k.source) != null);
    }
}

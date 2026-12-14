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

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;

import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.TaskGraph;

/**
 * A generated kernel class: one static kernel method, plus a static {@code add(TaskGraph, String,
 * KernelContext, Object[])} that adds it as a task over its arguments. The class is named after a hash of its
 * source and compiled on first use.
 */
public final class Generated {
    public final String className;
    public final String source;
    /** Java array class names of the kernel's parameters after the {@code KernelContext}. */
    public final List<String> params;
    private final String method;
    private Method add;
    private CpuKernel cpu;
    private VectorCodegen.Prefilter prefilter;

    /** {@code body} is the kernel method's body; its parameters are {@code ctx} then {@code names} of {@code types}. */
    public Generated(String prefix, String method, List<String> types, List<String> names, String body) {
        this.params = List.copyOf(types);
        this.method = method;
        StringBuilder decl = new StringBuilder("KernelContext ctx");
        StringBuilder casts = new StringBuilder("ctx");
        for (int i = 0; i < types.size(); i++) {
            decl.append(", ").append(types.get(i)).append(' ').append(names.get(i));
            casts.append(", (").append(types.get(i)).append(") a[").append(i).append(']');
        }
        String placeholder = "__CLASS__";
        String src = "package " + AggregateKernel.PACKAGE + ";\n\n"
                + "import uk.ac.manchester.tornado.api.KernelContext;\n"
                + "import uk.ac.manchester.tornado.api.TaskGraph;\n"
                + "import uk.ac.manchester.tornado.api.types.arrays.*;\n\n"
                + "public final class " + placeholder + " {\n"
                + "    public static void " + method + "(" + decl + ") {\n"
                + body
                + "    }\n\n"
                + "    public static void add(TaskGraph g, String name, KernelContext ctx, Object[] a) {\n"
                + "        g.task(name, " + placeholder + "::" + method + ", " + casts + ");\n"
                + "    }\n"
                + "}\n";
        this.className = prefix + hash(src);
        this.source = src.replace(placeholder, className);
    }

    /** The kernel compiled for the host, on first use. */
    public synchronized CpuKernel cpu() {
        if (cpu == null) {
            cpu = new CpuKernel(className, source, method, prefilter);
        }
        return cpu;
    }

    /**
     * Lets the host kernel test {@code predicate}'s row-local conjuncts over {@code inputs} with vector
     * instructions before its body. Only for a kernel whose loop over rows does nothing for a row that fails them.
     */
    public Generated withPrefilter(Inputs inputs, Expr predicate) {
        this.prefilter = VectorCodegen.prefilter(inputs, predicate);
        return this;
    }

    static String hash(String s) {
        try {
            byte[] d = MessageDigest.getInstance("SHA-1").digest(s.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(d, 0, 8);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Compiles the class if needed and adds the kernel to {@code g} as task {@code name} over {@code args}. */
    public void addTo(TaskGraph g, String name, KernelContext ctx, Object... args) {
        if (args.length != params.size()) {
            throw new IllegalArgumentException(args.length + " arguments for " + params.size() + " parameters");
        }
        try {
            if (add == null) {
                Class<?> k = KernelCompiler.compile(AggregateKernel.PACKAGE + "." + className, source);
                add = k.getMethod("add", TaskGraph.class, String.class, KernelContext.class, Object[].class);
            }
            add.invoke(null, g, name, ctx, args);
        } catch (NoSuchMethodException | IllegalAccessException e) {
            throw new IllegalStateException(e);
        } catch (InvocationTargetException e) {
            throw new IllegalStateException(e.getCause());
        }
    }
}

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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.io.OutputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.CodeSource;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Stream;

import javax.tools.DiagnosticCollector;
import javax.tools.FileObject;
import javax.tools.ForwardingJavaFileManager;
import javax.tools.JavaCompiler;
import javax.tools.JavaFileManager;
import javax.tools.JavaFileObject;
import javax.tools.SimpleJavaFileObject;
import javax.tools.StandardJavaFileManager;
import javax.tools.ToolProvider;

import uk.ac.manchester.tornado.api.KernelContext;

/**
 * Compiles generated kernel source in memory with the JDK compiler and loads it. Classes are cached by source
 * text, so the same kernel compiles once per JVM, and their bytecode is kept on disk, so it compiles once per
 * machine: a later JVM preparing the same query loads it instead of running javac. TornadoVM then compiles the
 * bytecode for the device once per execution plan.
 *
 * <p>System properties:
 * <ul>
 * <li>{@code jitsql.kernelCache}: the directory of the disk cache, by default {@code ~/.cache/jitsql/kernels};
 * {@code off} turns it off. Entries are keyed by a hash of the source and the JDK version, so they never go
 * stale; deleting the directory is always safe.
 * <li>{@code jitsql.dumpKernels}: a directory to write every compiled source to.
 * </ul>
 */
public final class KernelCompiler {
    private static final Map<String, Class<?>> CACHE = new ConcurrentHashMap<>();
    private static volatile Path disk = diskCache();
    private static final LongAdder COMPILED = new LongAdder();
    private static final LongAdder COMPILE_NANOS = new LongAdder();
    private static final LongAdder FROM_DISK = new LongAdder();
    private static volatile boolean diskWarned;

    private static JavaCompiler javac;
    private static StandardJavaFileManager standard;
    private static String kernelClassPath;

    private KernelCompiler() {
    }

    /** The jars (or class directories) of jitSQL's kernel module and of TornadoVM's API: their paths, sizes and times. */
    private static final String BUILDS = build(KernelCompiler.class) + "|" + build(KernelContext.class);

    private static String build(Class<?> type) {
        try {
            CodeSource cs = type.getProtectionDomain().getCodeSource();
            if (cs == null || cs.getLocation() == null) {
                return "?";
            }
            Path p = Path.of(cs.getLocation().toURI());
            return p + ":" + (Files.isRegularFile(p) ? Files.size(p) + ":" + Files.getLastModifiedTime(p).toMillis() : "dir");
        } catch (Exception e) {
            return "?";
        }
    }

    /** Kernels compiled with javac in this JVM, the time they took, and kernels loaded from the disk cache. */
    public record Stats(long compiled, double compileMs, long fromDisk) {
    }

    public static Stats stats() {
        return new Stats(COMPILED.sum(), COMPILE_NANOS.sum() / 1e6, FROM_DISK.sum());
    }

    /** Returns the class {@code className} compiled from {@code source}. */
    public static Class<?> compile(String className, String source) {
        return CACHE.computeIfAbsent(source, s -> load(className, s));
    }

    private static Class<?> load(String className, String source) {
        dump(className, source);
        Path d = disk;
        Path entry = d == null ? null : d.resolve(key(source));
        Map<String, byte[]> classes = entry == null ? null : read(entry);
        if (classes != null && classes.containsKey(className)) {
            FROM_DISK.increment();
        } else {
            long t0 = System.nanoTime();
            classes = javac(className, source);
            COMPILE_NANOS.add(System.nanoTime() - t0);
            COMPILED.increment();
            if (entry != null) {
                write(entry, classes);
            }
        }
        MemoryClassLoader loader = new MemoryClassLoader(classes, KernelCompiler.class.getClassLoader());
        try {
            return loader.loadClass(className);
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Uses {@code dir} as the disk cache ({@code null}: none) and forgets the classes loaded so far; for tests. */
    static void useDiskCache(Path dir) {
        disk = dir;
        CACHE.clear();
    }

    private static Path diskCache() {
        String p = System.getProperty("jitsql.kernelCache");
        if ("off".equals(p)) {
            return null;
        }
        return p != null && !p.isEmpty() ? Path.of(p) : Path.of(System.getProperty("user.home"), ".cache", "jitsql", "kernels");
    }

    /**
     * The disk cache key: the source, the JDK that compiled it (whose class file version the bytecode has), and
     * the builds of jitSQL and TornadoVM it links against, so an upgrade never loads bytecode linked to old classes.
     */
    static String key(String source) {
        try {
            MessageDigest d = MessageDigest.getInstance("SHA-256");
            d.update(Runtime.version().toString().getBytes(StandardCharsets.UTF_8));
            d.update((byte) 0);
            d.update(BUILDS.getBytes(StandardCharsets.UTF_8));
            d.update((byte) 0);
            d.update(source.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(d.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** The classes of a cache entry, or null if it is missing or unreadable. */
    private static Map<String, byte[]> read(Path entry) {
        if (!Files.isDirectory(entry)) {
            return null;
        }
        Map<String, byte[]> classes = new HashMap<>();
        try (Stream<Path> files = Files.list(entry)) {
            for (Path f : (Iterable<Path>) files::iterator) {
                String name = f.getFileName().toString();
                if (name.endsWith(".class")) {
                    classes.put(name.substring(0, name.length() - ".class".length()), Files.readAllBytes(f));
                }
            }
        } catch (IOException e) {
            return null;
        }
        return classes.isEmpty() ? null : classes;
    }

    /**
     * Writes a cache entry into a private directory, then renames it into place, so readers see an entry whole
     * or not at all and concurrent JVMs writing the same entry do not interfere. Failures only cost the cache.
     */
    private static void write(Path entry, Map<String, byte[]> classes) {
        Path tmp = null;
        try {
            Files.createDirectories(entry.getParent());
            tmp = Files.createTempDirectory(entry.getParent(), entry.getFileName() + ".tmp");
            for (Map.Entry<String, byte[]> c : classes.entrySet()) {
                Files.write(tmp.resolve(c.getKey() + ".class"), c.getValue());
            }
            Files.move(tmp, entry, StandardCopyOption.ATOMIC_MOVE);
            tmp = null;
        } catch (IOException e) {
            if (!Files.isDirectory(entry) && !diskWarned) {
                diskWarned = true;
                System.err.println("jitSQL: kernel cache " + entry.getParent() + " not written: " + e);
            }
        } finally {
            if (tmp != null) {
                try (Stream<Path> files = Files.walk(tmp)) {
                    files.sorted(Comparator.reverseOrder()).forEach(f -> f.toFile().delete());
                } catch (IOException ignored) {
                    // a leftover temporary directory is harmless
                }
            }
        }
    }

    private static void dump(String className, String source) {
        String dump = System.getProperty("jitsql.dumpKernels");
        if (dump != null) {
            try {
                Path dir = Path.of(dump);
                Files.createDirectories(dir);
                Files.writeString(dir.resolve(className.substring(className.lastIndexOf('.') + 1) + ".java"), source);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    /**
     * Compiles one kernel. Kernels only use TornadoVM's API and this module, so javac gets just those two
     * locations, not the application's whole class path, and one file manager is kept for all compiles: both
     * save javac from opening every jar again. A source that needs more is compiled again with the full class
     * path.
     */
    private static synchronized Map<String, byte[]> javac(String className, String source) {
        if (javac == null) {
            javac = ToolProvider.getSystemJavaCompiler();
            if (javac == null) {
                throw new IllegalStateException("jitSQL needs a JDK with the jdk.compiler module to compile kernels");
            }
            standard = javac.getStandardFileManager(null, null, StandardCharsets.UTF_8);
            Set<String> entries = new LinkedHashSet<>();
            addLocation(entries, KernelContext.class);
            addLocation(entries, KernelCompiler.class);
            kernelClassPath = String.join(File.pathSeparator, entries);
        }
        DiagnosticCollector<JavaFileObject> diagnostics = new DiagnosticCollector<>();
        Map<String, byte[]> classes = javac(className, source, kernelClassPath, diagnostics);
        if (classes == null) {
            diagnostics = new DiagnosticCollector<>();
            classes = javac(className, source, fullClassPath(), diagnostics);
        }
        if (classes == null) {
            throw new IllegalStateException("kernel compilation failed: " + diagnostics.getDiagnostics() + "\n" + source);
        }
        return classes;
    }

    private static Map<String, byte[]> javac(String className, String source, String classPath, DiagnosticCollector<JavaFileObject> diagnostics) {
        MemoryFileManager files = new MemoryFileManager(standard);
        List<String> options = source.contains("import jdk.incubator.vector")
                ? List.of("-classpath", classPath, "-proc:none", "-g:none", "--add-modules", "jdk.incubator.vector")
                : List.of("-classpath", classPath, "-proc:none", "-g:none");
        JavaFileObject unit = new SourceFile(className, source);
        boolean ok;
        try {
            ok = javac.getTask(null, files, diagnostics, options, null, List.of(unit)).call();
        } catch (RuntimeException | StackOverflowError e) {
            // javac itself failed, as on a very deep generated expression: say so rather than give empty diagnostics.
            throw new IllegalStateException("javac failed on kernel " + className + " (" + source.length() + " chars of source): " + e, e);
        }
        if (!ok) {
            return null;
        }
        Map<String, byte[]> classes = new HashMap<>();
        files.classes.forEach((n, f) -> classes.put(n, f.bytes.toByteArray()));
        return classes;
    }

    private static String fullClassPath() {
        Set<String> entries = new LinkedHashSet<>();
        addLocation(entries, KernelContext.class);
        addLocation(entries, KernelCompiler.class);
        for (String property : new String[] { "java.class.path", "jdk.module.path", "jdk.module.upgrade.path" }) {
            String value = System.getProperty(property);
            if (value != null && !value.isEmpty()) {
                for (String e : value.split(File.pathSeparator)) {
                    entries.add(e);
                }
            }
        }
        return String.join(File.pathSeparator, entries);
    }

    private static void addLocation(Set<String> entries, Class<?> type) {
        CodeSource source = type.getProtectionDomain().getCodeSource();
        if (source != null && source.getLocation() != null) {
            try {
                entries.add(new File(source.getLocation().toURI()).getPath());
            } catch (URISyntaxException | IllegalArgumentException ignored) {
                // Not a file location (for example a jrt: URL); the system properties cover it.
            }
        }
    }

    private static final class SourceFile extends SimpleJavaFileObject {
        private final String source;

        SourceFile(String className, String source) {
            super(URI.create("string:///" + className.replace('.', '/') + Kind.SOURCE.extension), Kind.SOURCE);
            this.source = source;
        }

        @Override
        public CharSequence getCharContent(boolean ignoreEncodingErrors) {
            return source;
        }
    }

    private static final class ClassFile extends SimpleJavaFileObject {
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();

        ClassFile(String className) {
            super(URI.create("mem:///" + className.replace('.', '/') + Kind.CLASS.extension), Kind.CLASS);
        }

        @Override
        public OutputStream openOutputStream() {
            return bytes;
        }
    }

    private static final class MemoryFileManager extends ForwardingJavaFileManager<JavaFileManager> {
        final Map<String, ClassFile> classes = new HashMap<>();

        MemoryFileManager(JavaFileManager delegate) {
            super(delegate);
        }

        @Override
        public JavaFileObject getJavaFileForOutput(Location location, String className, JavaFileObject.Kind kind, FileObject sibling) {
            ClassFile file = new ClassFile(className);
            classes.put(className, file);
            return file;
        }
    }

    private static final class MemoryClassLoader extends ClassLoader {
        private final Map<String, byte[]> classes;

        MemoryClassLoader(Map<String, byte[]> classes, ClassLoader parent) {
            super(parent);
            this.classes = new HashMap<>(classes);
        }

        @Override
        protected Class<?> findClass(String name) throws ClassNotFoundException {
            byte[] bytes = classes.get(name);
            if (bytes == null) {
                throw new ClassNotFoundException(name);
            }
            return defineClass(name, bytes, 0, bytes.length);
        }

        /** TornadoVM reads kernel bytecode as a class-file resource of the declaring class's loader. */
        @Override
        public InputStream getResourceAsStream(String name) {
            if (name.endsWith(".class")) {
                byte[] bytes = classes.get(name.substring(0, name.length() - ".class".length()).replace('/', '.'));
                if (bytes != null) {
                    return new ByteArrayInputStream(bytes);
                }
            }
            return super.getResourceAsStream(name);
        }
    }
}

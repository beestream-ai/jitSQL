package ai.beestream.jitexec.expr;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.security.CodeSource;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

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
 * Compiles generated kernel source in memory with the JDK compiler and loads it. With the system property
 * {@code jitexec.dumpKernels} set to a directory, each source is also written there. Classes are
 * cached by source text, so the same query shape compiles once per JVM; TornadoVM then compiles
 * the bytecode for the device once per execution plan.
 */
public final class KernelCompiler {
    private static final Map<String, Class<?>> CACHE = new ConcurrentHashMap<>();

    private KernelCompiler() {
    }

    /** Returns the class {@code className} compiled from {@code source}. */
    public static Class<?> compile(String className, String source) {
        return CACHE.computeIfAbsent(source, s -> doCompile(className, s));
    }

    private static Class<?> doCompile(String className, String source) {
        String dump = System.getProperty("jitexec.dumpKernels");
        if (dump != null) {
            try {
                java.nio.file.Path dir = java.nio.file.Path.of(dump);
                java.nio.file.Files.createDirectories(dir);
                java.nio.file.Files.writeString(dir.resolve(className.substring(className.lastIndexOf('.') + 1) + ".java"), source);
            } catch (java.io.IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        }
        JavaCompiler javac = ToolProvider.getSystemJavaCompiler();
        if (javac == null) {
            throw new IllegalStateException("jitexec needs a JDK with the jdk.compiler module to compile kernels");
        }
        DiagnosticCollector<JavaFileObject> diagnostics = new DiagnosticCollector<>();
        StandardJavaFileManager standard = javac.getStandardFileManager(diagnostics, null, null);
        MemoryFileManager files = new MemoryFileManager(standard);
        List<String> options = List.of("-classpath", classPath(), "-proc:none", "-g:none");
        JavaFileObject unit = new SourceFile(className, source);
        boolean ok = javac.getTask(null, files, diagnostics, options, null, List.of(unit)).call();
        if (!ok) {
            throw new IllegalStateException("kernel compilation failed: " + diagnostics.getDiagnostics() + "\n" + source);
        }
        MemoryClassLoader loader = new MemoryClassLoader(files.classes, KernelCompiler.class.getClassLoader());
        try {
            return loader.loadClass(className);
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String classPath() {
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
        private final Map<String, ClassFile> classes;

        MemoryClassLoader(Map<String, ClassFile> classes, ClassLoader parent) {
            super(parent);
            this.classes = new HashMap<>(classes);
        }

        @Override
        protected Class<?> findClass(String name) throws ClassNotFoundException {
            ClassFile file = classes.get(name);
            if (file == null) {
                throw new ClassNotFoundException(name);
            }
            byte[] bytes = file.bytes.toByteArray();
            return defineClass(name, bytes, 0, bytes.length);
        }

        /** TornadoVM reads kernel bytecode as a class-file resource of the declaring class's loader. */
        @Override
        public InputStream getResourceAsStream(String name) {
            if (name.endsWith(".class")) {
                ClassFile file = classes.get(name.substring(0, name.length() - ".class".length()).replace('/', '.'));
                if (file != null) {
                    return new ByteArrayInputStream(file.bytes.toByteArray());
                }
            }
            return super.getResourceAsStream(name);
        }
    }
}

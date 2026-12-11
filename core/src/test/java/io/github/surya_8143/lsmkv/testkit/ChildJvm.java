package io.github.surya_8143.lsmkv.testkit;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/** Starts another JVM running a test-classpath main class, for tests that need a separate process. */
public final class ChildJvm {

    private ChildJvm() {}

    /**
     * Starts {@code main} in a new JVM with this JVM's java binary and class path. Its stderr is merged
     * into stdout, which the caller must drain.
     */
    public static Process start(Class<?> main, String... args) throws IOException {
        return start(List.of(), main, args);
    }

    /** Like {@link #start(Class, String...)}, with extra JVM options such as {@code -Dname=value}. */
    public static Process start(List<String> jvmOptions, Class<?> main, String... args) throws IOException {
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        command.add("-Xmx256m");
        command.addAll(jvmOptions);
        command.add("-cp");
        command.add(System.getProperty("java.class.path"));
        command.add(main.getName());
        command.addAll(List.of(args));
        return new ProcessBuilder(command).redirectErrorStream(true).start();
    }
}

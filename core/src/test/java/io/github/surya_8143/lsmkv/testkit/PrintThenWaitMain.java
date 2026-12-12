package io.github.surya_8143.lsmkv.testkit;

import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * A child process for {@code CrashHarnessTest}: prints {@code line 0 .. line n-1} to stdout, then
 * creates the file {@code args[0]} to say so, then waits to be killed.
 * {@code PrintThenWaitMain <marker file> <n>}.
 */
public final class PrintThenWaitMain {

    private PrintThenWaitMain() {}

    /** Entry point. */
    public static void main(String[] args) throws IOException, InterruptedException {
        PrintStream out = new PrintStream(new FileOutputStream(FileDescriptor.out), true, StandardCharsets.UTF_8);
        int n = Integer.parseInt(args[1]);
        for (int i = 0; i < n; i++) {
            out.println("line " + i);
        }
        Files.createFile(Path.of(args[0]));
        Thread.sleep(120_000);
    }
}

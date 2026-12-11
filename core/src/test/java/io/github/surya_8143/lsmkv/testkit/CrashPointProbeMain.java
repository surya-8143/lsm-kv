package io.github.surya_8143.lsmkv.testkit;

import io.github.surya_8143.lsmkv.testing.CrashPoints;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;

/** Child-process probe for {@link CrashPoints}: hits the point {@code "probe"} five times, printing before each hit. */
public final class CrashPointProbeMain {

    private CrashPointProbeMain() {}

    /** Entry point; no arguments. */
    public static void main(String[] args) {
        PrintStream out = new PrintStream(new FileOutputStream(FileDescriptor.out), true, StandardCharsets.UTF_8);
        for (int i = 0; i < 5; i++) {
            out.println("before " + i);
            CrashPoints.hit("probe");
        }
        out.println("finished");
    }
}

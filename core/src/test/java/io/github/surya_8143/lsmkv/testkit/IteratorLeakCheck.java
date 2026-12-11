package io.github.surya_8143.lsmkv.testkit;

import io.github.surya_8143.lsmkv.LsmStore;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * Fails any JUnit test that leaves a scan iterator open: an unclosed iterator pins its tables (and on
 * Windows keeps their files from being deleted). Registered for every test class through
 * {@code META-INF/services} with extension autodetection enabled in {@code junit-platform.properties}.
 *
 * <p>It compares {@link LsmStore#openIteratorsForTesting()} before and after each test, so it doesn't
 * depend on when the garbage collector runs. Tests run one at a time in a JVM, so the count isn't
 * disturbed by other tests.
 */
public final class IteratorLeakCheck implements BeforeEachCallback, AfterEachCallback {

    private static final ExtensionContext.Namespace NAMESPACE = ExtensionContext.Namespace.create(IteratorLeakCheck.class);
    private static final String BEFORE = "openIteratorsBefore";

    @Override
    public void beforeEach(ExtensionContext context) {
        context.getStore(NAMESPACE).put(BEFORE, LsmStore.openIteratorsForTesting());
    }

    @Override
    public void afterEach(ExtensionContext context) {
        long before = context.getStore(NAMESPACE).get(BEFORE, Long.class);
        long after = LsmStore.openIteratorsForTesting();
        if (after != before) {
            throw new AssertionError("%s left %d scan iterator(s) open; close every iterator, e.g. with try-with-resources"
                    .formatted(context.getDisplayName(), after - before));
        }
    }
}

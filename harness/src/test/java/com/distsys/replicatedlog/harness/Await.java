package com.distsys.replicatedlog.harness;

import java.time.Duration;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.fail;

/**
 * "Eventually" assertions for asynchronous replication: wait only as long as needed, up to a limit.
 * Use instead of a fixed Thread.sleep, which is either flaky (too short) or slow (too long).
 */
final class Await {

    private static final long POLL_INTERVAL_MS = 10;

    private Await() {
    }

    /**
     * Returns as soon as {@code condition} holds; fails the test if it still doesn't after {@code timeout}.
     * {@code description} is evaluated only on failure, so it can show the state at that moment
     * (e.g. the nodes' current lists), not the state before waiting.
     * Exceptions thrown by the condition propagate at once: they are test bugs, not "not true yet".
     */
    static void awaitUntil(BooleanSupplier condition, Duration timeout, Supplier<String> description) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() - deadline >= 0) {
                /* One last check: the condition may have become true during the final sleep */
                if (condition.getAsBoolean()) {
                    return;
                }
                fail(description.get() + " (not true within " + timeout.toMillis() + "ms)");
            }
            try {
                Thread.sleep(POLL_INTERVAL_MS);
            }
            catch (InterruptedException e) {
                /* Restore interrupted indication before doing anything else */
                Thread.currentThread().interrupt();
                fail("Interrupted while waiting for: " + description.get(), e);
            }
        }
    }
}

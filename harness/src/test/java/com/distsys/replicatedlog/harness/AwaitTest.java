package com.distsys.replicatedlog.harness;

import org.junit.jupiter.api.Test;
import org.opentest4j.AssertionFailedError;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.distsys.replicatedlog.harness.Await.awaitUntil;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The helper every convergence test relies on, so it gets its own tests
 */
public class AwaitTest {

    @Test
    void returnsImmediatelyWhenConditionAlreadyHolds() {
        long start = System.nanoTime();

        awaitUntil(() -> true, Duration.ofSeconds(5), () -> "never shown");

        assertTrue(elapsedMs(start) < 20, "should not sleep when already true, took " + elapsedMs(start) + "ms");
    }

    @Test
    void returnsSoonAfterConditionBecomesTrue() {
        AtomicBoolean flag = new AtomicBoolean();
        CompletableFuture.runAsync(() -> flag.set(true), CompletableFuture.delayedExecutor(200, TimeUnit.MILLISECONDS));
        long start = System.nanoTime();

        awaitUntil(flag::get, Duration.ofSeconds(5), () -> "flag never set");

        long elapsed = elapsedMs(start);
        assertTrue(elapsed >= 150 && elapsed < 1000, "should return shortly after ~200ms, took " + elapsed + "ms");
    }

    @Test
    void failsAfterTimeoutWithCurrentStateInMessage() {
        AtomicInteger attempts = new AtomicInteger();
        long start = System.nanoTime();

        AssertionFailedError error = assertThrows(AssertionFailedError.class, () -> awaitUntil(
                () -> attempts.incrementAndGet() < 0,
                Duration.ofMillis(200),
                () -> "never true after " + attempts.get() + " checks"));

        long elapsed = elapsedMs(start);
        assertTrue(elapsed >= 200 && elapsed < 1000, "should fail at about the timeout, took " + elapsed + "ms");
        /* The description saw the state at failure time: many checks, not 0 */
        assertTrue(error.getMessage().startsWith("never true after "), error.getMessage());
        assertFalse(error.getMessage().startsWith("never true after 0 "), error.getMessage());
        assertTrue(error.getMessage().contains("200ms"), error.getMessage());
    }

    @Test
    void descriptionIsNotEvaluatedWhenConditionPasses() {
        AtomicInteger descriptionCalls = new AtomicInteger();
        AtomicInteger checks = new AtomicInteger();

        awaitUntil(() -> checks.incrementAndGet() >= 3, Duration.ofSeconds(5), () -> {
            descriptionCalls.incrementAndGet();
            return "unused";
        });

        assertEquals(0, descriptionCalls.get());
    }

    @Test
    void exceptionFromConditionPropagatesImmediately() {
        long start = System.nanoTime();

        assertThrows(IllegalStateException.class, () -> awaitUntil(() -> {
            throw new IllegalStateException("bug in the test");
        }, Duration.ofSeconds(5), () -> "unused"));

        assertTrue(elapsedMs(start) < 1000, "should not wait for the timeout");
    }

    private static long elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }
}

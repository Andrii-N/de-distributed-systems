package com.distsys.replicatedlog.harness;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.opentest4j.AssertionFailedError;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static com.distsys.replicatedlog.harness.Await.awaitUntil;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * PrefixInvariant on its own, with fake sources instead of a cluster
 */
@Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class PrefixInvariantTest {

    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final int ENOUGH_SAMPLES = 20;

    @Test
    void isPrefixAcceptsOnlyAnUnbrokenRunFromOne() {
        assertTrue(PrefixInvariant.isPrefix(List.of()));
        assertTrue(PrefixInvariant.isPrefix(List.of(1L)));
        assertTrue(PrefixInvariant.isPrefix(List.of(1L, 2L, 3L)));

        assertFalse(PrefixInvariant.isPrefix(List.of(2L)), "missing 1");
        assertFalse(PrefixInvariant.isPrefix(List.of(1L, 3L)), "gap");
        assertFalse(PrefixInvariant.isPrefix(List.of(2L, 1L)), "reordered");
        assertFalse(PrefixInvariant.isPrefix(List.of(1L, 1L)), "duplicate");
    }

    @Test
    void growingPrefixPasses() {
        AtomicInteger calls = new AtomicInteger();
        PrefixInvariant invariant = watch(() -> Messages.prefix(Math.min(calls.incrementAndGet() / 10, 5)));
        waitForSamples(invariant);

        assertDoesNotThrow(invariant::assertNoViolation);
    }

    /* The point of sampling: a gap that shows only for a moment must still be reported */
    @Test
    void reportsAGapThatShowsOnlyOnce() {
        AtomicInteger calls = new AtomicInteger();
        PrefixInvariant invariant = watch(() -> calls.incrementAndGet() == 3 ? List.of(1L, 3L) : List.of(1L));
        waitForSamples(invariant);

        AssertionFailedError e = assertThrows(AssertionFailedError.class, invariant::assertNoViolation);
        assertTrue(e.getMessage().contains("node showed [1, 3]"), e.getMessage());
    }

    @Test
    void reportsReordering() {
        PrefixInvariant invariant = watch(() -> List.of(2L, 1L));
        waitForSamples(invariant);

        AssertionFailedError e = assertThrows(AssertionFailedError.class, invariant::assertNoViolation);
        assertTrue(e.getMessage().contains("[2, 1]"), e.getMessage());
    }

    @Test
    void keepsTheFirstViolationAndTheContextAtThatMoment() {
        AtomicInteger calls = new AtomicInteger();
        AtomicInteger contextCalls = new AtomicInteger();
        PrefixInvariant invariant = new PrefixInvariant(
                Map.of("node", () -> calls.incrementAndGet() == 1 ? List.of(1L, 3L) : List.of(5L)),
                () -> "seed=7, context call " + contextCalls.incrementAndGet());
        waitForSamples(invariant);

        AssertionFailedError e = assertThrows(AssertionFailedError.class, invariant::assertNoViolation);
        assertTrue(e.getMessage().contains("[1, 3]"), "first violation kept: " + e.getMessage());
        assertTrue(e.getMessage().contains("seed=7, context call 1"), "context evaluated once, at the violation: " + e.getMessage());
    }

    @Test
    void namesTheSourceThatBrokeTheInvariant() {
        PrefixInvariant invariant = new PrefixInvariant(
                Map.of("secondary1", () -> List.of(1L), "secondary2", () -> List.of(2L)), () -> "");
        waitForSamples(invariant);

        AssertionFailedError e = assertThrows(AssertionFailedError.class, invariant::assertNoViolation);
        assertTrue(e.getMessage().startsWith("secondary2 showed [2]"), e.getMessage());
    }

    @Test
    void closeStopsSampling() throws Exception {
        PrefixInvariant invariant = watch(List::of);
        waitForSamples(invariant);

        invariant.close();
        long afterClose = invariant.samples();
        Thread.sleep(50);

        assertEquals(afterClose, invariant.samples(), "no samples after close()");
        assertDoesNotThrow(invariant::close, "close() is safe to call twice");
    }

    @Test
    void rejectsNoSources() {
        assertThrows(IllegalArgumentException.class, () -> new PrefixInvariant(Map.of(), () -> ""));
    }

    private static PrefixInvariant watch(Supplier<List<Long>> source) {
        return new PrefixInvariant(Map.of("node", source), () -> "test context");
    }

    /* The sampler stops at the first violation, so for failing sources wait for either */
    private static void waitForSamples(PrefixInvariant invariant) {
        awaitUntil(() -> invariant.samples() >= ENOUGH_SAMPLES || invariant.hasViolation(), WAIT,
                () -> "only " + invariant.samples() + " samples and no violation");
    }
}

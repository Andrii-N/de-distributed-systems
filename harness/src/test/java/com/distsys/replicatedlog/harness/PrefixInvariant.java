package com.distsys.replicatedlog.harness;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Watches the total-order invariant while a scenario runs (design doc sections 8 and 10): every sampled
 * list of ids must be exactly [1..k] for some k, so never "Msg4 without Msg3" and never reordered.
 * A background thread samples the sources until {@link #close()}; the first violation is kept, with the
 * list that broke it and the test's context (seed, node states) at that moment.
 * Final equality alone can't catch a node that shows a gap only for a while; this can.
 *
 * <pre>
 * try (PrefixInvariant invariant = PrefixInvariant.onSecondaries(cluster, this::state, "secondary1", "secondary2")) {
 *     ... run the scenario ...
 *     invariant.assertNoViolation();
 * }
 * </pre>
 */
final class PrefixInvariant implements AutoCloseable {

    /* Pause between rounds: frequent enough to catch short gaps, without one test thread eating a core */
    private static final long SAMPLE_PAUSE_NANOS = TimeUnit.MICROSECONDS.toNanos(50);
    private static final long STOP_TIMEOUT_MS = 1000;

    private final Map<String, Supplier<List<Long>>> sources;
    private final Supplier<String> context;
    private final AtomicReference<String> violation = new AtomicReference<>();
    private final AtomicLong samples = new AtomicLong();
    private final Thread sampler;
    private volatile boolean running = true;

    /**
     * Starts sampling at once. {@code sources} maps a name (for messages) to a supplier of the current ids;
     * {@code context} is evaluated only when a violation is found.
     */
    PrefixInvariant(Map<String, Supplier<List<Long>>> sources, Supplier<String> context) {
        if (sources.isEmpty()) {
            throw new IllegalArgumentException("PrefixInvariant needs at least one source");
        }
        /* Copy that keeps the caller's order, so the sampling order (and messages) stay the same every run */
        this.sources = new LinkedHashMap<>(sources);
        this.context = context;
        /* Platform thread: a busy virtual thread would hold its carrier and could starve the scenario's deliveries */
        this.sampler = Thread.ofPlatform().daemon().name("prefix-invariant").start(this::sampleUntilClosed);
    }

    /** Watches the visible lists of the given secondaries of a cluster */
    static PrefixInvariant onSecondaries(Cluster cluster, Supplier<String> context, String... secondaryIds) {
        Map<String, Supplier<List<Long>>> sources = new LinkedHashMap<>();
        for (String id : secondaryIds) {
            /* Resolve now: an unknown id should fail here, not inside the sampler thread */
            var node = cluster.secondary(id);
            sources.put(id, () -> Messages.ids(node.listMsgs()));
        }
        return new PrefixInvariant(sources, context);
    }

    /** True if ids is exactly [1, 2, ..., ids.size()]; the empty list counts */
    static boolean isPrefix(List<Long> ids) {
        for (int i = 0; i < ids.size(); i++) {
            if (ids.get(i) != i + 1) {
                return false;
            }
        }
        return true;
    }

    /** Rounds completed so far (each round samples every source once) */
    long samples() {
        return samples.get();
    }

    /** True once a sample broke the invariant; sampling stops at that point */
    boolean hasViolation() {
        return violation.get() != null;
    }

    /**
     * The first violation so far, if any, without stopping the sampler. For failure messages of other
     * asserts: a scenario often fails "S2 never converged" first, while the cause is a gap seen earlier.
     */
    Optional<String> violation() {
        return Optional.ofNullable(violation.get());
    }

    /**
     * Stops sampling, then fails if any sample broke the invariant, or if nothing was sampled at all
     * (a watcher that never looked proves nothing)
     */
    void assertNoViolation() {
        close();
        String found = violation.get();
        if (found != null) {
            fail(found);
        }
        assertTrue(samples() > 0, "PrefixInvariant took no samples, so it proves nothing");
    }

    /** Stops the sampler; safe to call more than once (e.g. from the test and from tearDown) */
    @Override
    public void close() {
        running = false;
        try {
            sampler.join(STOP_TIMEOUT_MS);
        }
        catch (InterruptedException e) {
            /* Restore interrupted indication before doing anything else */
            Thread.currentThread().interrupt();
        }
    }

    private void sampleUntilClosed() {
        while (running && violation.get() == null) {
            for (Map.Entry<String, Supplier<List<Long>>> source : sources.entrySet()) {
                List<Long> ids = source.getValue().get();
                if (!isPrefix(ids)) {
                    violation.compareAndSet(null, source.getKey() + " showed " + ids + " at sample " + samples.get()
                            + ", expected [1.." + ids.size() + "]; " + context.get());
                    return;
                }
            }
            samples.incrementAndGet();
            LockSupport.parkNanos(SAMPLE_PAUSE_NANOS);
        }
    }
}

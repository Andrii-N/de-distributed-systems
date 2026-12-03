package com.distsys.replicatedlog.master;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import com.distsys.replicatedlog.common.Message;
import com.distsys.replicatedlog.common.ReplicationException;
import com.distsys.replicatedlog.common.Transport;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Coordinator logic only: transports are lambdas, so there is no HTTP and no ports.
 * HTTP behaviour is covered by {@link HttpTransportTest}.
 * Secondaries are named by behaviour: "fast" acks at once, "slow*" acks after SLOW_MS, "failing" fails at once.
 * The class-wide timeout turns a "waits forever" bug (e.g. wrong ack counting) into a failure instead of a hung build.
 * SEPARATE_THREAD because the default mode only interrupts the test thread, and CompletableFuture.join() ignores interrupts.
 */
@Timeout(value = 5, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class ReplicationCoordinatorTest {

    private static final Message MESSAGE = new Message(1, "hello", 123L);
    private static final long SLOW_MS = 500;
    /* Well below SLOW_MS, with room for scheduling noise */
    private static final long QUICK_MS = SLOW_MS / 3;

    /** Every send the transport saw, as "from->to:id" */
    private final Set<String> sends = ConcurrentHashMap.newKeySet();
    /** The future the transport returned per target, to check what happens after replicate() returns */
    private final Map<String, CompletableFuture<Void>> futures = new ConcurrentHashMap<>();

    private final Transport transport = (from, to, message) -> {
        sends.add(from + "->" + to + ":" + message.getId());
        CompletableFuture<Void> future = switch (to) {
            case "fast" -> CompletableFuture.completedFuture(null);
            case "failing" -> CompletableFuture.failedFuture(new ReplicationException("simulated failure in " + to));
            default -> CompletableFuture.runAsync(() -> { }, CompletableFuture.delayedExecutor(SLOW_MS, TimeUnit.MILLISECONDS));
        };
        futures.put(to, future);
        return future;
    };

    // ---- waiting for all secondaries (requiredAcks = n) ----

    @Test
    void blocksUntilEverySecondaryHasAckedWhenAllAreRequired() {
        ReplicationCoordinator coordinator = coordinator("fast", "slow");

        long elapsedMs = timeMs(() -> coordinator.replicate(MESSAGE, 2));

        assertTrue(elapsedMs >= SLOW_MS, "expected to wait for the slow secondary (" + SLOW_MS + "ms), took " + elapsedMs + "ms");
    }

    @Test
    void sendsTheMessageToEverySecondaryFromTheConfiguredNode() {
        ReplicationCoordinator coordinator = coordinator("fast", "slow");

        coordinator.replicate(MESSAGE, 2);

        assertEquals(Set.of("master->fast:1", "master->slow:1"), sends);
    }

    @Test
    void throwsReplicationExceptionWhenARequiredSecondaryFails() {
        ReplicationCoordinator coordinator = coordinator("fast", "failing");

        assertThrows(ReplicationException.class, () -> coordinator.replicate(MESSAGE, 2));
    }

    /**
     * HttpTransport fails inside runAsync, which stores the exception wrapped in a CompletionException
     * (unlike failedFuture above); the coordinator must still surface the ReplicationException itself
     */
    @Test
    void unwrapsReplicationExceptionThrownInsideAnAsyncSend() {
        Transport asyncFailing = (from, to, message) -> CompletableFuture.runAsync(() -> {
            throw new ReplicationException("simulated failure in " + to);
        });
        ReplicationCoordinator coordinator = new ReplicationCoordinator(asyncFailing, "master", List.of("secondary1"));

        assertThrows(ReplicationException.class, () -> coordinator.replicate(MESSAGE, 1));
    }

    // ---- write concern: wait for exactly requiredAcks (Milestone 5) ----

    /** w = 1: master only. Nothing to wait for, but every secondary still gets the message */
    @Test
    void returnsImmediatelyWhenNoAckIsRequiredButStillSendsToEveryone() {
        ReplicationCoordinator coordinator = coordinator("slow", "slow2");

        long elapsedMs = timeMs(() -> coordinator.replicate(MESSAGE, 0));

        assertTrue(elapsedMs < QUICK_MS, "requiredAcks=0 must not wait for any secondary, took " + elapsedMs + "ms");
        assertEquals(Set.of("master->slow:1", "master->slow2:1"), sends);
    }

    /** w = 2: the fast secondary's ack is enough */
    @Test
    void returnsAfterTheFirstAckWhenOneIsRequired() {
        ReplicationCoordinator coordinator = coordinator("fast", "slow");

        long elapsedMs = timeMs(() -> coordinator.replicate(MESSAGE, 1));

        assertTrue(elapsedMs < QUICK_MS, "one ack (from fast) is enough, took " + elapsedMs + "ms");
    }

    /** Replication that wasn't waited for must keep going: nothing is cancelled when replicate() returns */
    @Test
    void backgroundSendsCompleteAfterReturning() throws Exception {
        ReplicationCoordinator coordinator = coordinator("fast", "slow");

        coordinator.replicate(MESSAGE, 0);

        CompletableFuture<Void> slow = futures.get("slow");
        assertFalse(slow.isDone(), "the slow send should still be in flight right after returning");
        slow.get(5 * SLOW_MS, TimeUnit.MILLISECONDS);
        assertFalse(slow.isCancelled());
    }

    /** w = 2 with one secondary down: the other secondary's ack is enough */
    @Test
    void succeedsDespiteAFailureWhenEnoughAcksRemain() {
        ReplicationCoordinator coordinator = coordinator("fast", "failing");

        assertDoesNotThrow(() -> coordinator.replicate(MESSAGE, 1));
    }

    /** w = 3 with one secondary down: two acks are impossible, so fail at once instead of waiting for "slow" */
    @Test
    void failsEarlyOnceTheRequiredAcksAreImpossible() {
        ReplicationCoordinator coordinator = coordinator("slow", "failing");

        long start = System.nanoTime();
        assertThrows(ReplicationException.class, () -> coordinator.replicate(MESSAGE, 2));
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;

        assertTrue(elapsedMs < QUICK_MS, "should fail as soon as 'failing' fails, not wait for 'slow'; took " + elapsedMs + "ms");
    }

    @Test
    void failsWhenEverySecondaryFails() {
        Transport allFailing = (from, to, message) -> CompletableFuture.failedFuture(new ReplicationException("down: " + to));
        ReplicationCoordinator coordinator = new ReplicationCoordinator(allFailing, "master", List.of("secondary1", "secondary2"));

        assertThrows(ReplicationException.class, () -> coordinator.replicate(MESSAGE, 1));
    }

    @Test
    void rejectsRequiredAcksOutOfRange() {
        ReplicationCoordinator coordinator = coordinator("fast", "slow");

        assertThrows(IllegalArgumentException.class, () -> coordinator.replicate(MESSAGE, -1));
        assertThrows(IllegalArgumentException.class, () -> coordinator.replicate(MESSAGE, 3));
    }

    @Test
    void reportsHowManySecondariesItReplicatesTo() {
        assertEquals(2, coordinator("fast", "slow").secondaryCount());
    }

    @Test
    void rejectsEmptySecondaryList() {
        assertThrows(IllegalArgumentException.class, () -> new ReplicationCoordinator(transport, "master", List.of()));
    }

    private ReplicationCoordinator coordinator(String... secondaryIds) {
        return new ReplicationCoordinator(transport, "master", List.of(secondaryIds));
    }

    private static long timeMs(Runnable action) {
        long start = System.nanoTime();
        action.run();
        return (System.nanoTime() - start) / 1_000_000;
    }
}

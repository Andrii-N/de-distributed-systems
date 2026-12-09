package com.distsys.replicatedlog.harness;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.LongStream;

import com.distsys.replicatedlog.common.Message;
import com.distsys.replicatedlog.common.ReplicationException;
import com.distsys.replicatedlog.harness.MockedTransport.Delivery;
import com.distsys.replicatedlog.secondary.SecondaryNode;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MockedTransport alone, checked against the Transport contract with plain SecondaryNodes and no master
 */
public class MockedTransportTest {

    private static final Message M1 = new Message(1, "m1", 1L);
    private static final Message M2 = new Message(2, "m2", 2L);

    private final MockedTransport transport = new MockedTransport();

    @AfterEach
    void tearDown() {
        transport.close();
    }

    @Test
    void deliversToRegisteredNode() throws Exception {
        SecondaryNode secondary = register("secondary1");

        transport.send("master", "secondary1", M1).get(5, TimeUnit.SECONDS);

        assertEquals(List.of(M1), secondary.listMsgs());
    }

    @Test
    void unknownTargetReturnsFailedFutureInsteadOfThrowing() {
        CompletableFuture<Void> future = assertDoesNotThrow(() -> transport.send("master", "secondary9", M1));

        assertTrue(future.isCompletedExceptionally());
        assertFailsWithReplicationException(future);
    }

    @Test
    void deliversOnATransportThreadNotTheCallers() throws Exception {
        AtomicReference<Thread> deliveryThread = new AtomicReference<>();
        transport.register(new SecondaryNode("secondary1", 0) {
            @Override
            public ReceiveOutcome receiveMessage(Message message) {
                deliveryThread.set(Thread.currentThread());
                return super.receiveMessage(message);
            }
        });

        transport.send("master", "secondary1", M1).get(5, TimeUnit.SECONDS);

        assertNotSame(Thread.currentThread(), deliveryThread.get());
    }

    /** Transport rule 1, plus the point of a link delay: the target lacks the message during the window */
    @Test
    void linkDelayHoldsMessageBeforeDelivery() throws Exception {
        long delayMs = 500;
        SecondaryNode secondary = register("secondary1");
        transport.setDelay("master", "secondary1", delayMs);

        long start = System.nanoTime();
        CompletableFuture<Void> future = transport.send("master", "secondary1", M1);
        long sendReturnedMs = elapsedMs(start);

        Thread.sleep(100);
        assertTrue(secondary.listMsgs().isEmpty(), "message must not be visible during the link delay");

        future.get(5, TimeUnit.SECONDS);
        assertTrue(sendReturnedMs < delayMs / 2, "send() should return immediately, took " + sendReturnedMs + "ms");
        assertTrue(elapsedMs(start) >= delayMs, "delivery should wait for the link delay");
        assertEquals(List.of(M1), secondary.listMsgs());
    }

    @Test
    void delayAppliesOnlyToItsOwnLink() throws Exception {
        SecondaryNode fast = register("secondary1");
        SecondaryNode slow = register("secondary2");
        transport.setDelay("master", "secondary2", 500);

        CompletableFuture<Void> toFast = transport.send("master", "secondary1", M1);
        CompletableFuture<Void> toSlow = transport.send("master", "secondary2", M1);
        toFast.get(5, TimeUnit.SECONDS);

        assertEquals(List.of(M1), fast.listMsgs());
        assertTrue(slow.listMsgs().isEmpty(), "secondary2 should still be behind its link delay");

        toSlow.get(5, TimeUnit.SECONDS);
        assertEquals(List.of(M1), slow.listMsgs());
    }

    @Test
    void recordsDeliveriesInArrivalOrder() throws Exception {
        register("secondary1");
        register("secondary2");
        transport.setDelay("master", "secondary2", 300);

        CompletableFuture<Void> first = transport.send("master", "secondary2", M1);
        CompletableFuture<Void> second = transport.send("master", "secondary1", M2);
        CompletableFuture.allOf(first, second).get(5, TimeUnit.SECONDS);

        assertEquals(List.of(new Delivery("master", "secondary1", 2), new Delivery("master", "secondary2", 1)),
                transport.deliveries());
    }

    @Test
    void receiveFailureBecomesReplicationException() {
        transport.register(new SecondaryNode("secondary1", 0) {
            @Override
            public ReceiveOutcome receiveMessage(Message message) {
                throw new IllegalStateException("simulated node failure");
            }
        });

        assertFailsWithReplicationException(transport.send("master", "secondary1", M1));
    }

    @Test
    void rejectsDuplicateRegistration() {
        register("secondary1");

        assertThrows(IllegalArgumentException.class, () -> register("secondary1"));
    }

    @Test
    void rejectsNegativeDelay() {
        assertThrows(IllegalArgumentException.class, () -> transport.setDelay("master", "secondary1", -1));
    }

    @Test
    void rejectsInvalidDelayRange() {
        assertThrows(IllegalArgumentException.class, () -> transport.setDelay("master", "secondary1", -1, 100));
        assertThrows(IllegalArgumentException.class, () -> transport.setDelay("master", "secondary1", 300, 100));
    }

    @Test
    void jitterDelaysStayWithinTheRange() {
        long minMs = 100;
        long maxMs = 300;
        register("secondary1");
        transport.setDelay("master", "secondary1", minMs, maxMs);

        long start = System.nanoTime();
        List<Long> completedAfterMs = new CopyOnWriteArrayList<>();
        List<CompletableFuture<Void>> sends = new ArrayList<>();
        for (int id = 1; id <= 20; id++) {
            sends.add(transport.send("master", "secondary1", new Message(id, "m" + id, id))
                    .thenRun(() -> completedAfterMs.add(elapsedMs(start))));
        }
        CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).join();

        long earliest = completedAfterMs.stream().min(Long::compare).orElseThrow();
        long latest = completedAfterMs.stream().max(Long::compare).orElseThrow();
        assertTrue(earliest >= minMs, "no delivery may beat the minimum delay, earliest " + earliest + "ms; seed=" + transport.seed());
        /* Upper bound has a margin for scheduling; the range itself caps the delay at maxMs */
        assertTrue(latest <= maxMs + 200, "deliveries should end near the maximum delay, latest " + latest + "ms; seed=" + transport.seed());
        /* 20 uniform picks in a 200ms range essentially never land within 50ms of each other */
        assertTrue(latest - earliest >= 50, "delays should vary per message, spread " + (latest - earliest) + "ms; seed=" + transport.seed());
    }

    @Test
    void jitterLetsMessagesOnOneLinkArriveOutOfOrder() {
        int count = 30;
        register("secondary1");
        transport.setDelay("master", "secondary1", 0, 200);

        List<CompletableFuture<Void>> sends = new ArrayList<>();
        for (int id = 1; id <= count; id++) {
            sends.add(transport.send("master", "secondary1", new Message(id, "m" + id, id)));
        }
        CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).join();

        List<Long> sentOrder = LongStream.rangeClosed(1, count).boxed().toList();
        List<Long> arrivalOrder = transport.deliveries().stream().map(Delivery::messageId).toList();
        /* 30 random delays arriving exactly in send order is vanishingly unlikely, so this is not flaky in practice */
        assertNotEquals(sentOrder, arrivalOrder, "jitter should reorder deliveries; seed=" + transport.seed());
        assertEquals(sentOrder, arrivalOrder.stream().sorted().toList(), "every message must still arrive exactly once");
    }

    @Test
    void seedIsReportedForReplay() {
        try (MockedTransport seeded = new MockedTransport(42)) {
            assertEquals(42, seeded.seed());
        }
    }

    @Test
    void sendAfterCloseReturnsFailedFuture() {
        register("secondary1");
        transport.close();

        CompletableFuture<Void> future = assertDoesNotThrow(() -> transport.send("master", "secondary1", M1));

        assertFailsWithReplicationException(future);
    }

    private SecondaryNode register(String nodeId) {
        SecondaryNode node = new SecondaryNode(nodeId, 0);
        transport.register(node);
        return node;
    }

    private static long elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }

    private static void assertFailsWithReplicationException(CompletableFuture<Void> future) {
        ExecutionException e = assertThrows(ExecutionException.class, () -> future.get(5, TimeUnit.SECONDS));
        assertInstanceOf(ReplicationException.class, e.getCause());
    }
}

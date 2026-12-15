package com.distsys.replicatedlog.secondary;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.LongStream;

import com.distsys.replicatedlog.common.DelayRange;
import com.distsys.replicatedlog.common.Message;
import com.distsys.replicatedlog.secondary.SecondaryNode.ReceiveOutcome;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static com.distsys.replicatedlog.secondary.SecondaryNode.ReceiveOutcome.APPLIED;
import static com.distsys.replicatedlog.secondary.SecondaryNode.ReceiveOutcome.BUFFERED;
import static com.distsys.replicatedlog.secondary.SecondaryNode.ReceiveOutcome.DUPLICATE;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Node logic without HTTP: no ports, no server, called directly
 */
public class SecondaryNodeTest {

    @Test
    void listsMessagesInIdOrder() {
        SecondaryNode node = new SecondaryNode("secondary1", 0);

        node.receiveMessage(new Message(1, "first", 1L));
        node.receiveMessage(new Message(2, "second", 2L));

        assertEquals(List.of(new Message(1, "first", 1L), new Message(2, "second", 2L)), node.listMsgs());
    }

    @Test
    void listMsgsReturnsCopyThatDoesNotChangeTheNode() {
        SecondaryNode node = new SecondaryNode("secondary1", 0);
        node.receiveMessage(new Message(1, "first", 1L));

        List<Message> listed = node.listMsgs();
        listed.add(new Message(2, "injected", 2L));

        assertEquals(1, node.listMsgs().size());
    }

    @Test
    void receiveBlocksForConfiguredDelay() {
        long delayMs = 300;
        SecondaryNode node = new SecondaryNode("secondary1", delayMs);

        long start = System.currentTimeMillis();
        node.receiveMessage(new Message(1, "slow", 1L));
        long elapsed = System.currentTimeMillis() - start;

        assertTrue(elapsed >= delayMs, "expected at least " + delayMs + "ms, took " + elapsed + "ms");
    }

    /**
     * Milestone 9 (design doc section 11): the delay runs BEFORE storing, like the harness's link delay,
     * so a delayed secondary really lacks the message, not even pending, until its delay is over.
     * Iteration 1 stored first and then slept, so a GET mid-delay already showed the message.
     */
    @Test
    void messageIsNotStoredUntilTheDelayIsOver() throws Exception {
        SecondaryNode node = new SecondaryNode("secondary1", 1000);

        CompletableFuture<ReceiveOutcome> receive = CompletableFuture.supplyAsync(() -> node.receiveMessage(new Message(1, "slow", 1L)));
        Thread.sleep(300);

        assertFalse(receive.isDone(), "receive should still be in its delay");
        assertTrue(node.listMsgs().isEmpty(), "the message must not be visible during the delay");
        assertTrue(node.pendingIds().isEmpty(), "the message must not even be stored during the delay");

        assertEquals(APPLIED, receive.get(5, TimeUnit.SECONDS));
        assertEquals(List.of(1L), ids(node), "stored once the delay is over, before receive returns (the ack)");
    }

    /*
     * Per-message delays alone reorder storing (design doc section 11): id 1 draws 300 ms, id 2 draws 0,
     * so id 2 is stored first and buffered, and the hold-back buffer restores the order. This is what
     * REPLICATION_DELAY_MIN_MS/MAX_MS cause in Docker.
     */
    @Test
    void perMessageDelaysLetALaterMessageBeStoredFirst() throws Exception {
        Iterator<Long> script = List.of(300L, 0L).iterator();
        SecondaryNode node = new SecondaryNode("secondary1", () -> script.next(), "scripted");

        CompletableFuture<ReceiveOutcome> first = CompletableFuture.supplyAsync(() -> node.receiveMessage(message(1)));
        Thread.sleep(50);
        ReceiveOutcome second = node.receiveMessage(message(2));

        assertEquals(BUFFERED, second, "id 2 is stored while id 1 is still in its delay");
        assertEquals(List.of(2L), node.pendingIds());
        assertTrue(node.listMsgs().isEmpty());

        assertEquals(APPLIED, first.get(5, TimeUnit.SECONDS));
        assertEquals(List.of(1L, 2L), ids(node));
    }

    @Test
    void delaysFromARangeStayWithinIt() {
        long minMs = 20;
        long maxMs = 60;
        SecondaryNode node = new SecondaryNode("secondary1", new DelayRange(minMs, maxMs));

        for (long id = 1; id <= 10; id++) {
            long start = System.nanoTime();
            node.receiveMessage(message(id));
            long elapsedMs = (System.nanoTime() - start) / 1_000_000;
            assertTrue(elapsedMs >= minMs, "no delay may beat the minimum, got " + elapsedMs + "ms");
            /* Upper bound with a margin for scheduling */
            assertTrue(elapsedMs <= maxMs + 100, "delay should stay near the maximum, got " + elapsedMs + "ms");
        }
        assertEquals("20..60ms", node.describeReplicationDelay());
    }

    @Test
    void fixedDelayIsDescribedForLogs() {
        assertEquals("0ms", new SecondaryNode("secondary1", 0).describeReplicationDelay());
    }

    /* Ack on receipt still holds: when receiveMessage returns, the message is stored */
    @Test
    void messageIsStoredWhenReceiveReturns() {
        SecondaryNode node = new SecondaryNode("secondary1", 100);

        node.receiveMessage(new Message(1, "m1", 1L));

        assertEquals(List.of(1L), ids(node));
    }

    @Test
    void interruptDuringDelayThrowsAndRestoresInterruptFlag() throws InterruptedException {
        SecondaryNode node = new SecondaryNode("secondary1", 10_000);
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        AtomicBoolean interruptFlagAfter = new AtomicBoolean();

        Thread receiver = new Thread(() -> {
            try {
                node.receiveMessage(new Message(1, "slow", 1L));
            }
            catch (RuntimeException e) {
                thrown.set(e);
            }
            interruptFlagAfter.set(Thread.currentThread().isInterrupted());
        });
        receiver.start();
        Thread.sleep(100);
        receiver.interrupt();
        receiver.join(5_000);

        assertFalse(receiver.isAlive(), "receiver should stop soon after being interrupted");
        assertInstanceOf(RuntimeException.class, thrown.get());
        assertInstanceOf(InterruptedException.class, thrown.get().getCause());
        assertTrue(interruptFlagAfter.get(), "interrupt flag must be restored");
        /* The delay runs before storing: an interrupted receive stored nothing, so it must not be acked */
        assertTrue(node.listMsgs().isEmpty(), "an interrupted receive must not store the message");
        assertTrue(node.pendingIds().isEmpty(), "an interrupted receive must not buffer the message");
    }

    // ---- total order: only the unbroken prefix 1..k is visible (Milestone 6) ----

    @Test
    void inOrderArrivalsAreAppliedAtOnce() {
        SecondaryNode node = new SecondaryNode("secondary1", 0);

        assertEquals(List.of(APPLIED, APPLIED, APPLIED), receive(node, 1, 2, 3));

        assertEquals(List.of(1L, 2L, 3L), ids(node));
        assertEquals(List.of(), node.pendingIds());
    }

    @Test
    void messagesAfterAGapAreBufferedNotListed() {
        SecondaryNode node = new SecondaryNode("secondary1", 0);

        assertEquals(List.of(BUFFERED, BUFFERED), receive(node, 2, 3));

        assertEquals(List.of(), ids(node));
        assertEquals(List.of(2L, 3L), node.pendingIds());
    }

    @Test
    void fillingTheGapReleasesEveryBufferedSuccessor() {
        SecondaryNode node = new SecondaryNode("secondary1", 0);
        receive(node, 2, 3);

        assertEquals(APPLIED, node.receiveMessage(message(1)));

        assertEquals(List.of(1L, 2L, 3L), ids(node));
        assertEquals(List.of(), node.pendingIds());
    }

    @Test
    void messageBehindAGapStaysHidden() {
        SecondaryNode node = new SecondaryNode("secondary1", 0);

        assertEquals(List.of(APPLIED, BUFFERED), receive(node, 1, 3));

        assertEquals(List.of(1L), ids(node));
        assertEquals(List.of(3L), node.pendingIds());
    }

    @Test
    void duplicateOfAVisibleMessageIsIgnored() {
        SecondaryNode node = new SecondaryNode("secondary1", 0);

        assertEquals(List.of(APPLIED, DUPLICATE, APPLIED), receive(node, 1, 1, 2));

        assertEquals(List.of(1L, 2L), ids(node));
    }

    @Test
    void duplicateOfAPendingMessageIsIgnored() {
        SecondaryNode node = new SecondaryNode("secondary1", 0);

        assertEquals(List.of(BUFFERED, DUPLICATE, APPLIED, APPLIED), receive(node, 3, 3, 1, 2));

        assertEquals(List.of(1L, 2L, 3L), ids(node));
    }

    /** A duplicate keeps the first copy: a resend must not replace what is already stored */
    @Test
    void duplicateDoesNotReplaceTheStoredMessage() {
        SecondaryNode node = new SecondaryNode("secondary1", 0);
        node.receiveMessage(new Message(1, "original", 1L));

        node.receiveMessage(new Message(1, "resent", 2L));

        assertEquals(List.of(new Message(1, "original", 1L)), node.listMsgs());
    }

    @Test
    void bigJumpForwardIsJustAGap() {
        SecondaryNode node = new SecondaryNode("secondary1", 0);

        assertEquals(BUFFERED, node.receiveMessage(message(5)));

        assertEquals(List.of(), ids(node));
        assertEquals(List.of(5L), node.pendingIds());
    }

    /** Ack on receipt (design doc, section 8): every outcome returns normally, so the caller acks */
    @Test
    void everyOutcomeReturnsNormallySoTheCallerAcks() {
        SecondaryNode node = new SecondaryNode("secondary1", 0);

        assertDoesNotThrow(() -> receive(node, 2, 2, 1, 1));
    }

    /**
     * 1..N delivered from many threads in a shuffled order must end up listed exactly as 1..N.
     * Fixed seed: a failing order can be replayed.
     */
    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void concurrentShuffledDeliveriesEndUpInIdOrder() throws Exception {
        int count = 200;
        int threads = 20;
        long seed = 42;
        SecondaryNode node = new SecondaryNode("secondary1", 0);
        List<Long> shuffled = new ArrayList<>(LongStream.rangeClosed(1, count).boxed().toList());
        Collections.shuffle(shuffled, new Random(seed));

        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try {
            /* All threads start together, to maximise interleaving */
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> workers = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int first = t;
                workers.add(executor.submit(() -> {
                    start.await();
                    for (int i = first; i < count; i += threads) {
                        node.receiveMessage(message(shuffled.get(i)));
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> worker : workers) {
                worker.get();
            }
        }
        finally {
            executor.shutdownNow();
        }

        assertEquals(LongStream.rangeClosed(1, count).boxed().toList(), ids(node), "seed=" + seed);
        assertEquals(List.of(), node.pendingIds(), "seed=" + seed);
    }

    private static List<ReceiveOutcome> receive(SecondaryNode node, long... messageIds) {
        List<ReceiveOutcome> outcomes = new ArrayList<>();
        for (long id : messageIds) {
            outcomes.add(node.receiveMessage(message(id)));
        }
        return outcomes;
    }

    private static Message message(long id) {
        return new Message(id, "m" + id, id);
    }

    private static List<Long> ids(SecondaryNode node) {
        return node.listMsgs().stream().map(Message::getId).toList();
    }
}

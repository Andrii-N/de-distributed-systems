package com.distsys.replicatedlog.harness;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import com.distsys.replicatedlog.common.Message;
import com.distsys.replicatedlog.harness.MockedTransport.Delivery;

import static com.distsys.replicatedlog.harness.Await.awaitUntil;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The spec's reorderMessages example on a full cluster (design doc section 9): the link master -> secondary1
 * delivers m2 before m1, and secondary1 still lists m1, m2 thanks to its hold-back buffer (section 8).
 */
@Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class ReorderTest {

    private static final Duration CONVERGE = Duration.ofSeconds(5);
    /* Long enough that a write which isn't held would certainly have returned */
    private static final long STILL_BLOCKED_MS = 300;

    private final Cluster cluster = new Cluster("secondary1", "secondary2");
    private final ExecutorService background = Executors.newVirtualThreadPerTaskExecutor();

    @AfterEach
    void tearDown() {
        background.shutdownNow();
        cluster.close();
    }

    /* Single-threaded on purpose: with the default w=1, appendMsg("m1") returns although m1 is held */
    @Test
    void secondaryListsMessagesInOrderAlthoughTheyWereDeliveredReversed() {
        cluster.transport().reorderMessages(Cluster.MASTER_ID, "secondary1", 2);

        cluster.master().appendMsg("m1");
        cluster.master().appendMsg("m2");

        awaitUntil(() -> deliveredIds("secondary1").size() == 2, CONVERGE,
                () -> "secondary1 never got the released batch; deliveries=" + cluster.transport().deliveries());
        /* Without this the test would prove nothing: the reorder must really have happened */
        assertEquals(List.of(2L, 1L), deliveredIds("secondary1"), "the transport must deliver m2 before m1");

        for (String id : List.of("secondary1", "secondary2")) {
            awaitUntil(() -> texts(id).equals(List.of("m1", "m2")), CONVERGE,
                    () -> id + " should list m1, m2 but lists " + texts(id));
        }
        assertEquals(cluster.master().listMsgs(), cluster.secondary("secondary1").listMsgs());
    }

    /* w=2 needs one secondary ack: secondary2, whose link isn't reordered, provides it */
    @Test
    void writeWithW2IsAnsweredByTheSecondaryThatIsNotHeld() {
        cluster.transport().reorderMessages(Cluster.MASTER_ID, "secondary1", 2);

        cluster.master().appendMsg("m1", 2);

        assertEquals(List.of("m1"), texts("secondary2"), "secondary2 acked, so it has m1");
        assertTrue(cluster.secondary("secondary1").listMsgs().isEmpty(), "secondary1 is still holding m1");

        /* Complete the batch so the link isn't left holding at teardown */
        cluster.master().appendMsg("m2", 2);
        awaitUntil(() -> texts("secondary1").equals(List.of("m1", "m2")), CONVERGE,
                () -> "secondary1 should list m1, m2 but lists " + texts("secondary1"));
    }

    /*
     * The trap from design doc section 9: w=3 needs secondary1's ack for m1, which is held until m2 arrives.
     * On one thread that is a deadlock, because m2 is only sent after appendMsg("m1") returns.
     * From a separate thread the write simply waits until the batch is released.
     */
    @Test
    void writeThatNeedsTheHeldSecondaryWaitsForTheBatch() throws Exception {
        cluster.transport().reorderMessages(Cluster.MASTER_ID, "secondary1", 2);

        Future<Message> first = background.submit(() -> cluster.master().appendMsg("m1", 3));
        Thread.sleep(STILL_BLOCKED_MS);

        assertFalse(first.isDone(), "appendMsg(m1, w=3) must wait for secondary1, which is holding m1");
        assertEquals(List.of("m1"), texts("secondary2"), "secondary2 is not held and already has m1");
        assertEquals(1, cluster.master().listMsgs().size(), "m1 must have id 1 before m2 is written");

        /* Sending m2 fills the batch: secondary1 gets m2, m1, acks both, and the first write returns */
        cluster.master().appendMsg("m2");

        assertEquals("m1", first.get(CONVERGE.toMillis(), TimeUnit.MILLISECONDS).getText());
        assertEquals(List.of(2L, 1L), deliveredIds("secondary1"));
        awaitUntil(() -> texts("secondary1").equals(List.of("m1", "m2")), CONVERGE,
                () -> "secondary1 should list m1, m2 but lists " + texts("secondary1"));
    }

    private List<Long> deliveredIds(String to) {
        return cluster.transport().deliveries().stream()
                .filter(delivery -> delivery.to().equals(to))
                .map(Delivery::messageId)
                .toList();
    }

    private List<String> texts(String secondaryId) {
        return cluster.secondary(secondaryId).listMsgs().stream().map(Message::getText).toList();
    }
}

package com.distsys.replicatedlog.harness;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

import com.distsys.replicatedlog.common.Message;
import com.distsys.replicatedlog.common.ReplicationException;
import com.distsys.replicatedlog.master.MasterNode;
import com.distsys.replicatedlog.master.ReplicationCoordinator;
import com.distsys.replicatedlog.secondary.SecondaryNode;

import static com.distsys.replicatedlog.harness.Await.awaitUntil;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Write concern end to end (Roadmap Iteration 2, Milestone 5): appendMsg(text, w) returns once the master plus
 * w - 1 secondaries hold the message, and replication to the rest continues in the background.
 * secondary1 is fast; the link to secondary2 is delayed by LINK_DELAY_MS.
 * The class-wide timeout turns a "waits forever" bug into a failure; SEPARATE_THREAD because join() ignores interrupts.
 */
@Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class WriteConcernTest {

    private static final long LINK_DELAY_MS = 1000;
    /* Well below the link delay, with room for scheduling noise */
    private static final long QUICK_MS = LINK_DELAY_MS / 3;
    private static final Duration CONVERGE = Duration.ofMillis(LINK_DELAY_MS * 5);

    private final Cluster cluster = new Cluster("secondary1", "secondary2");

    @AfterEach
    void tearDown() {
        cluster.close();
    }

    /** w = 1: master only. Returns before secondary2 has it; background replication delivers it later */
    @Test
    void w1ReturnsBeforeAnySecondaryIsWaitedFor() {
        delaySecondary2();

        long start = System.nanoTime();
        Message message = cluster.master().appendMsg("w1", 1);
        long elapsedMs = elapsedMs(start);

        assertTrue(elapsedMs < QUICK_MS, "w=1 must not wait for secondaries, took " + elapsedMs + "ms; " + state());
        assertEquals(List.of(message), cluster.master().listMsgs(), state());
        assertTrue(cluster.secondary("secondary2").listMsgs().isEmpty(), "secondary2 should still be behind its link delay; " + state());

        /* Eventual consistency: the send that wasn't waited for still arrives */
        awaitUntil(() -> cluster.secondary("secondary2").listMsgs().equals(List.of(message)), CONVERGE,
                () -> "background replication never reached secondary2; " + state());
    }

    /** w = 2: the fast secondary's ack is enough; secondary2 is still behind when the write returns */
    @Test
    void w2ReturnsAfterTheFastSecondaryAcks() {
        delaySecondary2();

        long start = System.nanoTime();
        Message message = cluster.master().appendMsg("w2", 2);
        long elapsedMs = elapsedMs(start);

        assertTrue(elapsedMs < QUICK_MS, "w=2 needs only secondary1's ack, took " + elapsedMs + "ms; " + state());
        /* The ack comes after secondary1 stored the message, so it must already be there */
        assertEquals(List.of(message), cluster.secondary("secondary1").listMsgs(), state());
        assertTrue(cluster.secondary("secondary2").listMsgs().isEmpty(), "secondary2 should still be behind its link delay; " + state());

        awaitUntil(() -> cluster.secondary("secondary2").listMsgs().equals(List.of(message)), CONVERGE,
                () -> "background replication never reached secondary2; " + state());
    }

    /** w = 3: every secondary, so the write takes at least the link delay */
    @Test
    void w3WaitsForTheDelayedSecondary() {
        delaySecondary2();

        long start = System.nanoTime();
        Message message = cluster.master().appendMsg("w3", 3);
        long elapsedMs = elapsedMs(start);

        assertTrue(elapsedMs >= LINK_DELAY_MS, "w=3 must wait for secondary2 (" + LINK_DELAY_MS + "ms), took " + elapsedMs + "ms; " + state());
        assertEquals(List.of(message), cluster.secondary("secondary1").listMsgs(), state());
        assertEquals(List.of(message), cluster.secondary("secondary2").listMsgs(), state());
    }

    @Test
    void rejectsWriteConcernAboveMasterPlusSecondaries() {
        assertThrows(IllegalArgumentException.class, () -> cluster.master().appendMsg("w4", 4));

        assertEquals(List.of(), cluster.master().listMsgs(), "a rejected write must not touch the log; " + state());
        assertEquals(List.of(), cluster.transport().deliveries(), "a rejected write must not be sent; " + state());
    }

    /** w = 3 with secondary2 down: two acks are impossible, so fail at once instead of waiting for the slow secondary1 */
    @Test
    void failsEarlyWhenTheWriteConcernBecomesImpossible() {
        try (MockedTransport transport = new MockedTransport()) {
            SecondaryNode secondary1 = new SecondaryNode("secondary1", 0);
            transport.register(secondary1);
            transport.register(failingSecondary("secondary2"));
            transport.setDelay(Cluster.MASTER_ID, "secondary1", LINK_DELAY_MS);
            MasterNode master = masterOver(transport);

            long start = System.nanoTime();
            ReplicationException error = assertThrows(ReplicationException.class, () -> master.appendMsg("doomed", 3));
            long elapsedMs = elapsedMs(start);

            assertTrue(elapsedMs < QUICK_MS, "should fail as soon as secondary2 fails, took " + elapsedMs + "ms: " + error.getMessage());
            /* No rollback (design doc, section 7d): the master keeps it, and secondary1 still gets it in the background */
            assertEquals(1, master.listMsgs().size());
            awaitUntil(() -> secondary1.listMsgs().equals(master.listMsgs()), CONVERGE,
                    () -> "secondary1 never got the message; master=" + master.listMsgs() + ", secondary1=" + secondary1.listMsgs());
        }
    }

    /** w = 2 with secondary2 down: secondary1's ack is enough */
    @Test
    void succeedsWithOneSecondaryDownWhenTheOtherIsEnough() {
        try (MockedTransport transport = new MockedTransport()) {
            SecondaryNode secondary1 = new SecondaryNode("secondary1", 0);
            transport.register(secondary1);
            transport.register(failingSecondary("secondary2"));
            MasterNode master = masterOver(transport);

            Message message = master.appendMsg("survives", 2);

            assertEquals(List.of(message), master.listMsgs());
            assertEquals(List.of(message), secondary1.listMsgs());
        }
    }

    private void delaySecondary2() {
        cluster.transport().setDelay(Cluster.MASTER_ID, "secondary2", LINK_DELAY_MS);
    }

    /** A secondary whose every receive fails; MockedTransport reports it as ReplicationException */
    private static SecondaryNode failingSecondary(String nodeId) {
        return new SecondaryNode(nodeId, 0) {
            @Override
            public ReceiveOutcome receiveMessage(Message message) {
                throw new IllegalStateException(nodeId + " is down");
            }
        };
    }

    /** Same wiring as Cluster, for tests that need a failing secondary */
    private static MasterNode masterOver(MockedTransport transport) {
        return new MasterNode(new ReplicationCoordinator(transport, Cluster.MASTER_ID, List.of("secondary1", "secondary2")));
    }

    private String state() {
        return "master=" + ids(cluster.master().listMsgs())
                + ", secondary1=" + ids(cluster.secondary("secondary1").listMsgs())
                + ", secondary2=" + ids(cluster.secondary("secondary2").listMsgs())
                + ", deliveries=" + cluster.transport().deliveries();
    }

    private static List<Long> ids(List<Message> messages) {
        return messages.stream().map(Message::getId).toList();
    }

    private static long elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }
}

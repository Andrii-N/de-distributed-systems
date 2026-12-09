package com.distsys.replicatedlog.harness;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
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
 * Master + two secondaries over MockedTransport: convergence, total order, and a temporary
 * inconsistency window under a link delay (Roadmap Iteration 2, Milestone 3).
 * Waits use awaitUntil even where blocking replication makes them unnecessary today, so the tests
 * stay correct once appendMsg stops waiting for every secondary (Milestone 5).
 */
public class ClusterTest {

    private static final Duration CONVERGE = Duration.ofSeconds(5);
    private static final long LINK_DELAY_MS = 1500;

    private final Cluster cluster = new Cluster("secondary1", "secondary2");
    /* Background appends run here, not on the shared common pool: they block for seconds */
    private final ExecutorService background = Executors.newVirtualThreadPerTaskExecutor();
    private Future<Message> pendingAppend;

    @AfterEach
    void tearDown() {
        /* A test that failed mid-way must not leave an append blocked forever */
        if (pendingAppend != null) {
            pendingAppend.cancel(true);
        }
        background.shutdownNow();
        cluster.close();
    }

    @Test
    void oneMessageReachesEveryNode() {
        cluster.master().appendMsg("m1");

        awaitAllSecondariesEqualMaster();
        List<Message> masterLog = cluster.master().listMsgs();
        assertEquals(1, masterLog.size(), state());
        assertEquals(1, masterLog.get(0).getId());
        assertEquals("m1", masterLog.get(0).getText());
    }

    @Test
    void severalMessagesAreListedInTheSameOrderOnEveryNode() {
        cluster.master().appendMsg("m1");
        cluster.master().appendMsg("m2");
        cluster.master().appendMsg("m3");

        awaitAllSecondariesEqualMaster();
        assertEquals(List.of(1L, 2L, 3L), ids(cluster.master().listMsgs()), state());
    }

    @Test
    void lagsBehindLinkDelayThenConverges() throws Exception {
        cluster.transport().setDelay(Cluster.MASTER_ID, "secondary2", LINK_DELAY_MS);

        long start = System.nanoTime();
        /* w = 3: the write must wait for the lagging secondary, which is what this test observes */
        pendingAppend = background.submit(() -> cluster.master().appendMsg("m1", 3));

        /* The master appends before replicating; secondary1 has no link delay */
        awaitUntil(() -> cluster.master().listMsgs().size() == 1, CONVERGE, () -> "master never appended m1; " + state());
        awaitUntil(() -> cluster.secondary("secondary1").listMsgs().equals(cluster.master().listMsgs()), CONVERGE,
                () -> "secondary1 never caught up; " + state());

        /* Inconsistency window. A single check is deterministic: secondary2 can't have m1 before the delay ends */
        assertTrue(elapsedMs(start) < LINK_DELAY_MS,
                "machine too slow: the link delay was over before the check, so the window can't be observed; " + state());
        assertTrue(cluster.secondary("secondary2").listMsgs().isEmpty(), "secondary2 should still lag; " + state());
        /* w = 3 waits for the slowest replica; WriteConcernTest covers w = 1 and w = 2 returning earlier */
        assertFalse(pendingAppend.isDone(), "appendMsg(w=3) should still be waiting for secondary2; " + state());

        /* Eventual consistency */
        awaitUntil(() -> cluster.secondary("secondary2").listMsgs().equals(cluster.master().listMsgs()),
                CONVERGE.plusMillis(LINK_DELAY_MS), () -> "secondary2 never caught up; " + state());

        Message appended = pendingAppend.get(CONVERGE.toMillis(), TimeUnit.MILLISECONDS);
        assertEquals(List.of(appended), cluster.master().listMsgs(), state());
        assertEquals(List.of(new Delivery(Cluster.MASTER_ID, "secondary1", 1), new Delivery(Cluster.MASTER_ID, "secondary2", 1)),
                cluster.transport().deliveries(), state());
    }

    private void awaitAllSecondariesEqualMaster() {
        for (String id : List.of("secondary1", "secondary2")) {
            awaitUntil(() -> cluster.secondary(id).listMsgs().equals(cluster.master().listMsgs()), CONVERGE,
                    () -> id + " never matched the master; " + state());
        }
    }

    /** Whole cluster in one line, for failure messages */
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

package com.distsys.replicatedlog.harness;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import com.distsys.replicatedlog.common.Message;

import static com.distsys.replicatedlog.harness.Await.awaitUntil;
import static com.distsys.replicatedlog.harness.Messages.ids;
import static com.distsys.replicatedlog.harness.Messages.prefix;
import static com.distsys.replicatedlog.harness.Messages.texts;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The spec's acceptance scenario (design doc section 10): M + S1 (no delay) + S2 (slow).
 * Msg1 w=1 and Msg2 w=2 return quickly, Msg3 w=3 waits for S2, Msg4 w=1 is not blocked by Msg3,
 * S2 shows a prefix of [Msg1, Msg2, Msg3] and never Msg4 without Msg3, and in the end all nodes are equal.
 * S2's slowness is a link delay (jitter), so S2 really lacks a message while a write waits for it;
 * the spec's 5-10 s is scaled down to 1-1.5 s.
 */
@Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class AcceptanceTest {

    private static final Logger log = LoggerFactory.getLogger(AcceptanceTest.class);

    private static final String S1 = "secondary1";
    private static final String S2 = "secondary2";
    private static final long S2_MIN_DELAY_MS = 1000;
    private static final long S2_MAX_DELAY_MS = 1500;
    /* "Returns quickly": half of S2's minimum delay, so a busy machine passes but "waited for S2" can't */
    private static final long FAST_MS = S2_MIN_DELAY_MS / 2;
    private static final Duration CONVERGE = Duration.ofSeconds(5);
    private static final List<String> ALL = List.of("Msg1", "Msg2", "Msg3", "Msg4");

    private Cluster cluster;
    private PrefixInvariant invariant;
    private final ExecutorService background = Executors.newVirtualThreadPerTaskExecutor();

    /*
     * The first write in a fresh JVM pays for class loading, the first virtual threads and logging setup:
     * Msg1 of the first repetition took 300-400 ms without this, close to FAST_MS. Warm up on a throwaway
     * cluster so the timing asserts measure replication, not JVM startup.
     */
    @BeforeAll
    static void warmUp() {
        try (Cluster warmUp = new Cluster(S1, S2)) {
            warmUp.master().appendMsg("warm-up", 3);
        }
    }

    @AfterEach
    void tearDown() {
        if (invariant != null) {
            invariant.close();
        }
        background.shutdownNow();
        if (cluster != null) {
            cluster.close();
        }
    }

    /* A fresh random seed per repetition; every failure message prints it */
    @RepeatedTest(10)
    void scenarioFromTheSpec() throws Exception {
        cluster = new Cluster(S1, S2);
        runScenario(false);
    }

    /* The same scenario with fixed link delays, to replay a run; replace the seed with one from a failure */
    @Test
    void scenarioFromTheSpecWithAFixedSeed() throws Exception {
        cluster = new Cluster(42L, S1, S2);
        runScenario(false);
    }

    /*
     * Jitter lets Msg4 overtake Msg3 on S2's link only about half the time; this makes it certain.
     * S2's link holds Msg3 and Msg4 and delivers them as [Msg4, Msg3], so S2 must buffer Msg4 until Msg3 arrives.
     * No deadlock: Msg3 (w=3) is written on a background thread, and Msg4, which fills the batch, from the test thread.
     */
    @RepeatedTest(5)
    void scenarioFromTheSpecWithMsg4OvertakingMsg3() throws Exception {
        cluster = new Cluster(S1, S2);
        runScenario(true);
    }

    private void runScenario(boolean msg4OvertakesMsg3) throws Exception {
        cluster.transport().setDelay(Cluster.MASTER_ID, S2, S2_MIN_DELAY_MS, S2_MAX_DELAY_MS);
        /* Watches "never Msg4 without Msg3" during the whole scenario, not only at step 5 */
        invariant = PrefixInvariant.onSecondaries(cluster, this::state, S1, S2);

        log.info("=== step 1: Msg1, w=1");
        Timed<Message> msg1 = Timed.call(() -> cluster.master().appendMsg("Msg1", 1));
        assertFast("Msg1 (w=1)", msg1);

        log.info("=== step 2: Msg2, w=2");
        Timed<Message> msg2 = Timed.call(() -> cluster.master().appendMsg("Msg2", 2));
        assertFast("Msg2 (w=2, S1 acks)", msg2);

        if (msg4OvertakesMsg3) {
            /* The next 2 messages on S2's link are Msg3 and Msg4: hold them, then deliver Msg4 first */
            cluster.transport().reorderMessages(Cluster.MASTER_ID, S2, 2);
        }

        log.info("=== step 3: Msg3, w=3, on another thread");
        long msg3Sent = System.nanoTime();
        Future<Timed<Message>> msg3 = background.submit(() -> Timed.call(() -> cluster.master().appendMsg("Msg3", 3)));
        /* Msg3 must own id 3 before Msg4 is written, and S1 must have it, so "not done" means "waiting for S2" */
        awaitUntil(() -> cluster.master().listMsgs().size() == 3 && texts(cluster.secondary(S1).listMsgs()).contains("Msg3"),
                CONVERGE, () -> "Msg3 never reached the master and S1; " + state());
        assertTrue(elapsedMs(msg3Sent) < S2_MIN_DELAY_MS,
                "the check below is only meaningful before S2's delay could have passed; " + state());
        assertFalse(msg3.isDone(), "Msg3 (w=3) must still wait for S2; " + state());

        log.info("=== step 4: Msg4, w=1, while Msg3 is in flight");
        Timed<Message> msg4 = Timed.call(() -> cluster.master().appendMsg("Msg4", 1));
        assertFast("Msg4 (w=1) must not be blocked by Msg3", msg4);
        assertFalse(msg3.isDone(), "Msg4 must have been answered while Msg3 was still waiting; " + state());

        log.info("=== step 5: S2 shows a prefix of [Msg1, Msg2, Msg3]");
        List<String> s2 = texts(cluster.secondary(S2).listMsgs());
        assertEquals(ALL.subList(0, s2.size()), s2, "S2 must list a prefix of the master's log; " + state());
        assertFalse(s2.contains("Msg4"), "S2 must not list Msg4 while Msg3 is still on its way; " + state());

        log.info("=== step 6: M and S1 hold [Msg1, Msg2, Msg3, Msg4]");
        assertEquals(ALL, texts(cluster.master().listMsgs()), state());
        assertEquals(prefix(4), ids(cluster.master().listMsgs()), "ids follow the write order; " + state());
        /* Msg4 was w=1: appendMsg returned before S1 had it, so wait */
        awaitUntil(() -> texts(cluster.secondary(S1).listMsgs()).equals(ALL), CONVERGE,
                () -> "S1 should list " + ALL + "; " + state());

        log.info("=== step 7: Msg3 completes, S2 catches up");
        Timed<Message> msg3Result = msg3.get(CONVERGE.toMillis(), TimeUnit.MILLISECONDS);
        assertTrue(msg3Result.elapsedMs() >= S2_MIN_DELAY_MS,
                "Msg3 (w=3) should have waited for S2's link delay, took " + msg3Result.elapsedMs() + "ms; " + state());
        /* Ack on receipt: Msg3's OK means S2 stored it, maybe hidden behind a gap, so wait for the visible list */
        awaitUntil(() -> cluster.secondary(S2).listMsgs().equals(cluster.master().listMsgs()), CONVERGE,
                () -> "S2 should end equal to the master; " + state());

        if (msg4OvertakesMsg3) {
            /* Without this the variant proves nothing: S2 must really have received Msg4 before Msg3.
               Only their relative order is fixed: Msg1 and Msg2 have their own jitter and may arrive after the batch */
            List<Long> toS2 = deliveredIds(S2);
            assertTrue(toS2.indexOf(4L) >= 0 && toS2.indexOf(4L) < toS2.indexOf(3L),
                    "S2's link must deliver Msg4 before Msg3, deliveries to S2 were " + toS2 + "; " + state());
        }

        invariant.assertNoViolation();
        log.info("=== done: Msg1 {}ms, Msg2 {}ms, Msg3 {}ms, Msg4 {}ms; seed={}",
                msg1.elapsedMs(), msg2.elapsedMs(), msg3Result.elapsedMs(), msg4.elapsedMs(), cluster.transport().seed());
    }

    private void assertFast(String what, Timed<Message> call) {
        assertTrue(call.elapsedMs() < FAST_MS,
                what + " should return within " + FAST_MS + "ms, took " + call.elapsedMs() + "ms; " + state());
    }

    private String state() {
        return "seed=" + cluster.transport().seed()
                + ", master=" + texts(cluster.master().listMsgs())
                + ", S1=" + texts(cluster.secondary(S1).listMsgs()) + " (pending " + cluster.secondary(S1).pendingIds() + ")"
                + ", S2=" + texts(cluster.secondary(S2).listMsgs()) + " (pending " + cluster.secondary(S2).pendingIds() + ")"
                /* The invariant reports only at the end; surface an earlier violation in every other failure */
                + (invariant == null ? "" : invariant.violation().map(v -> "; PREFIX INVARIANT BROKEN EARLIER: " + v).orElse(""));
    }

    private List<Long> deliveredIds(String to) {
        return cluster.transport().deliveries().stream()
                .filter(delivery -> delivery.to().equals(to))
                .map(MockedTransport.Delivery::messageId)
                .toList();
    }

    private static long elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }
}

package com.distsys.replicatedlog.harness;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;

import com.distsys.replicatedlog.common.Message;

import static com.distsys.replicatedlog.harness.Await.awaitUntil;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Total order under concurrent writes: every node must list the same messages in the same order.
 * Since Milestone 4 the master no longer serializes replication, and jitter lets messages reach a
 * secondary out of order; since Milestone 6 secondaries hold back anything behind a gap.
 */
@Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class TotalOrderTest {

    private static final Duration CONVERGE = Duration.ofSeconds(5);
    private static final List<String> SECONDARIES = List.of("secondary1", "secondary2");

    private Cluster cluster;
    private final ExecutorService background = Executors.newVirtualThreadPerTaskExecutor();
    private final List<Future<Message>> pendingAppends = new ArrayList<>();

    @AfterEach
    void tearDown() {
        pendingAppends.forEach(append -> append.cancel(true));
        background.shutdownNow();
        if (cluster != null) {
            cluster.close();
        }
    }

    /* A fresh random seed each repetition; a failure message prints it, so it can be added below */
    @RepeatedTest(10)
    void everyNodeListsConcurrentWritesInTheSameOrder() throws Exception {
        cluster = new Cluster("secondary1", "secondary2");
        assertSameOrderEverywhere(20);
    }

    /*
     * Seeds that once broke order. 551600401753100, observed in Milestone 4 before secondaries ordered:
     *   master     = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20]
     *   secondary1 = [11, 14, 16, 17, 20, 8, 12, 5, 6, 1, 18, 19, 4, 2, 13, 9, 3, 7, 15, 10]
     *   secondary2 = [16, 12, 10, 11, 7, 8, 14, 19, 6, 4, 1, 5, 15, 9, 13, 2, 20, 18, 17, 3]
     * The delivery order also depends on thread scheduling, so a seed makes a run likelier, not certain, to repeat.
     */
    @ParameterizedTest(name = "seed={0}")
    @ValueSource(longs = {551600401753100L, 1L, 42L})
    void everyNodeListsConcurrentWritesInTheSameOrderForKnownSeeds(long seed) throws Exception {
        cluster = new Cluster(seed, "secondary1", "secondary2");
        assertSameOrderEverywhere(20);
    }

    /*
     * The M8 acceptance rule ("never Msg4 without Msg3") as an invariant: sampled while writes are
     * still arriving, a secondary's list is always exactly [1..k]. Final equality alone would also
     * pass with an implementation that shows gaps for a while.
     */
    @RepeatedTest(5)
    void secondaryNeverShowsAGapWhileWritesArrive() throws Exception {
        int writes = 30;
        cluster = new Cluster("secondary1", "secondary2");
        startConcurrentWrites(writes, 0, 200);

        long deadline = System.nanoTime() + CONVERGE.toNanos();
        int samples = 0;
        while (!allSecondariesHave(writes)) {
            for (String id : SECONDARIES) {
                List<Long> seen = ids(cluster.secondary(id).listMsgs());
                if (!seen.equals(prefix(seen.size()))) {
                    fail(id + " showed a gap or reordering at sample " + samples + ": " + seen
                            + " (expected " + prefix(seen.size()) + "); " + state());
                }
            }
            samples++;
            if (System.nanoTime() > deadline) {
                fail("secondaries never received all " + writes + " messages; " + state());
            }
            Thread.onSpinWait();
        }

        awaitAppendsAnswered();
        for (String id : SECONDARIES) {
            assertEquals(ids(cluster.master().listMsgs()), ids(cluster.secondary(id).listMsgs()),
                    id + " must end equal to the master; " + state());
        }
    }

    private void assertSameOrderEverywhere(int writes) throws Exception {
        startConcurrentWrites(writes, 0, 200);
        awaitAppendsAnswered();
        for (String id : SECONDARIES) {
            awaitUntil(() -> cluster.secondary(id).listMsgs().size() == writes, CONVERGE,
                    () -> id + " never received all " + writes + " messages; " + state());
        }

        /* Milestone 4 keeps this true: id assignment and append are one critical section */
        assertEquals(prefix(writes), ids(cluster.master().listMsgs()),
                "master must list ids 1.." + writes + " in order; " + state());
        for (String id : SECONDARIES) {
            assertEquals(ids(cluster.master().listMsgs()), ids(cluster.secondary(id).listMsgs()),
                    id + " must list messages in the master's order; " + state());
        }
    }

    /* Jitter on both links, then `writes` appends (default w=1) on background threads */
    private void startConcurrentWrites(int writes, long minDelayMs, long maxDelayMs) {
        for (String id : SECONDARIES) {
            cluster.transport().setDelay(Cluster.MASTER_ID, id, minDelayMs, maxDelayMs);
        }
        for (int i = 1; i <= writes; i++) {
            String text = "m" + i;
            pendingAppends.add(background.submit(() -> cluster.master().appendMsg(text)));
        }
    }

    private void awaitAppendsAnswered() throws Exception {
        for (Future<Message> append : pendingAppends) {
            append.get(CONVERGE.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    private boolean allSecondariesHave(int count) {
        return SECONDARIES.stream().allMatch(id -> cluster.secondary(id).listMsgs().size() == count);
    }

    private String state() {
        return "seed=" + cluster.transport().seed()
                + ", master=" + ids(cluster.master().listMsgs())
                + ", secondary1=" + ids(cluster.secondary("secondary1").listMsgs())
                + " (pending " + cluster.secondary("secondary1").pendingIds() + ")"
                + ", secondary2=" + ids(cluster.secondary("secondary2").listMsgs())
                + " (pending " + cluster.secondary("secondary2").pendingIds() + ")";
    }

    private static List<Long> prefix(int k) {
        return LongStream.rangeClosed(1, k).boxed().toList();
    }

    private static List<Long> ids(List<Message> messages) {
        return messages.stream().map(Message::getId).toList();
    }
}

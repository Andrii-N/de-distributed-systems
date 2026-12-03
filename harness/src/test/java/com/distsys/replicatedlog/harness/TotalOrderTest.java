package com.distsys.replicatedlog.harness;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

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

/**
 * Total order under concurrent writes: every node must list the same messages in the same order.
 * Since Milestone 4 the master no longer serializes replication, and jitter lets messages reach a
 * secondary out of order; secondaries list arrival order until Milestone 6 adds ordering.
 */
public class TotalOrderTest {

    private static final int WRITES = 20;
    private static final Duration CONVERGE = Duration.ofSeconds(5);

    private final Cluster cluster = new Cluster("secondary1", "secondary2");
    private final ExecutorService background = Executors.newVirtualThreadPerTaskExecutor();
    private final List<Future<Message>> pendingAppends = new ArrayList<>();

    @AfterEach
    void tearDown() {
        pendingAppends.forEach(append -> append.cancel(true));
        background.shutdownNow();
        cluster.close();
    }

    /*
     * Observed in Milestone 4 (seed=551600401753100), master correct, secondaries in arrival order:
     *   master     = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20]
     *   secondary1 = [11, 14, 16, 17, 20, 8, 12, 5, 6, 1, 18, 19, 4, 2, 13, 9, 3, 7, 15, 10]
     *   secondary2 = [16, 12, 10, 11, 7, 8, 14, 19, 6, 4, 1, 5, 15, 9, 13, 2, 20, 18, 17, 3]
     */
    @Disabled("Secondaries list arrival order until Milestone 6 adds ordering; remove this to verify M6")
    @Test
    void everyNodeListsConcurrentWritesInTheSameOrder() throws Exception {
        cluster.transport().setDelay(Cluster.MASTER_ID, "secondary1", 0, 200);
        cluster.transport().setDelay(Cluster.MASTER_ID, "secondary2", 0, 200);

        for (int i = 1; i <= WRITES; i++) {
            String text = "m" + i;
            pendingAppends.add(background.submit(() -> cluster.master().appendMsg(text)));
        }
        for (Future<Message> append : pendingAppends) {
            append.get(CONVERGE.toMillis(), TimeUnit.MILLISECONDS);
        }
        for (String id : List.of("secondary1", "secondary2")) {
            awaitUntil(() -> cluster.secondary(id).listMsgs().size() == WRITES, CONVERGE,
                    () -> id + " never received all " + WRITES + " messages; " + state());
        }

        /* Milestone 4 keeps this true: id assignment and append are one critical section */
        assertEquals(LongStream.rangeClosed(1, WRITES).boxed().toList(), ids(cluster.master().listMsgs()),
                "master must list ids 1.." + WRITES + " in order; " + state());
        for (String id : List.of("secondary1", "secondary2")) {
            assertEquals(ids(cluster.master().listMsgs()), ids(cluster.secondary(id).listMsgs()),
                    id + " must list messages in the master's order; " + state());
        }
    }

    private String state() {
        return "seed=" + cluster.transport().seed()
                + ", master=" + ids(cluster.master().listMsgs())
                + ", secondary1=" + ids(cluster.secondary("secondary1").listMsgs())
                + ", secondary2=" + ids(cluster.secondary("secondary2").listMsgs());
    }

    private static List<Long> ids(List<Message> messages) {
        return messages.stream().map(Message::getId).toList();
    }
}

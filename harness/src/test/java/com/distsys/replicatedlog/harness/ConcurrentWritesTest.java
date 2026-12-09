package com.distsys.replicatedlog.harness;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import com.distsys.replicatedlog.common.Message;

import static com.distsys.replicatedlog.harness.Await.awaitUntil;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Independent writes must not wait for each other's replication (Roadmap Iteration 2, Milestone 4).
 * Written before narrowing the master's lock: red while appendMsg holds the lock across replication.
 */
public class ConcurrentWritesTest {

    private static final Logger log = LoggerFactory.getLogger(ConcurrentWritesTest.class);

    private final Cluster cluster = new Cluster("secondary1", "secondary2");
    /* Writes block for the link delay, so they run on their own threads, not the common pool */
    private final ExecutorService background = Executors.newVirtualThreadPerTaskExecutor();
    private final List<Future<Message>> pendingAppends = new ArrayList<>();

    @AfterEach
    void tearDown() {
        pendingAppends.forEach(append -> append.cancel(true));
        background.shutdownNow();
        cluster.close();
    }

    /** The Milestone 0 experiment as a harness test: the second write used to take about 2 x D */
    @Test
    void secondWriteDoesNotWaitForFirstWritesReplication() throws Exception {
        long delayMs = 1000;
        cluster.transport().setDelay(Cluster.MASTER_ID, "secondary2", delayMs);

        long start = System.nanoTime();
        Future<Message> first = appendInBackground("a");
        /* Let "a" take the lock first, so "b" is the one that would have to wait */
        awaitUntil(() -> cluster.master().listMsgs().size() == 1, Duration.ofSeconds(2),
                () -> "master never appended a; " + state());
        Future<Message> second = appendInBackground("b");

        /* "b" is appended long before "a" finishes replicating: it didn't wait for the lock */
        awaitUntil(() -> cluster.master().listMsgs().size() == 2, Duration.ofMillis(delayMs / 2),
                () -> "second append waited for the first write's replication; " + state());

        first.get(3 * delayMs, TimeUnit.MILLISECONDS);
        second.get(3 * delayMs, TimeUnit.MILLISECONDS);
        long elapsedMs = elapsedMs(start);
        log.info("Two writes with link delay {}ms took {}ms in total", delayMs, elapsedMs);
        assertTrue(elapsedMs < delayMs * 16 / 10,
                "both writes should finish in about one link delay (" + delayMs + "ms), took " + elapsedMs + "ms; " + state());
    }

    /** The cost of serializing replicate-and-wait: N writes took about N x D */
    @Test
    void concurrentWritesFinishInAboutOneLinkDelay() throws Exception {
        long delayMs = 300;
        int writes = 10;
        cluster.transport().setDelay(Cluster.MASTER_ID, "secondary2", delayMs);

        long start = System.nanoTime();
        for (int i = 1; i <= writes; i++) {
            appendInBackground("m" + i);
        }
        for (Future<Message> append : pendingAppends) {
            append.get((writes + 2) * delayMs, TimeUnit.MILLISECONDS);
        }
        long elapsedMs = elapsedMs(start);

        log.info("{} concurrent writes with link delay {}ms took {}ms (fully serialized would be ~{}ms)",
                writes, delayMs, elapsedMs, writes * delayMs);
        assertTrue(elapsedMs < 3 * delayMs,
                writes + " concurrent writes should take about one link delay (" + delayMs + "ms), took " + elapsedMs + "ms");
    }

    private Future<Message> appendInBackground(String text) {
        /* w = 3: each write waits for the delayed secondary, so the tests show writes don't wait for each other */
        Future<Message> append = background.submit(() -> cluster.master().appendMsg(text, 3));
        pendingAppends.add(append);
        return append;
    }

    private String state() {
        return "master=" + cluster.master().listMsgs().stream().map(Message::getText).toList()
                + ", deliveries=" + cluster.transport().deliveries();
    }

    private static long elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }
}

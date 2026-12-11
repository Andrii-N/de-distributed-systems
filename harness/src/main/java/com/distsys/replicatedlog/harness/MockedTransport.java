package com.distsys.replicatedlog.harness;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.distsys.replicatedlog.common.Message;
import com.distsys.replicatedlog.common.ReplicationException;
import com.distsys.replicatedlog.common.Transport;
import com.distsys.replicatedlog.secondary.SecondaryNode;

/**
 * In-process Transport for the test harness: delivers straight to registered {@link SecondaryNode}s, no HTTP.
 * Follows the {@link Transport#send} contract, so the coordinator can't tell it from HttpTransport.
 * Every delivery runs on a transport thread, never on the caller's
 * A link delay ({@link #setDelay}) holds the message before  delivery, so the target really lacks it during the window. That differs from the node's own delay, which sleeps after storing.
 * A delay range (jitter) gives each message on a link its own random delay, so concurrent sends can arrive out of order.
 * Delays come from a seeded Random: pass a seed to replay the same delays, and print {@link #seed()} when a test fails.
 * {@link #deliveries()} records the order messages actually reached the nodes.
 */
public final class MockedTransport implements Transport, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(MockedTransport.class);

    /** One message reaching one node, in arrival order */
    public record Delivery(String from, String to, long messageId) { }

    private record Link(String from, String to) { }

    /** Delay picked per message, uniformly in [minMs, maxMs]; min == max is a fixed delay */
    private record DelayRange(long minMs, long maxMs) { }

    private final Map<String, SecondaryNode> nodes = new ConcurrentHashMap<>();
    private final Map<Link, DelayRange> linkDelays = new ConcurrentHashMap<>();
    /* Seeded: the same seed replays the same delays. Thread-safe; contention is fine in tests */
    private final long seed;
    private final Random random;
    private final List<Delivery> deliveries = new CopyOnWriteArrayList<>();

    /** A message held by a reorder batch, and the future its sender got back */
    private record Held(Message message, CompletableFuture<Void> future) { }

    /** Messages held on one link until {@code count} have arrived; guarded by reorderLock */
    private static final class Batch {
        private final int count;
        private final List<Held> held = new ArrayList<>();

        private Batch(int count) {
            this.count = count;
        }
    }

    /* Guards reorders and every Batch in it */
    private final Object reorderLock = new Object();
    private final Map<Link, Batch> reorders = new HashMap<>();
    /* Named virtual threads, so harness logs show which lines are deliveries */
    private final ExecutorService executor =
            Executors.newThreadPerTaskExecutor(Thread.ofVirtual().name("mocked-transport-", 0).factory());

    /** Random seed for jitter; read it with {@link #seed()} to replay a failing run */
    public MockedTransport() {
        this(System.nanoTime());
    }

    public MockedTransport(long seed) {
        this.seed = seed;
        this.random = new Random(seed);
    }

    public long seed() {
        return seed;
    }

    /**
     * Makes the node reachable under its node id; ids must be unique
     */
    public void register(SecondaryNode node) {
        Objects.requireNonNull(node, "node");
        if (nodes.putIfAbsent(node.getNodeId(), node) != null) {
            throw new IllegalArgumentException("Node id already registered: '" + node.getNodeId() + "'");
        }
    }

    /**
     * Fixed delay applied to every later send on the link from -> to; 0 removes it
     */
    public void setDelay(String from, String to, long delayMs) {
        setDelay(from, to, delayMs, delayMs);
    }

    /**
     * Jitter: every later send on the link from -> to waits its own random delay in [minMs, maxMs].
     * Concurrent sends on the same link can therefore arrive out of order. min == max == 0 removes the delay.
     */
    public void setDelay(String from, String to, long minMs, long maxMs) {
        if (minMs < 0 || maxMs < minMs) {
            throw new IllegalArgumentException("Delay range must satisfy 0 <= min <= max, got: [" + minMs + ", " + maxMs + "]");
        }
        Link link = new Link(Objects.requireNonNull(from, "from"), Objects.requireNonNull(to, "to"));
        if (maxMs == 0) {
            linkDelays.remove(link);
        }
        else {
            linkDelays.put(link, new DelayRange(minMs, maxMs));
        }
    }

    /**
     * Holds the next {@code count} messages on the link from -> to, then delivers them in reverse order
     * (design doc section 9). One-shot: afterwards the link delivers normally again. The test must send at
     * least {@code count} messages to that link; held messages fail on {@link #close()}.
     *
     * @throws IllegalArgumentException if count &lt; 2
     * @throws IllegalStateException if a batch on this link is still filling
     */
    public void reorderMessages(String from, String to, int count) {
        Objects.requireNonNull(from, "from");
        Objects.requireNonNull(to, "to");
        if (count < 2) {
            throw new IllegalArgumentException("Reordering needs at least 2 messages, got: " + count);
        }
        Link link = new Link(from, to);
        synchronized (reorderLock) {
            if (reorders.containsKey(link)) {
                throw new IllegalStateException("A reorder batch on " + from + " -> " + to + " is still filling");
            }
            reorders.put(link, new Batch(count));
        }
        log.info("{} -> {}: holding the next {} messages to deliver them reversed", from, to, count);
    }

    /**
     * Copy of the deliveries so far, in the order they reached the nodes
     */
    public List<Delivery> deliveries() {
        return List.copyOf(deliveries);
    }

    @Override
    public CompletableFuture<Void> send(String from, String to, Message message) {
        SecondaryNode node = nodes.get(to);
        if (node == null) {
            return CompletableFuture.failedFuture(
                    new ReplicationException("Unknown target node '" + to + "' for message id=" + message.getId() + " from " + from));
        }

        Link link = new Link(from, to);
        CompletableFuture<Void> heldFuture;
        List<Held> release;
        /* Holding and "is the batch full?" are one compound action: concurrent sends must neither both
           release the batch nor both miss the last slot */
        synchronized (reorderLock) {
            Batch batch = reorders.get(link);
            if (batch == null) {
                heldFuture = null;
                release = null;
            }
            else {
                heldFuture = new CompletableFuture<>();
                batch.held.add(new Held(message, heldFuture));
                log.info("{} -> {}: holding id={} ({}/{} for reorder)", from, to, message.getId(), batch.held.size(), batch.count);
                if (batch.held.size() < batch.count) {
                    return heldFuture;
                }
                reorders.remove(link);
                release = batch.held.reversed();
            }
        }

        long delayMs = pickDelay(linkDelays.get(link));
        if (release == null) {
            return runDelivery(() -> deliver(from, node, message, delayMs), delayMs);
        }
        /* Outside the lock: one task delivers the whole batch in order, so "reversed" is guaranteed */
        CompletableFuture<Void> releaseTask = runDelivery(() -> releaseBatch(from, node, release, delayMs), delayMs);
        if (releaseTask.isCompletedExceptionally()) {
            /* Rejected after close(): nobody will deliver the batch, fail every held message */
            releaseTask.exceptionally(e -> {
                release.forEach(held -> held.future().completeExceptionally(e));
                return null;
            });
        }
        return heldFuture;
    }

    /* Runs the task on a transport thread after delayMs; never throws (contract), fails the future instead */
    private CompletableFuture<Void> runDelivery(Runnable task, long delayMs) {
        /* Pass our own executor: the one-argument delayedExecutor would run on the shared common pool */
        Executor deliveryExecutor = delayMs > 0
                ? CompletableFuture.delayedExecutor(delayMs, TimeUnit.MILLISECONDS, executor)
                : executor;
        try {
            return CompletableFuture.runAsync(task, deliveryExecutor);
        }
        catch (RejectedExecutionException e) {
            /* Only after close(); the contract says send never throws */
            return CompletableFuture.failedFuture(new ReplicationException("Transport is closed", e));
        }
    }

    /* Delivers a released batch one by one; each message is acked or failed on its own */
    private void releaseBatch(String from, SecondaryNode node, List<Held> batch, long delayMs) {
        log.info("{} -> {}: releasing reordered batch {}", from, node.getNodeId(),
                batch.stream().map(held -> held.message().getId()).toList());
        for (Held held : batch) {
            try {
                deliver(from, node, held.message(), delayMs);
                held.future().complete(null);
            }
            catch (RuntimeException e) {
                held.future().completeExceptionally(e);
            }
        }
    }

    private long pickDelay(DelayRange range) {
        if (range == null) {
            return 0;
        }
        if (range.minMs() == range.maxMs()) {
            return range.minMs();
        }
        return range.minMs() + random.nextLong(range.maxMs() - range.minMs() + 1);
    }

    private void deliver(String from, SecondaryNode node, Message message, long delayMs) {
        log.info("{} -> {}: delivering message id={} (link delay {}ms)", from, node.getNodeId(), message.getId(), delayMs);
        deliveries.add(new Delivery(from, node.getNodeId(), message.getId()));
        try {
            node.receiveMessage(message);
        }
        catch (RuntimeException e) {
            /* Contract rule 3: failures surface as ReplicationException, which the coordinator unwraps */
            throw new ReplicationException("Node " + node.getNodeId() + " failed to receive message id=" + message.getId(), e);
        }
    }

    /**
     * Stops delivery threads. Messages held by a reorder batch that is still filling fail with
     * ReplicationException. Sends still waiting on a link delay are dropped and their futures never complete,
     * which is fine at test teardown; sends after close return a failed future.
     */
    @Override
    public void close() {
        List<Held> stranded = new ArrayList<>();
        synchronized (reorderLock) {
            reorders.values().forEach(batch -> stranded.addAll(batch.held));
            reorders.clear();
        }
        executor.shutdownNow();
        stranded.forEach(held -> held.future().completeExceptionally(
                new ReplicationException("Transport is closed; message id=" + held.message().getId() + " was held for reorder")));
    }
}

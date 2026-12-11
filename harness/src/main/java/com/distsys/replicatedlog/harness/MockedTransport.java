package com.distsys.replicatedlog.harness;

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
        /* TODO Milestone 7.4: hold the batch, release it reversed; MockedTransportTest has the red tests */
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

        long delayMs = pickDelay(linkDelays.get(new Link(from, to)));
        /* Pass our own executor: the one-argument delayedExecutor would run on the shared common pool */
        Executor deliveryExecutor = delayMs > 0
                ? CompletableFuture.delayedExecutor(delayMs, TimeUnit.MILLISECONDS, executor)
                : executor;
        try {
            return CompletableFuture.runAsync(() -> deliver(from, node, message, delayMs), deliveryExecutor);
        }
        catch (RejectedExecutionException e) {
            /* Only after close(); the contract says send never throws */
            return CompletableFuture.failedFuture(new ReplicationException("Transport is closed", e));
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
     * Stops delivery threads. Sends still waiting on a link delay are dropped and their futures never complete,
     * which is fine at test teardown; sends after close return a failed future.
     */
    @Override
    public void close() {
        executor.shutdownNow();
    }
}

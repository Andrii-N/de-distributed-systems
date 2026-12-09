package com.distsys.replicatedlog.master;

import com.distsys.replicatedlog.common.Message;
import com.distsys.replicatedlog.common.ReplicationException;
import com.distsys.replicatedlog.common.Transport;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Sends each message to every secondary in parallel and blocks until the requested number of them
 * have acked (write concern). This is what makes the master's {@code POST /messages} semi-synchronous:
 * the client waits for some replicas, and replication to the rest continues in the background.
 */
public final class ReplicationCoordinator {
    
    private static final Logger log = LoggerFactory.getLogger(ReplicationCoordinator.class);

    private final Transport transport;
    private final String fromId;
    private final List<String> secondaryIds;
    
    public ReplicationCoordinator(Transport transport, String fromId, List<String> secondaryIds) {
        this.transport = Objects.requireNonNull(transport);
        this.fromId = Objects.requireNonNull(fromId);
        this.secondaryIds = List.copyOf(secondaryIds);
        if (this.secondaryIds.isEmpty()) {
            throw new IllegalArgumentException("ReplicationCoordinator needs at least one secondary");
        }
    }

    public int secondaryCount() {
        return secondaryIds.size();
    }

    /**
     * Sends the message to every secondary and returns once {@code requiredAcks} of them have acked
     * (write concern w = requiredAcks + 1, the master's own copy being the first).
     * Always dispatches to all secondaries; the sends not waited for finish in the background and are only logged.
     * requiredAcks = 0 returns right after dispatching.
     * Fails early with {@link ReplicationException} once more than n - requiredAcks sends have failed, because the required acks are then impossible.
     */
    public void replicate(Message message, int requiredAcks) {
        int n = secondaryIds.size();
        if (requiredAcks < 0 || requiredAcks > n) {
            throw new IllegalArgumentException("requiredAcks must be between 0 and " + n + ", got: " + requiredAcks);
        }
        long id = message.getId();
        long start = System.nanoTime();
        int allowedFailures = n - requiredAcks;

        /*
         * Per call, never fields: concurrent writes must not share counts.
         * complete()/completeExceptionally() only take effect the first time, so a race between the last needed ack and a fatal failure is harmless: whichever comes first decides.
         */
        AtomicInteger acks = new AtomicInteger();
        AtomicInteger failures = new AtomicInteger();
        CompletableFuture<Void> enoughAcks = new CompletableFuture<>();
        if (requiredAcks == 0) {
            enoughAcks.complete(null);
        }
        /* When the write was answered (enough acks, or impossible), so background lines can say how much later they came */
        AtomicLong answeredAt = new AtomicLong();
        enoughAcks.whenComplete((ignored, error) -> answeredAt.set(System.nanoTime()));

        log.info("id={} w={} dispatching to {}, waiting for {} ack(s)", id, requiredAcks + 1, secondaryIds, requiredAcks);
        /* send() returns immediately, so all secondaries are contacted in parallel */
        for (String secondaryId : secondaryIds) {
            transport.send(fromId, secondaryId, message).whenComplete((ignored, error) -> {
                long elapsedMs = elapsedMs(start);
                boolean alreadyAnswered = enoughAcks.isDone();
                if (error == null) {
                    int acked = acks.incrementAndGet();
                    if (alreadyAnswered) {
                        log.info("id={} background ack from {} (+{}ms, {}ms after the write was answered)",
                                id, secondaryId, elapsedMs, elapsedMs(answeredAt.get()));
                    }
                    else {
                        log.info("id={} ack {}/{} from {} (+{}ms)", id, acked, requiredAcks, secondaryId, elapsedMs);
                    }
                    if (acked == requiredAcks) {
                        enoughAcks.complete(null);
                    }
                }
                else {
                    Throwable cause = unwrap(error);
                    int failed = failures.incrementAndGet();
                    log.warn("id={} {} failed (+{}ms){}: {}", id, secondaryId, elapsedMs,
                            alreadyAnswered ? ", " + elapsedMs(answeredAt.get()) + "ms after the write was answered" : "",
                            cause.toString());
                    if (failed == allowedFailures + 1) {
                        enoughAcks.completeExceptionally(new ReplicationException("Message id=" + id + ": " + requiredAcks
                                + " ack(s) impossible, " + failed + " of " + n + " secondaries failed", cause));
                    }
                }
            });
        }

        try {
            enoughAcks.join();
        }
        catch (CompletionException e) {
            if (unwrap(e) instanceof ReplicationException replicationException) {
                log.warn("id={} write failed after {}ms: {}", id, elapsedMs(start), replicationException.getMessage());
                throw replicationException;
            }
            throw e;
        }
        log.info("id={} has {} required ack(s), responding after {}ms", id, requiredAcks, elapsedMs(start));
    }

    /**
     * A send failed inside runAsync arrives wrapped in CompletionException, one from failedFuture arrives raw
     */
    private static Throwable unwrap(Throwable error) {
        Throwable cause = error;
        while (cause instanceof CompletionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }

    private static long elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }
}

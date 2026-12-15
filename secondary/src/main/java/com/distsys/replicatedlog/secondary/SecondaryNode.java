package com.distsys.replicatedlog.secondary;

import java.util.ArrayList;
import java.util.List;
import java.util.NavigableMap;
import java.util.TreeMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.distsys.replicatedlog.common.Message;
import com.distsys.replicatedlog.common.MessageStore;

/**
 * Replication logic of a secondary, no HTTP; used by the HTTP adapter and the test harness.
 * Total order (Milestone 6, design doc section 8): messages may arrive in any order, but {@link #listMsgs}
 * shows only the unbroken prefix 1..k of the master's log. State, all guarded by one lock:
 *   visible: the unbroken prefix, what listMsgs returns;
 *   pending: arrivals whose predecessor hasn't arrived yet, sorted by id;
 *   nextExpected: the id the visible prefix is waiting for, starting at 1.
 * 
 * On receive, under the lock: (1) id below nextExpected or already pending: duplicate, ignore;
 * (2) otherwise put it in pending; (3) while pending holds nextExpected, move it to visible and advance.
 * One lock, because those steps read and write all three pieces of state together; a thread-safe list
 * alone can't make the combination atomic. The simulated delay runs outside the lock, before storing.
 *
 * Acks on receipt: the caller acks once receiveMessage returns, whatever the outcome, duplicates included.
 * By then the message is stored (visible or pending), never before.
 */
public class SecondaryNode {

    /** What a receive did to this node's state; the caller acks in every case */
    public enum ReceiveOutcome {
        /** Became visible, possibly together with buffered successors */
        APPLIED,
        /** Stored, but hidden behind a gap until its predecessors arrive */
        BUFFERED,
        /** Already visible or already pending; nothing changed */
        DUPLICATE
    }

    private static final Logger log = LoggerFactory.getLogger(SecondaryNode.class);

    /* Guards visible, pending and nextExpected together; private so no outside code can hold it */
    private final Object lock = new Object();
    /* visible: the unbroken prefix 1..nextExpected-1; appended to only under lock */
    private final MessageStore messages = new MessageStore();
    /* pending: stored but hidden behind a gap, sorted by id */
    private final NavigableMap<Long, Message> pending = new TreeMap<>();
    /* The id the visible prefix is waiting for */
    private long nextExpected = 1;
    /* Logical name (e.g. "secondary1"); the id the master and the transport address this node by */
    private final String nodeId;
    private final long replicationDelayMs;

    public SecondaryNode(String nodeId, long replicationDelayMs) {
        this.nodeId = nodeId;
        this.replicationDelayMs = replicationDelayMs;
    }

    public String getNodeId() {
        return nodeId;
    }

    public long getReplicationDelayMs() {
        return replicationDelayMs;
    }

    /**
     * Copy of the visible messages, so callers can't append around {@link #receiveMessage}
     */
    public List<Message> listMsgs() {
        return messages.snapshot();
    }

    /**
     * Ids stored but not yet visible, in ascending order (a copy; for tests and logs)
     */
    public List<Long> pendingIds() {
        synchronized (lock) {
            return new ArrayList<>(pending.keySet());
        }
    }

    /**
     * Waits the replication delay, then stores the message, then returns, which is the ack.
     * The delay runs BEFORE storing (design doc section 11), like the harness's link delay: during it this
     * node really lacks the message, so GET doesn't show it and the master's wait is real.
     * If the delay is interrupted, nothing is stored and a RuntimeException is thrown, so the caller must not ack.
     */
    public ReceiveOutcome receiveMessage(Message message) {
        /* Outside the lock: concurrent deliveries sleep in parallel, so with per-message delays they can
           be stored out of order, which the hold-back buffer then sorts out */
        if (replicationDelayMs > 0) {
            log.debug("{} simulating delay of {}ms before storing id={}", nodeId, replicationDelayMs, message.getId());
        }
        sleep(replicationDelayMs);

        Receipt receipt = store(message);
        logReceipt(message.getId(), receipt);
        return receipt.outcome();
    }

    /* The outcome plus the state right after it, captured under the lock so the log line is consistent */
    private record Receipt(ReceiveOutcome outcome, long nextExpected, List<Long> pendingIds) {}

    /* The three receive steps in one critical section: each step reads what the previous one wrote */
    private Receipt store(Message message) {
        long id = message.getId();
        synchronized (lock) {
            /* (1) Duplicate: already visible or already waiting; keep the first copy */
            if (id < nextExpected || pending.containsKey(id)) {
                return new Receipt(ReceiveOutcome.DUPLICATE, nextExpected, List.of());
            }
            /* (2) Buffer */
            pending.put(id, message);
            /* (3) Drain: release the arrival and every buffered successor it unblocks */
            boolean applied = false;
            Message next;
            while ((next = pending.remove(nextExpected)) != null) {
                messages.append(next);
                nextExpected++;
                applied = true;
            }
            return applied
                    ? new Receipt(ReceiveOutcome.APPLIED, nextExpected, List.of())
                    : new Receipt(ReceiveOutcome.BUFFERED, nextExpected, new ArrayList<>(pending.keySet()));
        }
    }

    /* One line per receive, logged outside the lock */
    private void logReceipt(long id, Receipt receipt) {
        switch (receipt.outcome()) {
            case APPLIED -> log.info("{} applied id={} (visible up to {})",
                    nodeId, id, receipt.nextExpected() - 1);
            case BUFFERED -> log.info("{} buffered id={}, waiting for id={} (pending {})",
                    nodeId, id, receipt.nextExpected(), receipt.pendingIds());
            case DUPLICATE -> log.info("{} ignored duplicate id={}", nodeId, id);
        }
    }


    private static void sleep(long milliseconds) {
        if (milliseconds <= 0) {
            return;
        }
        try {
            Thread.sleep(milliseconds);
        }
        catch(InterruptedException e) {
            /* Restore interrupted indication before doing anything else */
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while simulating replication delay", e);
        }
    }
}

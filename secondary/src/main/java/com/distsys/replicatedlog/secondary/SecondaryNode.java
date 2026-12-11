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
 * alone can't make the combination atomic. The simulated delay runs outside the lock.
 *
 * Acks on receipt: the caller acks once receiveMessage returns, whatever the outcome, duplicates included.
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

    public ReceiveOutcome receiveMessage(Message message) {
        ReceiveOutcome outcome = store(message);

        /* Delay after storing, prior to ack - so GET mid-delay already reflects the message.
           Outside the lock: a slow ack must not block other arrivals or readers */
        log.info("{} received id={} -> {}, simulating delay of {}ms", nodeId, message.getId(), outcome, replicationDelayMs);
        sleep(replicationDelayMs);
        return outcome;
    }

    /* The three receive steps in one critical section: each step reads what the previous one wrote */
    private ReceiveOutcome store(Message message) {
        long id = message.getId();
        synchronized (lock) {
            /* (1) Duplicate: already visible or already waiting; keep the first copy */
            if (id < nextExpected || pending.containsKey(id)) {
                return ReceiveOutcome.DUPLICATE;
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
            return applied ? ReceiveOutcome.APPLIED : ReceiveOutcome.BUFFERED;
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

package com.distsys.replicatedlog.secondary;

import java.util.List;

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
 *
 * TODO Milestone 6.6: still Iteration 1 behaviour (append in arrival order, everything APPLIED, nothing pending);
 * SecondaryNodeTest has the ordering tests that are red until then.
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

    private final MessageStore messages = new MessageStore();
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
        return List.of();
    }

    public ReceiveOutcome receiveMessage(Message message) {
        /* Replicate message*/
        messages.append(message);

        /* Delay after replication, prior to ack - so GET mid-delay includes message */
        log.info("{} stored message id={}, simulating delay of {}ms", nodeId, message.getId(), replicationDelayMs);

        sleep(replicationDelayMs);
        return ReceiveOutcome.APPLIED;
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

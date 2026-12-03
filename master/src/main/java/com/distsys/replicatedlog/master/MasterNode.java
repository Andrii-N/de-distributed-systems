package com.distsys.replicatedlog.master;

import java.util.List;
import java.util.Objects;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.distsys.replicatedlog.common.MessageStore;
import com.distsys.replicatedlog.common.Message;

/**
 * The master's authoritative log, no HTTP; used by the HTTP adapter and the test harness.
 * {@link #appendMsg(String, int)} assigns the id, appends locally and blocks until the write concern is met;
 * {@link #listMsgs} returns the log in id order.
 */
public final class MasterNode {

    private static final Logger log = LoggerFactory.getLogger(MasterNode.class);

    private final MessageStore messages = new MessageStore();
    /*
     * Guards "assign id + append" as one step. Private, not `this`, so no outside code can synchronize
     * on it and join our locking by accident. synchronized is enough: no tryLock, timeouts or fairness needed.
     */
    private final Object appendLock = new Object();
    /* Next id to assign; only read and written while holding appendLock, so a plain long is enough */
    private long nextId = 1;
    private final ReplicationCoordinator coordinator;

    public MasterNode(ReplicationCoordinator coordinator) {
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
    }

    /**
     * Write concern 1 (master only): see {@link #appendMsg(String, int)}. A missing w means 1 (design doc, section 7a).
     */
    public Message appendMsg(String text) {
        return appendMsg(text, 1);
    }

    /**
     * Appends the message and returns once the master plus {@code w - 1} secondaries hold it.
     * Every secondary still receives it; those not waited for finish in the background.
     * "w" must be in [1, {@link #maxWriteConcern()}], checked before an id is assigned, so a rejected write never leaves a gap in the ids (secondaries would wait forever for it).
     * Only "assign id + timestamp + append" is atomic, so the master's log stays in id order with no gaps.
     * Replication runs outside the lock: concurrent writes wait only for their own acks.
     * The message is appended before replication, so it stays in the master's log even when replication fails; nothing is rolled back (design doc, section 7d).
     */
    public Message appendMsg(String text, int w) {
        if (w < 1 || w > maxWriteConcern()) {
            throw new IllegalArgumentException("Write concern w must be between 1 and " + maxWriteConcern() + ", got: " + w);
        }

        Message message;
        synchronized (appendLock) {
            message = new Message(nextId++, text, System.currentTimeMillis());
            messages.append(message);
        }

        log.info("Appended message id={} to master log (w={}), replicating to secondaries", message.getId(), w);
        /* Outside the lock; the master's own copy is the first of the w */
        coordinator.replicate(message, w - 1);

        return message;
    }

    /**
     * Highest valid write concern: the master plus every secondary (n + 1)
     */
    public int maxWriteConcern() {
        return coordinator.secondaryCount() + 1;
    }

    /**
     * Copy of the master's log, so callers can't append around {@link #appendMsg}
     */
    public List<Message> listMsgs() {
        return messages.snapshot();
    }
}

package com.distsys.replicatedlog.master;

import java.util.List;
import java.util.Objects;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.distsys.replicatedlog.common.MessageStore;
import com.distsys.replicatedlog.common.Message;

/**
 * The master's authoritative log, no HTTP; used by the HTTP adapter and the test harness.
 * {@link #appendMsg} assigns the id, appends locally and blocks until the message has been
 * replicated to every secondary; {@link #listMsgs} returns the log in id order.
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
     * Only "assign id + timestamp + append" is atomic, so the master's log stays in id order with no gaps.
     * Replication runs outside the lock: concurrent writes wait only for their own acks, not for each other's.
     * The message is appended before replication, so it stays in the master's log even when replication fails.
     */
    public Message appendMsg(String text) {
        Message message;
        synchronized (appendLock) {
            message = new Message(nextId++, text, System.currentTimeMillis());
            messages.append(message);
        }

        log.info("Appended message id={} to master log, replicating to secondaries", message.getId());
        /* Every secondary, as before; write concern (appendMsg(text, w)) comes in Milestone 5.4 */
        coordinator.replicate(message, coordinator.secondaryCount()); // outside the lock
    

        return message;
    }

    /**
     * Copy of the master's log, so callers can't append around {@link #appendMsg}
     */
    public List<Message> listMsgs() {
        return messages.snapshot();
    }
}

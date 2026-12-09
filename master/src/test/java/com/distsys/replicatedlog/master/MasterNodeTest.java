package com.distsys.replicatedlog.master;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import com.distsys.replicatedlog.common.Message;
import com.distsys.replicatedlog.common.ReplicationException;
import com.distsys.replicatedlog.common.Transport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/**
 * Master logic without HTTP: the coordinator runs on a lambda transport
 */
public class MasterNodeTest {

    @Test
    void assignsSequentialIdsAndListsMessagesInOrder() {
        MasterNode master = masterWith((from, to, message) -> CompletableFuture.completedFuture(null));

        Message first = master.appendMsg("first");
        Message second = master.appendMsg("second");
        Message third = master.appendMsg("third");

        assertEquals(List.of(1L, 2L, 3L), List.of(first.getId(), second.getId(), third.getId()));
        assertEquals(List.of(first, second, third), master.listMsgs());
    }

    @Test
    void replicatesEveryAppendedMessage() {
        List<Long> sentIds = new CopyOnWriteArrayList<>();
        MasterNode master = masterWith((from, to, message) -> {
            sentIds.add(message.getId());
            return CompletableFuture.completedFuture(null);
        });

        master.appendMsg("first");
        master.appendMsg("second");

        assertEquals(List.of(1L, 2L), sentIds);
    }

    @Test
    void listMsgsReturnsCopyThatDoesNotChangeTheNode() {
        MasterNode master = masterWith((from, to, message) -> CompletableFuture.completedFuture(null));
        master.appendMsg("first");

        master.listMsgs().add(new Message(99, "injected", 1L));

        assertEquals(1, master.listMsgs().size());
    }

    /**
     * No rollback (design doc, section 7d): the message is appended before replication, so a failed write
     * (client gets 502) still leaves it in the master's log. w = 2 because the failing secondary must be waited for;
     * with w = 1 the write would succeed.
     */
    @Test
    void failedReplicationThrowsButKeepsMessageInMasterLog() {
        MasterNode master = masterWith((from, to, message) ->
                CompletableFuture.failedFuture(new ReplicationException("simulated failure")));

        assertThrows(ReplicationException.class, () -> master.appendMsg("lost?", 2));

        assertEquals(1, master.listMsgs().size());
        assertEquals("lost?", master.listMsgs().get(0).getText());
    }

    @Test
    void maxWriteConcernIsMasterPlusEverySecondary() {
        MasterNode master = new MasterNode(new ReplicationCoordinator(
                (from, to, message) -> CompletableFuture.completedFuture(null), "master", List.of("secondary1", "secondary2")));

        assertEquals(3, master.maxWriteConcern());
    }

    /** A rejected write must not consume an id: a gap would make secondaries wait forever for the missing one */
    @Test
    void rejectsWriteConcernOutOfRangeWithoutConsumingAnId() {
        MasterNode master = masterWith((from, to, message) -> CompletableFuture.completedFuture(null));

        assertThrows(IllegalArgumentException.class, () -> master.appendMsg("w=0", 0));
        assertThrows(IllegalArgumentException.class, () -> master.appendMsg("w=-1", -1));
        assertThrows(IllegalArgumentException.class, () -> master.appendMsg("w=3", 3));

        assertEquals(List.of(), master.listMsgs());
        assertEquals(1, master.appendMsg("first valid", 2).getId());
    }

    /** No w means 1 (design doc, section 7a): returns even though the secondary never acks */
    @Test
    void appendWithoutWriteConcernIsMasterOnly() {
        MasterNode master = masterWith((from, to, message) -> new CompletableFuture<>());

        Message message = assertTimeoutPreemptively(Duration.ofSeconds(2), () -> master.appendMsg("w defaults to 1"));

        assertEquals(List.of(message), master.listMsgs());
    }

    @Test
    void writeConcernOfAllWaitsForTheSecondary() {
        CompletableFuture<Void> ack = new CompletableFuture<>();
        MasterNode master = masterWith((from, to, message) -> ack);
        CompletableFuture<Message> append = CompletableFuture.supplyAsync(() -> master.appendMsg("all", 2));

        assertThrows(TimeoutException.class, () -> append.get(200, TimeUnit.MILLISECONDS), "w=2 must wait for the ack");
        ack.complete(null);

        assertEquals("all", assertTimeoutPreemptively(Duration.ofSeconds(2), () -> append.get()).getText());
    }

    private static MasterNode masterWith(Transport transport) {
        return new MasterNode(new ReplicationCoordinator(transport, "master", List.of("secondary1")));
    }
}

package com.distsys.replicatedlog.harness;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.distsys.replicatedlog.master.MasterNode;
import com.distsys.replicatedlog.master.ReplicationCoordinator;
import com.distsys.replicatedlog.secondary.SecondaryNode;

/**
 * Test fixture: one master and the given secondaries, wired over a fresh {@link MockedTransport}.
 * Registered ids and the coordinator's target ids come from the same list, so they can't drift apart.
 * No assertions or waiting here; create one per test and close it afterwards.
 */
final class Cluster implements AutoCloseable {

    static final String MASTER_ID = "master";

    private final MockedTransport transport;
    /* LinkedHashMap keeps the given order, so dispatch order and logs are the same every run */
    private final Map<String, SecondaryNode> secondaries = new LinkedHashMap<>();
    private final MasterNode master;

    /** Jitter seed picked by the transport; read it with transport().seed() */
    Cluster(String... secondaryIds) {
        this(new MockedTransport(), secondaryIds);
    }

    /** Fixed jitter seed, to replay the delays of a failing run */
    Cluster(long seed, String... secondaryIds) {
        this(new MockedTransport(seed), secondaryIds);
    }

    private Cluster(MockedTransport transport, String... secondaryIds) {
        this.transport = transport;
        if (secondaryIds.length == 0) {
            throw new IllegalArgumentException("Cluster needs at least one secondary");
        }
        for (String id : secondaryIds) {
            SecondaryNode node = new SecondaryNode(id, 0);
            transport.register(node);
            secondaries.put(id, node);
        }
        ReplicationCoordinator coordinator = new ReplicationCoordinator(transport, MASTER_ID, List.copyOf(secondaries.keySet()));
        master = new MasterNode(coordinator);
    }

    MasterNode master() {
        return master;
    }

    SecondaryNode secondary(String id) {
        SecondaryNode node = secondaries.get(id);
        if (node == null) {
            throw new IllegalArgumentException("No secondary '" + id + "' in this cluster, have " + secondaries.keySet());
        }
        return node;
    }

    MockedTransport transport() {
        return transport;
    }

    @Override
    public void close() {
        transport.close();
    }
}

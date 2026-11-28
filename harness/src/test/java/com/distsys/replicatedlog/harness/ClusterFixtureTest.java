package com.distsys.replicatedlog.harness;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class ClusterFixtureTest {

    private final Cluster cluster = new Cluster("secondary1", "secondary2");

    @AfterEach
    void tearDown() {
        cluster.close();
    }

    @Test
    void exposesSecondariesByTheirIds() {
        assertEquals("secondary1", cluster.secondary("secondary1").getNodeId());
        assertEquals("secondary2", cluster.secondary("secondary2").getNodeId());
    }

    @Test
    void unknownSecondaryIdFailsLoudly() {
        assertThrows(IllegalArgumentException.class, () -> cluster.secondary("secondry2"));
    }

    @Test
    void rejectsClusterWithoutSecondaries() {
        assertThrows(IllegalArgumentException.class, Cluster::new);
    }
}

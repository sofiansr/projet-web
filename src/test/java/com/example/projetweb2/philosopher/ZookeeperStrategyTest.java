package com.example.projetweb2.philosopher;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;

class ZookeeperStrategyTest {

    @Test
    void locksForksInAscendingOrderIncludingWraparound() {
        assertArrayEquals(new int[]{0, 4}, ZookeeperStrategy.orderedForks(4, 0));
    }
}

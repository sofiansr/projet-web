package com.example.projetweb2.philosopher;

import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ZookeeperStrategyTest {

    @Test
    void locksForksInAscendingOrderIncludingWraparound() {
        assertArrayEquals(new int[]{0, 4}, ZookeeperStrategy.orderedForks(4, 0));
    }

    @Test
    void neighboringPhilosophersCannotHoldSharedForkAtTheSameTime() throws Exception {
        try (TestingServer server = new TestingServer()) {
            ZookeeperStrategy philosopher0 = new ZookeeperStrategy(server.getConnectString(), 5);
            ZookeeperStrategy philosopher4 = new ZookeeperStrategy(server.getConnectString(), 5);
            ExecutorService executor = Executors.newFixedThreadPool(2);
            CountDownLatch philosopher0HoldingForks = new CountDownLatch(1);
            CountDownLatch releasePhilosopher0 = new CountDownLatch(1);
            CountDownLatch philosopher4HoldingForks = new CountDownLatch(1);
            AtomicInteger concurrentHolders = new AtomicInteger();
            AtomicInteger maximumConcurrentHolders = new AtomicInteger();

            try {
                Future<?> philosopher0Task = executor.submit(() -> {
                    philosopher0.acquireForks(0);
                    try {
                        int holders = concurrentHolders.incrementAndGet();
                        maximumConcurrentHolders.accumulateAndGet(holders, Math::max);
                        philosopher0HoldingForks.countDown();
                        assertTrue(releasePhilosopher0.await(10, TimeUnit.SECONDS));
                    } finally {
                        concurrentHolders.decrementAndGet();
                        philosopher0.releaseForks(0);
                    }
                    return null;
                });

                assertTrue(philosopher0HoldingForks.await(10, TimeUnit.SECONDS));

                Future<?> philosopher4Task = executor.submit(() -> {
                    philosopher4.acquireForks(4);
                    boolean countedAsHolder = false;
                    try {
                        int holders = concurrentHolders.incrementAndGet();
                        countedAsHolder = true;
                        maximumConcurrentHolders.accumulateAndGet(holders, Math::max);
                        philosopher4HoldingForks.countDown();
                    } finally {
                        if (countedAsHolder) {
                            concurrentHolders.decrementAndGet();
                        }
                        philosopher4.releaseForks(4);
                    }
                    return null;
                });

                assertFalse(philosopher4HoldingForks.await(500, TimeUnit.MILLISECONDS),
                        "Philosopher 4 must wait for the fork shared with philosopher 0");
                releasePhilosopher0.countDown();
                assertTrue(philosopher4HoldingForks.await(10, TimeUnit.SECONDS));
                philosopher0Task.get(10, TimeUnit.SECONDS);
                philosopher4Task.get(10, TimeUnit.SECONDS);
                assertEquals(1, maximumConcurrentHolders.get());
            } finally {
                releasePhilosopher0.countDown();
                executor.shutdownNow();
                executor.awaitTermination(10, TimeUnit.SECONDS);
                philosopher0.close();
                philosopher4.close();
            }
        }
    }
}

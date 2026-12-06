package com.example.projetweb2.philosopher;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.curator.framework.recipes.locks.InterProcessMutex;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import jakarta.annotation.PreDestroy;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Set;

@Component
@Profile("zookeeper")
public class ZookeeperStrategy implements EatingStrategy {

    private final CuratorFramework client;
    private final int totalPhilosophers;
    private final Map<Integer, ForkLocks> locksByPhilosopher = new ConcurrentHashMap<>();
    private final Set<Integer> philosophersWithLocks = ConcurrentHashMap.newKeySet();

    public ZookeeperStrategy(@Value("${ZOOKEEPER_CONNECT:localhost:2181}") String zookeeperConnect,
                             @Value("${TOTAL_PHILOSOPHERS:5}") int totalPhilosophers) {
        if (totalPhilosophers < 2) {
            throw new IllegalArgumentException("TOTAL_PHILOSOPHERS must be at least 2");
        }
        this.totalPhilosophers = totalPhilosophers;
        this.client = CuratorFrameworkFactory.newClient(zookeeperConnect, new ExponentialBackoffRetry(1000, 3));
        this.client.start();
    }

    @Override
    public void acquireForks(int philosopherId) throws Exception {
        if (!philosophersWithLocks.add(philosopherId)) {
            throw new IllegalStateException("Philosopher " + philosopherId + " already holds forks");
        }
        int left = normalizeFork(philosopherId);
        int right = normalizeFork(philosopherId + 1);
        int[] orderedForks = orderedForks(left, right);

        InterProcessMutex firstLock = new InterProcessMutex(client, "/forks/" + orderedForks[0]);
        InterProcessMutex secondLock = new InterProcessMutex(client, "/forks/" + orderedForks[1]);

        boolean firstAcquired = false;
        boolean completed = false;
        try {
            firstLock.acquire();
            firstAcquired = true;
            secondLock.acquire();
            locksByPhilosopher.put(philosopherId, new ForkLocks(firstLock, secondLock));
            completed = true;
        } finally {
            if (!completed) {
                try {
                    if (firstAcquired) {
                        firstLock.release();
                    }
                } finally {
                    philosophersWithLocks.remove(philosopherId);
                }
            }
        }
    }

    @Override
    public void releaseForks(int philosopherId) throws Exception {
        ForkLocks forkLocks = locksByPhilosopher.remove(philosopherId);
        if (forkLocks == null) {
            throw new IllegalStateException("Philosopher " + philosopherId + " does not hold forks");
        }
        Exception releaseFailure = null;
        try {
            forkLocks.second.release();
        } catch (Exception exception) {
            releaseFailure = exception;
        }
        try {
            forkLocks.first.release();
        } catch (Exception exception) {
            if (releaseFailure == null) {
                releaseFailure = exception;
            } else {
                releaseFailure.addSuppressed(exception);
            }
        } finally {
            philosophersWithLocks.remove(philosopherId);
        }
        if (releaseFailure != null) {
            throw releaseFailure;
        }
    }

    static int[] orderedForks(int firstFork, int secondFork) {
        return new int[]{Math.min(firstFork, secondFork), Math.max(firstFork, secondFork)};
    }

    @PreDestroy
    public void close() {
        client.close();
    }

    private int normalizeFork(int forkIndex) {
        return Math.floorMod(forkIndex, totalPhilosophers);
    }

    private record ForkLocks(InterProcessMutex first, InterProcessMutex second) {
    }
}

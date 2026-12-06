package com.example.projetweb2.supervisor;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

@RestController
@Profile("supervisor")
public class SupervisorController {

    private enum SupervisorMode {
        ONE_BY_ONE,
        NO_LOCK,
        WITH_LOCK
    }

    private final int totalPhilosophers;
    private final SupervisorMode mode;
    private final ConcurrentHashMap<Integer, Integer> forkOwners = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Integer, Integer> firstForkByPhilosopher = new ConcurrentHashMap<>();
    private final ReentrantLock lock = new ReentrantLock();

    public SupervisorController(@Value("${TOTAL_PHILOSOPHERS:5}") int totalPhilosophers,
                                @Value("${SUPERVISOR_MODE:ONE_BY_ONE}") String supervisorMode) {
        if (totalPhilosophers < 2) {
            throw new IllegalArgumentException("TOTAL_PHILOSOPHERS must be at least 2");
        }
        this.totalPhilosophers = totalPhilosophers;
        this.mode = SupervisorMode.valueOf(supervisorMode);
    }

    @PostMapping("/forks/acquire")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void acquire(@RequestParam int philosopherId) {
        validatePhilosopherId(philosopherId);
        switch (mode) {
            case ONE_BY_ONE -> acquireOneByOne(philosopherId);
            case NO_LOCK -> acquirePairWithoutLock(philosopherId);
            case WITH_LOCK -> acquirePairWithLock(philosopherId);
        }
    }

    @PostMapping("/forks/release")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void release(@RequestParam int philosopherId) {
        validatePhilosopherId(philosopherId);
        switch (mode) {
            case ONE_BY_ONE -> releaseOneByOne(philosopherId);
            case NO_LOCK -> releasePair(philosopherId);
            case WITH_LOCK -> releasePairWithLock(philosopherId);
        }
    }

    private synchronized void acquireOneByOne(int philosopherId) {
        int left = normalizeFork(philosopherId);
        int right = normalizeFork(philosopherId + 1);
        Integer firstFork = firstForkByPhilosopher.get(philosopherId);

        if (firstFork == null) {
            acquireFork(left, philosopherId);
            firstForkByPhilosopher.put(philosopherId, left);
            return;
        }
        if (firstFork != left || forkOwners.containsKey(right)) {
            throw conflict("Fork " + right + " is already in use");
        }
        acquireFork(right, philosopherId);
        firstForkByPhilosopher.remove(philosopherId);
    }

    private synchronized void releaseOneByOne(int philosopherId) {
        forkOwners.remove(normalizeFork(philosopherId), philosopherId);
        forkOwners.remove(normalizeFork(philosopherId + 1), philosopherId);
        firstForkByPhilosopher.remove(philosopherId);
    }

    private void acquirePairWithoutLock(int philosopherId) {
        int left = normalizeFork(philosopherId);
        int right = normalizeFork(philosopherId + 1);

        if (forkOwners.containsKey(left) || forkOwners.containsKey(right)) {
            throw conflict("At least one fork is already in use");
        }
        forkOwners.put(left, philosopherId);
        forkOwners.put(right, philosopherId);
    }

    private void acquirePairWithLock(int philosopherId) {
        int left = normalizeFork(philosopherId);
        int right = normalizeFork(philosopherId + 1);

        lock.lock();
        try {
            if (forkOwners.containsKey(left) || forkOwners.containsKey(right)) {
                throw conflict("At least one fork is already in use");
            }
            forkOwners.put(left, philosopherId);
            forkOwners.put(right, philosopherId);
        } finally {
            lock.unlock();
        }
    }

    private void releasePair(int philosopherId) {
        forkOwners.remove(normalizeFork(philosopherId), philosopherId);
        forkOwners.remove(normalizeFork(philosopherId + 1), philosopherId);
    }

    private void releasePairWithLock(int philosopherId) {
        lock.lock();
        try {
            releasePair(philosopherId);
        } finally {
            lock.unlock();
        }
    }

    private void acquireFork(int fork, int philosopherId) {
        if (forkOwners.putIfAbsent(fork, philosopherId) != null) {
            throw conflict("Fork " + fork + " is already in use");
        }
    }

    private void validatePhilosopherId(int philosopherId) {
        if (philosopherId < 0 || philosopherId >= totalPhilosophers) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "philosopherId must be between 0 and " + (totalPhilosophers - 1));
        }
    }

    private int normalizeFork(int forkIndex) {
        return Math.floorMod(forkIndex, totalPhilosophers);
    }

    private ResponseStatusException conflict(String message) {
        return new ResponseStatusException(HttpStatus.CONFLICT, message);
    }
}

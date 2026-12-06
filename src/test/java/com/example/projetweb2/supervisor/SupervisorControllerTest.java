package com.example.projetweb2.supervisor;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SupervisorControllerTest {

    @Test
    void oneByOneAcquiresTwoForksWithSeparateCalls() {
        SupervisorController supervisor = supervisor("ONE_BY_ONE");

        supervisor.acquire(0);
        supervisor.acquire(0);
        supervisor.acquire(4);
        assertConflict(() -> supervisor.acquire(4));

        supervisor.release(0);
        supervisor.acquire(4);
    }

    @Test
    void oneByOneRejectsReleasingAnotherPhilosophersFork() {
        SupervisorController supervisor = supervisor("ONE_BY_ONE");

        supervisor.acquire(0);
        supervisor.acquire(0);
        supervisor.release(4);

        supervisor.acquire(4);
        assertConflict(() -> supervisor.acquire(4));
        supervisor.release(0);
        supervisor.acquire(4);
    }

    @Test
    void withLockAcquiresAndReleasesBothForksAtomically() {
        SupervisorController supervisor = supervisor("WITH_LOCK");

        supervisor.acquire(0);
        assertConflict(() -> supervisor.acquire(4));

        supervisor.release(4);
        assertConflict(() -> supervisor.acquire(4));

        supervisor.release(0);
        supervisor.acquire(4);
    }

    @Test
    void noLockModeSupportsPairAcquisitionAndOwnerCheckedRelease() {
        SupervisorController supervisor = supervisor("NO_LOCK");

        supervisor.acquire(0);
        assertConflict(() -> supervisor.acquire(4));

        supervisor.release(4);
        assertConflict(() -> supervisor.acquire(4));

        supervisor.release(0);
        supervisor.acquire(4);
    }

    @Test
    void rejectsPhilosopherIdsOutsideConfiguredRange() {
        SupervisorController supervisor = supervisor("WITH_LOCK");

        ResponseStatusException exception = assertThrows(
                ResponseStatusException.class, () -> supervisor.acquire(5));

        assertEquals(HttpStatus.BAD_REQUEST, exception.getStatusCode());
    }

    private SupervisorController supervisor(String mode) {
        return new SupervisorController(5, mode);
    }

    private void assertConflict(Runnable action) {
        ResponseStatusException exception = assertThrows(ResponseStatusException.class, action::run);
        assertEquals(HttpStatus.CONFLICT, exception.getStatusCode());
    }
}

package com.example.projetweb2.monitor;

import com.example.projetweb2.common.PhilosopherEvent;
import com.example.projetweb2.common.PhilosopherState;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MonitorControllerTest {

    @Test
    void dashboardReturnsHistorySortedByLamportTimestampThenPhilosopherId() throws Exception {
        MonitorController monitor = new MonitorController(5);
        PhilosopherEvent later = new PhilosopherEvent(0, PhilosopherState.DONE, 3);
        PhilosopherEvent sameTimeHigherId = new PhilosopherEvent(2, PhilosopherState.HUNGRY, 1);
        PhilosopherEvent sameTimeLowerId = new PhilosopherEvent(1, PhilosopherState.EATING, 1);
        monitor.onEvent("{\"philosopherId\":0,\"state\":\"DONE\",\"logicalTimestamp\":3}");
        monitor.onEvent("{\"philosopherId\":2,\"state\":\"HUNGRY\",\"logicalTimestamp\":1}");
        monitor.onEvent("{\"philosopherId\":1,\"state\":\"EATING\",\"logicalTimestamp\":1}");
        assertEquals(List.of(sameTimeLowerId, sameTimeHigherId, later), monitor.dashboard());
    }

    @Test
    void recordsCollisionWhenNeighborStartsEatingAndClearsItWhenNeighborFinishes() throws Exception {
        MonitorController monitor = new MonitorController(5);
        monitor.onEvent("{\"philosopherId\":0,\"state\":\"EATING\",\"logicalTimestamp\":2}");
        monitor.onEvent("{\"philosopherId\":1,\"state\":\"EATING\",\"logicalTimestamp\":3}");
        assertEquals(List.of(new MonitorController.EatingViolation(1, 0, 3, 2)), monitor.violations());
        monitor.onEvent("{\"philosopherId\":0,\"state\":\"DONE\",\"logicalTimestamp\":4}");
        monitor.onEvent("{\"philosopherId\":1,\"state\":\"DONE\",\"logicalTimestamp\":5}");
        monitor.onEvent("{\"philosopherId\":0,\"state\":\"EATING\",\"logicalTimestamp\":6}");
        assertEquals(1, monitor.violations().size());
    }

    @Test
    void detectsCollisionAcrossTheLastAndFirstPhilosophers() throws Exception {
        MonitorController monitor = new MonitorController(5);
        monitor.onEvent("{\"philosopherId\":4,\"state\":\"EATING\",\"logicalTimestamp\":7}");
        monitor.onEvent("{\"philosopherId\":0,\"state\":\"EATING\",\"logicalTimestamp\":9}");
        assertEquals(List.of(new MonitorController.EatingViolation(0, 4, 9, 7)), monitor.violations());
    }

    @Test
    void allowsNeighborsInTokenModeButFlagsMoreThanHalfEatingSimultaneously() throws Exception {
        MonitorController monitor = new MonitorController(5, false);
        monitor.onEvent("{\"philosopherId\":0,\"state\":\"EATING\",\"logicalTimestamp\":1}");
        monitor.onEvent("{\"philosopherId\":1,\"state\":\"EATING\",\"logicalTimestamp\":2}");
        assertTrue(monitor.violations().isEmpty());

        monitor.onEvent("{\"philosopherId\":2,\"state\":\"EATING\",\"logicalTimestamp\":3}");
        assertEquals(1, monitor.violations().size());
    }
}
package com.example.projetweb2.monitor;

import com.example.projetweb2.common.PhilosopherEvent;
import com.example.projetweb2.common.PhilosopherState;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class MonitorControllerTest {

    @Test
    void dashboardReturnsHistorySortedByLamportTimestampThenPhilosopherId() throws Exception {
        MonitorController monitor = new MonitorController();
        PhilosopherEvent later = new PhilosopherEvent(0, PhilosopherState.DONE, 3);
        PhilosopherEvent sameTimeHigherId = new PhilosopherEvent(2, PhilosopherState.HUNGRY, 1);
        PhilosopherEvent sameTimeLowerId = new PhilosopherEvent(1, PhilosopherState.EATING, 1);
        monitor.onEvent("{\"philosopherId\":0,\"state\":\"DONE\",\"logicalTimestamp\":3}");
        monitor.onEvent("{\"philosopherId\":2,\"state\":\"HUNGRY\",\"logicalTimestamp\":1}");
        monitor.onEvent("{\"philosopherId\":1,\"state\":\"EATING\",\"logicalTimestamp\":1}");

        assertEquals(List.of(sameTimeLowerId, sameTimeHigherId, later), monitor.dashboard());
    }
}

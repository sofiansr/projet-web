package com.example.projetweb2.monitor;

import com.example.projetweb2.common.PhilosopherEvent;
import com.example.projetweb2.common.PhilosopherState;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@RestController
@Profile("monitor")
public class MonitorController {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final int totalPhilosophers;
    private final boolean checkNeighbors;
    private final List<PhilosopherEvent> history = new ArrayList<>();
    private final List<EatingViolation> violations = new ArrayList<>();
    private final Map<Integer, PhilosopherEvent> currentEvents = new HashMap<>();

    @Autowired
    public MonitorController(
            @Value("${TOTAL_PHILOSOPHERS:5}") int totalPhilosophers,
            @Value("${CHECK_NEIGHBORS:true}") boolean checkNeighbors) {
        if (totalPhilosophers < 2) {
            throw new IllegalArgumentException("TOTAL_PHILOSOPHERS must be at least 2");
        }
        this.totalPhilosophers = totalPhilosophers;
        this.checkNeighbors = checkNeighbors;
    }

    MonitorController(int totalPhilosophers) {
        this(totalPhilosophers, true);
    }

    @KafkaListener(topics = "philosopher-events", groupId = "monitor-dashboard")
    public synchronized void onEvent(String eventJson) throws JsonProcessingException {
        PhilosopherEvent event = objectMapper.readValue(eventJson, PhilosopherEvent.class);
        if (event.philosopherId() < 0 || event.philosopherId() >= totalPhilosophers) {
            throw new IllegalArgumentException("philosopherId is outside the configured range");
        }
        history.add(event);

        PhilosopherEvent previousEvent = currentEvents.get(event.philosopherId());
        if (event.state() == PhilosopherState.EATING
                && (previousEvent == null || previousEvent.state() != PhilosopherState.EATING)) {
            if (checkNeighbors) {
                for (int neighborId : neighboringPhilosophers(event.philosopherId())) {
                    PhilosopherEvent neighborEvent = currentEvents.get(neighborId);
                    if (neighborEvent != null && neighborEvent.state() == PhilosopherState.EATING) {
                        violations.add(new EatingViolation(
                                event.philosopherId(),
                                neighborId,
                                event.logicalTimestamp(),
                                neighborEvent.logicalTimestamp()));
                    }
                }
            } else {
                List<PhilosopherEvent> currentlyEating = currentEvents.values().stream()
                        .filter(e -> e.philosopherId() != event.philosopherId()
                                && e.state() == PhilosopherState.EATING)
                        .toList();
                if (currentlyEating.size() >= totalPhilosophers / 2) {
                    PhilosopherEvent other = currentlyEating.getFirst();
                    violations.add(new EatingViolation(
                            event.philosopherId(),
                            other.philosopherId(),
                            event.logicalTimestamp(),
                            other.logicalTimestamp()));
                }
            }
        }
        currentEvents.put(event.philosopherId(), event);
    }

    @GetMapping("/dashboard")
    public synchronized List<PhilosopherEvent> dashboard() {
        List<PhilosopherEvent> sorted = new ArrayList<>(history);
        sorted.sort(Comparator.comparingInt(PhilosopherEvent::logicalTimestamp)
                .thenComparingInt(PhilosopherEvent::philosopherId));
        return sorted;
    }

    @GetMapping("/dashboard/violations")
    public synchronized List<EatingViolation> violations() {
        return List.copyOf(violations);
    }

    private int[] neighboringPhilosophers(int philosopherId) {
        return new int[]{
                Math.floorMod(philosopherId - 1, totalPhilosophers),
                Math.floorMod(philosopherId + 1, totalPhilosophers)
        };
    }

    public record EatingViolation(
            int philosopherId,
            int neighborId,
            int logicalTimestamp,
            int neighborLogicalTimestamp) {
    }
}
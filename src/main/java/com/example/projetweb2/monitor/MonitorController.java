package com.example.projetweb2.monitor;

import com.example.projetweb2.common.PhilosopherEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

@RestController
@Profile("monitor")
public class MonitorController {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final List<PhilosopherEvent> history = new CopyOnWriteArrayList<>();

    @KafkaListener(topics = "philosopher-events", groupId = "monitor-dashboard")
    public void onEvent(String eventJson) throws JsonProcessingException {
        history.add(objectMapper.readValue(eventJson, PhilosopherEvent.class));
    }

    @GetMapping("/dashboard")
    public List<PhilosopherEvent> dashboard() {
        List<PhilosopherEvent> sorted = new ArrayList<>(history);
        sorted.sort(Comparator.comparingInt(PhilosopherEvent::logicalTimestamp)
                .thenComparingInt(PhilosopherEvent::philosopherId));
        return sorted;
    }
}

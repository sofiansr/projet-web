package com.example.projetweb2.common;

public record PhilosopherEvent(int philosopherId, PhilosopherState state, int logicalTimestamp) {
}

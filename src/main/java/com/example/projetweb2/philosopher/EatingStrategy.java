package com.example.projetweb2.philosopher;

// Design Pattern Strategy

public interface EatingStrategy {
    void acquireForks(int philosopherId) throws Exception;
    void releaseForks(int philosopherId) throws Exception;
}

package com.example.projetweb2.common;

import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicInteger;

@Component
public class LamportClock {

    private final AtomicInteger time = new AtomicInteger(0);

    // Avant événement local OU avant envoie
    public int tick() {
        return time.incrementAndGet();
    }

    // Maj à la reception d'un message horodaté : max(local, reçu) + 1
    public int update(int receivedTimestamp) {
        return time.updateAndGet(current -> Math.max(current, receivedTimestamp) + 1);
    }

    public int getTime() {
        return time.get();
    }
}
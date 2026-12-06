package com.example.projetweb2.unit;

import com.example.projetweb2.common.LamportClock;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tests unitaires de l'horloge logique de Lamport (common/LamportClock). */
class LamportClockTest {

    @Test
    void startsAtZero() {
        assertEquals(0, new LamportClock().getTime());
    }

    @Test
    void tickIncrementsByOneAndReturnsTheNewTime() {
        LamportClock clock = new LamportClock();
        assertEquals(1, clock.tick());
        assertEquals(2, clock.tick());
        assertEquals(2, clock.getTime());
    }

    @Test
    void receivingALargerTimestampJumpsAfterIt() {
        LamportClock clock = new LamportClock();
        clock.tick();
        assertEquals(11, clock.update(10)); // max(1, 10) + 1
    }

    @Test
    void receivingASmallerOrEqualTimestampOnlyAddsOne() {
        LamportClock clock = new LamportClock();
        clock.update(20); // 21
        assertEquals(22, clock.update(5));
        assertEquals(23, clock.update(22));
    }

    // Propriété fondamentale : si A envoie un message à B, la réception est datée après l'envoi.
    @Test
    void receptionIsAlwaysAfterTheSend() {
        LamportClock sender = new LamportClock();
        LamportClock receiver = new LamportClock();
        for (int i = 0; i < 50; i++) {
            sender.tick();
        }
        int sentAt = sender.tick();
        int receivedAt = receiver.update(sentAt);
        assertTrue(receivedAt > sentAt);
    }

    // L'horloge est partagée par les threads HTTP et la boucle du philosophe : aucun tick ne doit être perdu.
    @Test
    void concurrentTicksAreNeverLost() throws Exception {
        LamportClock clock = new LamportClock();
        ExecutorService pool = Executors.newFixedThreadPool(10);
        for (int t = 0; t < 10; t++) {
            pool.submit(() -> {
                for (int i = 0; i < 1_000; i++) {
                    clock.tick();
                }
            });
        }
        pool.shutdown();
        assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        assertEquals(10_000, clock.getTime());
    }

    // Mélange de tick() et update() concurrents : l'horloge ne recule jamais.
    @Test
    void timeNeverGoesBackwardsUnderConcurrentUpdates() throws Exception {
        LamportClock clock = new LamportClock();
        List<Callable<Void>> threads = new ArrayList<>();
        for (int t = 0; t < 4; t++) {
            int received = t * 100;
            threads.add(() -> {
                int previous = 0;
                for (int i = 0; i < 1_000; i++) {
                    int now = (i % 2 == 0) ? clock.tick() : clock.update(received);
                    if (now <= previous) {
                        throw new AssertionError("l'horloge a reculé : " + previous + " -> " + now);
                    }
                    previous = now;
                }
                return null;
            });
        }
        ExecutorService pool = Executors.newFixedThreadPool(4);
        for (Future<Void> f : pool.invokeAll(threads, 10, TimeUnit.SECONDS)) {
            f.get(); // relance l'éventuelle AssertionError du thread
        }
        pool.shutdown();
        // Chaque opération avance l'horloge d'au moins 1.
        assertTrue(clock.getTime() >= 4_000);
    }
}

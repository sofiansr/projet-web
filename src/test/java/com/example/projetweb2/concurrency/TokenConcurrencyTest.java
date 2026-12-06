package com.example.projetweb2.concurrency;

import com.example.projetweb2.common.LamportClock;
import com.example.projetweb2.philosopher.token.TokenStrategy;
import com.example.projetweb2.support.ForkRegistry;
import com.example.projetweb2.support.InMemoryTokenTransport;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicIntegerArray;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Concurrence sur le protocole à jetons (Dev 2) : 5 philosophes reliés par un réseau en
 * mémoire dont les messages arrivent avec des délais aléatoires, donc dans le désordre.
 *
 * <p>Complète TokenStrategyTest (Dev 2) : départ simultané, délais aléatoires, durée fixe,
 * vérification par un registre indépendant, et mesures d'équité pour le rapport.
 */
class TokenConcurrencyTest {

    private static final int N = 5;
    private static final long RUN_MS = 3_000;

    @Test
    void neighboursNeverEatTogetherAndEveryPhilosopherEats() {
        // Un interblocage bloquerait acquireForks() : le timeout le transforme en échec.
        assertTimeoutPreemptively(Duration.ofSeconds(30), this::runDinner);
    }

    private void runDinner() throws Exception {
        try (InMemoryTokenTransport network = new InMemoryTokenTransport(0, 3)) {
            List<TokenStrategy> philosophers = new ArrayList<>();
            for (int i = 0; i < N; i++) {
                philosophers.add(new TokenStrategy(i, N, network, new LamportClock()));
            }
            network.connect(philosophers);

            ForkRegistry registry = new ForkRegistry(N);
            AtomicIntegerArray meals = new AtomicIntegerArray(N);
            CountDownLatch start = new CountDownLatch(1);
            long deadline = System.currentTimeMillis() + RUN_MS;

            ExecutorService pool = Executors.newFixedThreadPool(N);
            List<Future<?>> loops = new ArrayList<>();
            for (int i = 0; i < N; i++) {
                int id = i;
                loops.add(pool.submit(() -> {
                    TokenStrategy me = philosophers.get(id);
                    start.await(); // situation symétrique : tout le monde a faim en même temps
                    while (System.currentTimeMillis() < deadline) {
                        me.acquireForks(id);

                        // Pendant que je mange, je détiens les deux fourchettes partagées avec
                        // mes voisins : aucun d'eux ne peut manger, sans risque de faux positif.
                        registry.take(id, id, (id + 1) % N);
                        assertFalse(philosophers.get((id + N - 1) % N).isEating(), "voisin gauche mange");
                        assertFalse(philosophers.get((id + 1) % N).isEating(), "voisin droit mange");
                        meals.incrementAndGet(id);
                        Thread.sleep(ThreadLocalRandom.current().nextInt(3)); // mange

                        registry.release(id, id, (id + 1) % N);
                        me.releaseForks(id);
                        Thread.sleep(ThreadLocalRandom.current().nextInt(3)); // pense
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> loop : loops) {
                loop.get(); // propage les AssertionError des threads
            }
            pool.shutdownNow();

            assertEquals(0, registry.violations(), "deux philosophes ont tenu la même fourchette");
            report(meals, network.messageCount());
        }
    }

    /** Absence de famine + mesures d'équité reprises dans le rapport. */
    private static void report(AtomicIntegerArray meals, long messages) {
        int total = 0;
        int min = Integer.MAX_VALUE;
        int max = 0;
        StringBuilder perPhilosopher = new StringBuilder();
        for (int i = 0; i < N; i++) {
            int m = meals.get(i);
            assertTrue(m > 0, "P" + i + " n'a jamais mangé : famine");
            total += m;
            min = Math.min(min, m);
            max = Math.max(max, m);
            perPhilosopher.append(" P").append(i).append('=').append(m);
        }
        System.out.printf("[MESURE] Jetons : %d repas en %d ms (%s), max/min = %.2f, %.1f messages par repas%n",
                total, RUN_MS, perPhilosopher.toString().trim(), (double) max / min, (double) messages / total);
    }
}

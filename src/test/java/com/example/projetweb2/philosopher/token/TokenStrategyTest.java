package com.example.projetweb2.philosopher.token;

import com.example.projetweb2.common.LamportClock;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TokenStrategyTest {

    @Test
    void fivePhilosophersEatWithoutDeadlockOrCollision() throws Exception {
        int n = 5; // création de 5 threads réutilisables (networkPool)
        int mealsPerPhilosopher = 20;

        List<TokenStrategy> philosophers = new ArrayList<>();
        ExecutorService networkPool = Executors.newFixedThreadPool(n);

        // Faux transport en mémoire qui simule des appels HTTP asynchrones (comme Tomcat)
        TokenTransport inMemoryTransport = new TokenTransport() {
            @Override
            public void sendRequest(int toPhilosopher, ForkRequest req) {
                networkPool.submit(() -> philosophers.get(toPhilosopher).onRequest(req));
            }

            @Override
            public void sendToken(int toPhilosopher, TokenMessage msg) {
                networkPool.submit(() -> philosophers.get(toPhilosopher).onToken(msg));
            }
        };

        for (int i = 0; i < n; i++) {
            philosophers.add(new TokenStrategy(i, n, inMemoryTransport, new LamportClock()));
        }

        ExecutorService philosopherPool = Executors.newFixedThreadPool(n);
        CountDownLatch allDone = new CountDownLatch(n);
        AtomicReference<Throwable> error = new AtomicReference<>();

        for (int i = 0; i < n; i++) {
            final int id = i;
            philosopherPool.submit(() -> {
                try {
                    TokenStrategy me = philosophers.get(id);
                    TokenStrategy left = philosophers.get((id - 1 + n) % n);
                    TokenStrategy right = philosophers.get((id + 1) % n);

                    for (int meal = 0; meal < mealsPerPhilosopher; meal++) {
                        me.acquireForks(id);

                        // Vérifie l'exclusion mutuelle : aucun voisin ne doit manger en même temps
                        if (left.isEating() || right.isEating()) {
                            throw new AssertionError("Collision détectée pour P" + id);
                        }

                        Thread.sleep(5);
                        me.releaseForks(id);
                    }
                } catch (Throwable t) {
                    error.compareAndSet(null, t);
                } finally {
                    allDone.countDown();
                }
            });
        }

        boolean finished = allDone.await(15, TimeUnit.SECONDS);
        philosopherPool.shutdownNow();
        networkPool.shutdownNow();

        assertNull(error.get(), () -> "Erreur pendant le test : " + error.get());
        assertTrue(finished, "Deadlock détecté : les philosophes n'ont pas fini de manger à temps");
    }
}
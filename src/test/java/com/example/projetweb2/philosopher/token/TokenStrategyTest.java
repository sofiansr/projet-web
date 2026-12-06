package com.example.projetweb2.philosopher.token;

import com.example.projetweb2.common.LamportClock;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TokenStrategyTest {

    @Test
    void fivePhilosophersEatWithoutDeadlockOrForkCollision() throws Exception {
        runSimulation(5, 20, 0.0, 0.0);
    }

    @Test
    void recoversFromPacketLossAndTokenSendFailuresWithoutLosingTokens() throws Exception {
        // 25 % de requêtes perdues silencieusement + 20 % d'échecs d'envoi de jeton (rollback)
        runSimulation(5, 10, 0.25, 0.20);
    }

    private void runSimulation(int n, int mealsPerPhilosopher, double requestDropRate, double tokenFailRate) throws Exception {
        List<TokenStrategy> philosophers = new ArrayList<>();
        ExecutorService networkPool = Executors.newFixedThreadPool(n);
        Random random = new Random(42);
        AtomicInteger droppedRequests = new AtomicInteger();
        AtomicInteger failedTokens = new AtomicInteger();

        TokenTransport transport = new TokenTransport() {
            @Override
            public void sendRequest(int toPhilosopher, ForkRequest req) {
                if (requestDropRate > 0 && nextDouble(random) < requestDropRate) {
                    droppedRequests.incrementAndGet();
                    return; // perte silencieuse : le demandeur devra retransmettre après timeout
                }
                if (!networkPool.isShutdown()) {
                    networkPool.submit(() -> philosophers.get(toPhilosopher).onRequest(req));
                }
            }

            @Override
            public void sendToken(int toPhilosopher, TokenMessage msg) {
                if (tokenFailRate > 0 && nextDouble(random) < tokenFailRate) {
                    failedTokens.incrementAndGet();
                    throw new IllegalStateException("Panne réseau simulée sur sendToken");
                }
                if (!networkPool.isShutdown()) {
                    networkPool.submit(() -> philosophers.get(toPhilosopher).onToken(msg));
                }
            }
        };

        for (int i = 0; i < n; i++) {
            philosophers.add(new TokenStrategy(i, n, 40L, transport, new LamportClock()));
        }

        ExecutorService philosopherPool = Executors.newFixedThreadPool(n);
        CountDownLatch allDone = new CountDownLatch(n);
        AtomicReference<Throwable> error = new AtomicReference<>();

        for (int i = 0; i < n; i++) {
            final int id = i;
            philosopherPool.submit(() -> {
                try {
                    TokenStrategy me = philosophers.get(id);
                    for (int meal = 0; meal < mealsPerPhilosopher; meal++) {
                        me.acquireForks(id);

                        Set<Integer> myForks = me.getEatingForks();
                        if (myForks.size() != 2) {
                            throw new AssertionError("P" + id + " mange avec " + myForks.size() + " fourchette(s)");
                        }
                        // Vérifie qu'aucun autre philosophe en train de manger ne partage une fourchette
                        for (int other = 0; other < n; other++) {
                            if (other == id) continue;
                            TokenStrategy peer = philosophers.get(other);
                            if (peer.isEating()) {
                                Set<Integer> peerForks = peer.getEatingForks();
                                for (int f : myForks) {
                                    if (peerForks.contains(f)) {
                                        throw new AssertionError("Collision sur le jeton " + f
                                                + " entre P" + id + " et P" + other);
                                    }
                                }
                            }
                        }

                        Thread.sleep(3);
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
        // Laisse les derniers messages en vol arriver avant de compter les jetons
        Thread.sleep(100);
        networkPool.shutdown();
        networkPool.awaitTermination(5, TimeUnit.SECONDS);

        assertNull(error.get(), () -> "Erreur pendant la simulation : " + error.get());
        assertTrue(finished, "Deadlock détecté : les philosophes n'ont pas terminé à temps");

        // Vérifie la conservation exacte des N jetons (0 perte, 0 duplication)
        Set<Integer> allOwned = new HashSet<>();
        int totalCount = 0;
        for (TokenStrategy p : philosophers) {
            Set<Integer> owned = p.getOwnedForks();
            totalCount += owned.size();
            allOwned.addAll(owned);
        }
        assertEquals(n, totalCount, "Le nombre total de jetons en circulation a changé");
        assertEquals(n, allOwned.size(), "Des jetons ont été perdus ou dupliqués");
    }

    private static synchronized double nextDouble(Random random) {
        return random.nextDouble();
    }
}
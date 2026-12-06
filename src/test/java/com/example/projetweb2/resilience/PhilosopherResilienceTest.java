package com.example.projetweb2.resilience;

import com.example.projetweb2.common.LamportClock;
import com.example.projetweb2.philosopher.SupervisorStrategy;
import com.example.projetweb2.philosopher.token.ForkRequest;
import com.example.projetweb2.philosopher.token.HttpTokenTransport;
import com.example.projetweb2.philosopher.token.TokenMessage;
import com.example.projetweb2.philosopher.token.TokenStrategy;
import com.example.projetweb2.philosopher.token.TokenTransport;
import com.example.projetweb2.support.ForkRegistry;
import com.example.projetweb2.support.InMemoryTokenTransport;
import com.example.projetweb2.support.Ports;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Résilience côté philosophes : délais de réponse, service indisponible, communication
 * interrompue. Superviseur (Dev 1) et protocole à jetons (Dev 2).
 */
class PhilosopherResilienceTest {

    private static final int N = 5;
    private final ExecutorService threads = Executors.newCachedThreadPool();
    private HttpServer fakeSupervisor;

    @AfterEach
    void cleanUp() {
        threads.shutdownNow();
        if (fakeSupervisor != null) {
            fakeSupervisor.stop(0);
        }
    }

    // ------------------------------------------------------------------ Superviseur

    @Test
    void supervisorDownMakesAcquireFailFastInsteadOfHanging() {
        SupervisorStrategy client = new SupervisorStrategy("http://localhost:" + Ports.free(), "WITH_LOCK");

        // L'exception remonte à PhilosopherRunner, qui la journalise et recommence son cycle.
        assertTimeoutPreemptively(Duration.ofSeconds(5),
                () -> assertThrows(ResourceAccessException.class, () -> client.acquireForks(0)));
    }

    @Test
    void supervisorErrorIsReportedAndNotRetriedForever() throws IOException {
        AtomicInteger calls = new AtomicInteger();
        startFakeSupervisor(500, 0, calls);
        SupervisorStrategy client = new SupervisorStrategy(fakeSupervisorUrl(), "WITH_LOCK");

        assertThrows(HttpServerErrorException.class, () -> client.acquireForks(0));
        assertEquals(1, calls.get()); // seul 409 (fourchette occupée) déclenche une nouvelle tentative
    }

    @Test
    void slowSupervisorIsWaitedFor() throws IOException {
        startFakeSupervisor(204, 500, new AtomicInteger());
        SupervisorStrategy client = new SupervisorStrategy(fakeSupervisorUrl(), "WITH_LOCK");

        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> client.acquireForks(0));
    }

    // ------------------------------------------------------------------ Jetons

    @Test
    void slowNetworkKeepsTheTokenProtocolSafeAndLive() {
        ForkRegistry registry = new ForkRegistry(N);
        // Messages retardés de 50 à 150 ms : demandes et jetons se croisent beaucoup.
        try (InMemoryTokenTransport slowNetwork = new InMemoryTokenTransport(50, 150)) {
            List<TokenStrategy> philosophers = philosophers(slowNetwork);
            assertTimeoutPreemptively(Duration.ofSeconds(60), () -> {
                List<Future<?>> loops = new ArrayList<>();
                for (int i = 0; i < N; i++) {
                    int id = i;
                    loops.add(threads.submit(() -> {
                        for (int meal = 0; meal < 3; meal++) {
                            philosophers.get(id).acquireForks(id);
                            registry.take(id, id, (id + 1) % N);
                            Thread.sleep(10);
                            registry.release(id, id, (id + 1) % N);
                            philosophers.get(id).releaseForks(id);
                        }
                        return null;
                    }));
                }
                for (Future<?> loop : loops) {
                    loop.get();
                }
            });
        }
        assertEquals(0, registry.violations());
    }

    @Test
    void anInterruptedHungryPhilosopherDoesNotBlockItsNeighbours() throws Exception {
        try (InMemoryTokenTransport network = new InMemoryTokenTransport(0, 0)) {
            List<TokenStrategy> p = philosophers(network);

            p.get(1).acquireForks(1); // P1 mange et ne libère pas
            long sentBefore = network.messageCount();
            Future<?> p0Hungry = threads.submit(() -> {
                p.get(0).acquireForks(0); // P0 attend la fourchette 1 en gardant la 0
                return null;
            });
            await().atMost(Duration.ofSeconds(2)).until(() -> network.messageCount() > sentBefore);

            p0Hungry.cancel(true); // P0 est interrompu (arrêt du pod, timeout...)

            // P4 a besoin de la fourchette 0 : P0 doit l'avoir rendue en abandonnant.
            Future<?> p4Meal = threads.submit(() -> {
                p.get(4).acquireForks(4);
                return null;
            });
            p4Meal.get(5, TimeUnit.SECONDS);
            assertTrue(p.get(4).isEating());
            assertFalse(p.get(0).isEating());
        }
    }

    @Test
    void unreachablePeerDoesNotCrashTheSender() {
        String deadPeer = "http://localhost:" + Ports.free();
        HttpTokenTransport http = new HttpTokenTransport(List.of(deadPeer, deadPeer));

        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
            assertDoesNotThrow(() -> http.sendRequest(1, new ForkRequest(0, 1, 1)));
            assertDoesNotThrow(() -> http.sendToken(1, new TokenMessage(0, 0, 2)));
        });
    }

    /**
     * Comportement attendu, NON garanti aujourd'hui : une demande perdue (pair pas encore
     * démarré, coupure réseau) n'est jamais renvoyée, le demandeur attend indéfiniment.
     * À réactiver quand le protocole retransmettra ses demandes.
     */
    @Disabled("Défaut signalé au Dev 2 : pas de retransmission des demandes perdues")
    @Test
    void aLostRequestIsEventuallyRetransmitted() throws Exception {
        try (InMemoryTokenTransport network = new InMemoryTokenTransport(0, 0)) {
            AtomicBoolean firstRequestLost = new AtomicBoolean();
            TokenTransport lossy = new TokenTransport() {
                @Override
                public void sendRequest(int to, ForkRequest req) {
                    if (firstRequestLost.compareAndSet(false, true)) {
                        return; // la première demande n'arrive jamais
                    }
                    network.sendRequest(to, req);
                }

                @Override
                public void sendToken(int to, TokenMessage msg) {
                    network.sendToken(to, msg);
                }
            };
            List<TokenStrategy> p = new ArrayList<>();
            for (int i = 0; i < N; i++) {
                p.add(new TokenStrategy(i, N, lossy, new LamportClock()));
            }
            network.connect(p);

            Future<?> meal = threads.submit(() -> {
                p.get(0).acquireForks(0);
                return null;
            });
            meal.get(10, TimeUnit.SECONDS);
        }
    }

    // ------------------------------------------------------------------ outils

    private static List<TokenStrategy> philosophers(InMemoryTokenTransport network) {
        List<TokenStrategy> list = new ArrayList<>();
        for (int i = 0; i < N; i++) {
            list.add(new TokenStrategy(i, N, network, new LamportClock()));
        }
        network.connect(list);
        return list;
    }

    /** Faux superviseur : répond {@code status} après {@code delayMs}. */
    private void startFakeSupervisor(int status, long delayMs, AtomicInteger calls) throws IOException {
        fakeSupervisor = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        fakeSupervisor.createContext("/forks", exchange -> {
            calls.incrementAndGet();
            try {
                Thread.sleep(delayMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            exchange.sendResponseHeaders(status, -1);
            exchange.close();
        });
        fakeSupervisor.start();
    }

    private String fakeSupervisorUrl() {
        return "http://127.0.0.1:" + fakeSupervisor.getAddress().getPort();
    }
}

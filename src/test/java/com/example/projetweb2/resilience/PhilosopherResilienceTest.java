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
import org.junit.jupiter.api.Test;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

/**
 * Résilience côté philosophes : délais de réponse, service indisponible, communication
 * interrompue. Superviseur (Dev 1) et protocole à jetons (Dev 2, avec retransmission
 * des demandes et récupération des jetons non transmis).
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
        // Messages retardés de 50 à 150 ms : demandes, jetons et retransmissions se croisent.
        try (InMemoryTokenTransport slowNetwork = new InMemoryTokenTransport(50, 150)) {
            List<TokenStrategy> philosophers = philosophers(slowNetwork);
            assertTimeoutPreemptively(Duration.ofSeconds(60), () -> {
                List<Future<?>> loops = new ArrayList<>();
                for (int i = 0; i < N; i++) {
                    int id = i;
                    loops.add(threads.submit(() -> {
                        for (int meal = 0; meal < 3; meal++) {
                            philosophers.get(id).acquireForks(id);
                            Set<Integer> forks = philosophers.get(id).getEatingForks();
                            registry.take(id, forks);
                            Thread.sleep(10);
                            registry.release(id, forks);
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

    /**
     * Un philosophe affamé interrompu (arrêt du pod, timeout...) doit redevenir « pensant » :
     * sinon, avec sa demande ancienne, il garderait son jeton et bloquerait les autres.
     */
    @Test
    void anInterruptedHungryPhilosopherGivesUpItsFork() throws Exception {
        TokenTransport silentNetwork = mock(TokenTransport.class); // personne ne répond
        TokenStrategy p0 = new TokenStrategy(0, N, 60_000, silentNetwork, new LamportClock());

        Future<?> hungry = threads.submit(() -> {
            p0.acquireForks(0); // demande datée 1, attend un second jeton
            return null;
        });
        verify(silentNetwork, timeout(1_000)).sendRequest(eq(1), any());
        hungry.cancel(true);

        // Demande bien plus récente : un affamé la refuserait, un philosophe qui pense cède
        // (immédiatement, ou dès qu'il a fini d'abandonner son repas).
        p0.onRequest(new ForkRequest(4, 999));
        verify(silentNetwork, timeout(2_000)).sendToken(eq(4), any());
        assertFalse(p0.isEating());
    }

    @Test
    void unreachablePeerFailsInBoundedTimeAndTheTokenIsNotLost() {
        String deadPeer = "http://localhost:" + Ports.free();
        // timeout 200 ms, 2 tentatives espacées de 50 ms
        HttpTokenTransport http = new HttpTokenTransport(deadPeer + "," + deadPeer, 200, 2, 50);
        TokenStrategy p0 = new TokenStrategy(0, 2, 60_000, http, new LamportClock());

        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
            assertThrows(IllegalStateException.class, () -> http.sendRequest(1, new ForkRequest(0, 1)));
            // P1 demande le jeton de P0, mais P1 est injoignable : P0 doit le récupérer.
            p0.onRequest(new ForkRequest(1, 5));
        });
        assertEquals(Set.of(0), p0.getOwnedForks());
    }

    @Test
    void aLostBroadcastIsRetransmittedUntilAnswered() throws Exception {
        try (InMemoryTokenTransport network = new InMemoryTokenTransport(0, 0)) {
            AtomicInteger dropped = new AtomicInteger();
            TokenTransport lossy = new TokenTransport() {
                @Override
                public void sendRequest(int to, ForkRequest req) {
                    if (dropped.incrementAndGet() <= N - 1) {
                        return; // toute la première diffusion est perdue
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
                p.add(new TokenStrategy(i, N, 100, lossy, new LamportClock()));
            }
            network.connect(p);

            Future<?> meal = threads.submit(() -> {
                p.get(0).acquireForks(0);
                return null;
            });
            meal.get(10, TimeUnit.SECONDS); // seule une retransmission peut le faire manger
            assertTrue(p.get(0).isEating());
            assertTrue(dropped.get() > N - 1, "aucune retransmission");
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

package com.example.projetweb2.philosopher;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SupervisorStrategyTest {

    private HttpServer server;
    private final AtomicInteger acquireRequests = new AtomicInteger();
    private final AtomicInteger releaseRequests = new AtomicInteger();
    private final AtomicInteger conflictsRemaining = new AtomicInteger();

    @BeforeEach
    void startHttpServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/forks/acquire", exchange -> {
            acquireRequests.incrementAndGet();
            int status = conflictsRemaining.getAndUpdate(value -> Math.max(0, value - 1)) > 0 ? 409 : 204;
            exchange.sendResponseHeaders(status, -1);
            exchange.close();
        });
        server.createContext("/forks/release", exchange -> {
            releaseRequests.incrementAndGet();
            exchange.sendResponseHeaders(204, -1);
            exchange.close();
        });
        server.start();
    }

    @AfterEach
    void stopHttpServer() {
        server.stop(0);
    }

    @Test
    void oneByOneModeMakesTwoSeparateAcquireRequestsAndRetriesConflicts() {
        SupervisorStrategy strategy = strategy("ONE_BY_ONE");
        conflictsRemaining.set(1);

        strategy.acquireForks(2);
        strategy.releaseForks(2);

        assertEquals(3, acquireRequests.get());
        assertEquals(1, releaseRequests.get());
    }

    @Test
    void pairModesMakeOneAcquireRequest() {
        SupervisorStrategy strategy = strategy("WITH_LOCK");

        strategy.acquireForks(2);

        assertEquals(1, acquireRequests.get());
    }

    private SupervisorStrategy strategy(String mode) {
        return new SupervisorStrategy("http://127.0.0.1:" + server.getAddress().getPort(), mode);
    }
}

package com.example.projetweb2.graph;

import com.example.projetweb2.graph.GraphModels.DegreeResponse;
import com.example.projetweb2.graph.GraphModels.Graph;
import com.example.projetweb2.graph.GraphModels.ReachabilityResponse;
import com.example.projetweb2.graph.GraphModels.WorkerStatus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpStatusCode;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;

import java.io.IOException;
import java.net.ServerSocket;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test de bout en bout en HTTP : une même application joue le Master et le Worker
 * (profils master + worker), le Master appelant le Worker via WORKERS_URLS.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.DEFINED_PORT)
@ActiveProfiles({"master", "worker"})
class GraphHttpIntegrationTest {

    private static final int PORT = freePort();
    private static final String BASE = "http://localhost:" + PORT;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("server.port", () -> PORT);
        registry.add("graph.workers-urls", () -> BASE);
        registry.add("graph.worker-timeout-ms", () -> 1000);
        registry.add("graph.suspicion-ms", () -> 0);
    }

    private final RestClient client = RestClient.create(BASE);

    @AfterEach
    void restoreWorker() {
        client.post().uri("/worker/fail?enabled=false").retrieve().toBodilessEntity();
    }

    @Test
    void degreeOverHttp() {
        Graph g = GraphGenerator.random(200, 800, 1);
        DegreeResponse r = client.post().uri("/graph/degree").body(g).retrieve().body(DegreeResponse.class);
        assertTrue(r.consistent());
        assertEquals(GraphComputation.sequentialDegrees(g), r.degrees());
    }

    @Test
    void reachabilityOverHttp() {
        Graph g = GraphGenerator.random(200, 250, 2);
        ReachabilityResponse r = client.post().uri("/graph/reachable?s=0&t=199").body(g).retrieve().body(ReachabilityResponse.class);
        assertEquals(GraphComputation.sequentialReachable(g, 0, 199), r.reachable());
    }

    @Test
    void failingWorkerMakesMasterAnswer503() {
        WorkerStatus status = client.post().uri("/worker/fail?enabled=true&mode=ERROR").retrieve().body(WorkerStatus.class);
        assertTrue(status.failEnabled());
        HttpStatusCode code = client.post().uri("/graph/degree").body(GraphGenerator.random(10, 20, 3))
                .exchange((req, res) -> res.getStatusCode());
        assertEquals(503, code.value());
    }

    @Test
    void slowWorkerIsDetectedAsTimeout() {
        client.post().uri("/worker/fail?enabled=true&mode=SLOW&delayMs=3000").retrieve().toBodilessEntity();
        HttpStatusCode code = client.post().uri("/graph/degree").body(GraphGenerator.random(10, 20, 4))
                .exchange((req, res) -> res.getStatusCode());
        assertEquals(503, code.value());
    }

    @Test
    void unknownNodeGives400() {
        HttpStatusCode code = client.post().uri("/graph/reachable?s=0&t=999").body(GraphGenerator.random(10, 20, 5))
                .exchange((req, res) -> res.getStatusCode());
        assertEquals(400, code.value());
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}

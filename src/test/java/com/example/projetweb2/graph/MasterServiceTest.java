package com.example.projetweb2.graph;

import com.example.projetweb2.graph.GraphModels.BenchmarkResponse;
import com.example.projetweb2.graph.GraphModels.BfsTask;
import com.example.projetweb2.graph.GraphModels.DegreeResponse;
import com.example.projetweb2.graph.GraphModels.DegreeResult;
import com.example.projetweb2.graph.GraphModels.DegreeTask;
import com.example.projetweb2.graph.GraphModels.Edge;
import com.example.projetweb2.graph.GraphModels.Graph;
import com.example.projetweb2.graph.GraphModels.ReachabilityResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests du Master sans réseau : les Workers sont simulés en mémoire,
 * avec possibilité de les faire échouer (500) ou répondre trop tard.
 */
class MasterServiceTest {

    private static final String W1 = "http://w1";
    private static final String W2 = "http://w2";
    private static final String W3 = "http://w3";
    private static final long TIMEOUT_MS = 200;

    /** Workers simulés : mode "ok", "error" (exception) ou "slow" (dépasse le timeout). */
    static class FakeWorkers implements WorkerClient {
        final Map<String, String> modes = new ConcurrentHashMap<>();
        final Map<String, AtomicInteger> calls = new ConcurrentHashMap<>();

        @Override
        public <R> R post(String workerUrl, String path, Object body, Class<R> responseType) {
            calls.computeIfAbsent(workerUrl, w -> new AtomicInteger()).incrementAndGet();
            switch (modes.getOrDefault(workerUrl, "ok")) {
                case "error" -> throw new IllegalStateException("500 Panne simulée du worker");
                case "slow" -> {
                    try {
                        Thread.sleep(TIMEOUT_MS * 10);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(e);
                    }
                }
                default -> {
                }
            }
            Object result = switch (path) {
                case "/worker/degree" -> {
                    DegreeTask t = (DegreeTask) body;
                    yield new DegreeResult(t.taskId(), t.partitionId(), GraphComputation.degrees(t.nodes(), t.edges()));
                }
                case "/worker/bfs" -> GraphComputation.localBfs((BfsTask) body);
                default -> throw new IllegalArgumentException(path);
            };
            return responseType.cast(result);
        }
    }

    private final FakeWorkers workers = new FakeWorkers();

    private MasterService master(int partitionsPerWorker) {
        TaskDispatcher dispatcher = new TaskDispatcher(workers, TIMEOUT_MS, 0, 60_000);
        return new MasterService(dispatcher, W1 + "," + W2 + "," + W3 + "/", partitionsPerWorker);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3})
    void distributedDegreesEqualSequential(int workerCount) {
        Graph g = GraphGenerator.random(500, 2000, 3);
        DegreeResponse r = master(1).degree(g, workerCount);
        assertTrue(r.consistent());
        assertEquals(workerCount, r.partitions());
        assertEquals(GraphComputation.sequentialDegrees(g), r.degrees());
        assertEquals(0, r.dispatch().failedAttempts());
    }

    @Test
    void reachabilityMatchesSequentialOnManyPairs() {
        Graph g = GraphGenerator.random(300, 330, 11); // peu dense : beaucoup de paires non accessibles
        MasterService m = master(2);
        int reachableCount = 0;
        for (int s = 0; s < 300; s += 37) {
            for (int t = 0; t < 300; t += 23) {
                boolean expected = GraphComputation.sequentialReachable(g, s, t);
                assertEquals(expected, m.reachable(g, s, t, 0).reachable(), "s=" + s + " t=" + t);
                reachableCount += expected ? 1 : 0;
            }
        }
        assertTrue(reachableCount > 0, "le jeu de test doit contenir des paires accessibles");
    }

    @Test
    void reachabilityOnChainCrossesPartitionsEachRound() {
        // 0 -> 1 -> 2 -> 3 -> 4 : chaque arc traverse une frontière avec k = 3
        Graph g = new Graph(List.of(9), List.of(new Edge(0, 1), new Edge(1, 2), new Edge(2, 3), new Edge(3, 4)));
        ReachabilityResponse yes = master(1).reachable(g, 0, 4, 0);
        assertTrue(yes.reachable());
        assertEquals(4, yes.rounds());
        assertFalse(master(1).reachable(g, 4, 0, 0).reachable());
        assertFalse(master(1).reachable(g, 0, 9, 0).reachable());
        assertTrue(master(1).reachable(g, 9, 9, 0).reachable());
    }

    @Test
    void unknownNodeIsRejected() {
        Graph g = new Graph(List.of(), List.of(new Edge(0, 1)));
        assertThrows(IllegalArgumentException.class, () -> master(1).reachable(g, 0, 42, 0));
    }

    @Test
    void failingWorkerTasksAreRetriedElsewhere() {
        workers.modes.put(W2, "error");
        Graph g = GraphGenerator.random(400, 1500, 5);
        DegreeResponse r = master(1).degree(g, 0);
        assertTrue(r.consistent());
        assertEquals(GraphComputation.sequentialDegrees(g), r.degrees());
        assertEquals(1, r.dispatch().failedAttempts());
        assertEquals(1, r.dispatch().retriedTasks().size());
        assertEquals("ERROR", r.dispatch().retriedTasks().getFirst().attempts().getFirst().outcome());
    }

    @Test
    void slowWorkerTimesOutAndResultIsStillCorrect() {
        workers.modes.put(W1, "slow");
        Graph g = GraphGenerator.random(400, 1500, 6);
        ReachabilityResponse r = master(1).reachable(g, 0, 399, 0);
        assertEquals(GraphComputation.sequentialReachable(g, 0, 399), r.reachable());
        assertTrue(r.dispatch().failedAttempts() >= 1);
        assertEquals("TIMEOUT", r.dispatch().retriedTasks().getFirst().attempts().getFirst().outcome());
    }

    @Test
    void suspectedWorkerIsAvoidedForLaterTasks() {
        workers.modes.put(W3, "error");
        MasterService m = master(1);
        Graph g = GraphGenerator.random(300, 900, 8);
        m.degree(g, 0);
        int callsAfterFirstJob = workers.calls.get(W3).get();
        DegreeResponse second = m.degree(g, 0);
        assertEquals(callsAfterFirstJob, workers.calls.get(W3).get(), "W3 suspect ne doit plus être sollicité");
        assertEquals(0, second.dispatch().failedAttempts());
        assertTrue(second.consistent());
    }

    @Test
    void allWorkersDownGivesErrorInsteadOfPartialResult() {
        workers.modes.put(W1, "error");
        workers.modes.put(W2, "error");
        workers.modes.put(W3, "error");
        Graph g = GraphGenerator.random(50, 100, 9);
        assertThrows(WorkersUnavailableException.class, () -> master(1).degree(g, 0));
    }

    @Test
    void benchmarkResultsMatchSequential() {
        BenchmarkResponse b = master(1).benchmark(1000, 4000, List.of(1, 3), 1, 42);
        assertEquals(3, b.runs().size());
        b.runs().forEach(run -> assertTrue(run.resultsMatchSequential()));
    }

    @Test
    void parseUrlsTrimsAndRemovesTrailingSlash() {
        assertEquals(List.of("http://a:1", "http://b:2"), MasterService.parseUrls(" http://a:1/ ,, http://b:2"));
    }
}

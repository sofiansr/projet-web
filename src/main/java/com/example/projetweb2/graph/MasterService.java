package com.example.projetweb2.graph;

import com.example.projetweb2.graph.GraphModels.BenchmarkResponse;
import com.example.projetweb2.graph.GraphModels.BenchmarkRun;
import com.example.projetweb2.graph.GraphModels.BfsResult;
import com.example.projetweb2.graph.GraphModels.BfsTask;
import com.example.projetweb2.graph.GraphModels.DegreeResponse;
import com.example.projetweb2.graph.GraphModels.DegreeResult;
import com.example.projetweb2.graph.GraphModels.DegreeTask;
import com.example.projetweb2.graph.GraphModels.DispatchStats;
import com.example.projetweb2.graph.GraphModels.Graph;
import com.example.projetweb2.graph.GraphModels.NodeDegree;
import com.example.projetweb2.graph.GraphModels.ReachabilityResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Logique du Master (partie 5) : partitionne le graphe, distribue les tâches via
 * {@link TaskDispatcher} et agrège les résultats partiels.
 */
@Slf4j
@Service
@Profile("master")
public class MasterService {

    private final TaskDispatcher dispatcher;
    private final List<String> workers;
    private final int partitionsPerWorker;
    private final AtomicLong jobCounter = new AtomicLong();

    public MasterService(TaskDispatcher dispatcher,
                         @Value("${graph.workers-urls:http://localhost:8081,http://localhost:8082}") String workersUrls,
                         @Value("${graph.partitions-per-worker:1}") int partitionsPerWorker) {
        this.dispatcher = dispatcher;
        this.workers = parseUrls(workersUrls);
        this.partitionsPerWorker = Math.max(1, partitionsPerWorker);
        log.info("[Master] {} worker(s) configuré(s) : {}", workers.size(), workers);
    }

    public List<String> workers() {
        return workers;
    }

    public Map<String, Boolean> workersStatus() {
        return dispatcher.suspicionStatus(workers);
    }

    // ------------------------------------------------------------------ Degré

    /** @param workerCount nombre de Workers à utiliser (0 ou négatif = tous). */
    public DegreeResponse degree(Graph graph, int workerCount) {
        long start = System.nanoTime();
        List<String> used = selectWorkers(workerCount);
        int k = used.size() * partitionsPerWorker;
        String jobId = nextJobId();

        List<DegreeTask> tasks = GraphPartitioner.degreeTasks(graph, k, jobId);
        TaskDispatcher.Outcome<DegreeResult> outcome = tasks.isEmpty()
                ? new TaskDispatcher.Outcome<>(List.of(), DispatchStats.empty())
                : dispatcher.dispatch(tasks, used, "/worker/degree", DegreeResult.class,
                DegreeTask::taskId, DegreeTask::partitionId);

        // Agrégation : les partitions sont disjointes, chaque sommet doit apparaître une seule fois.
        TreeMap<Integer, NodeDegree> merged = new TreeMap<>();
        boolean duplicate = false;
        long sumIn = 0;
        long sumOut = 0;
        for (DegreeResult result : outcome.results()) {
            for (NodeDegree d : result.degrees()) {
                duplicate |= merged.put(d.node(), d) != null;
                sumIn += d.inDegree();
                sumOut += d.outDegree();
            }
        }
        int nodeCount = GraphPartitioner.nodesOf(graph).size();
        int edgeCount = graph.edges().size();
        // Vérification de cohérence : chaque arc est compté exactement une fois en sortie et une fois en entrée.
        boolean consistent = !duplicate && merged.size() == nodeCount && sumIn == edgeCount && sumOut == edgeCount;
        if (!consistent) {
            log.error("[Master] {} : résultat incohérent (doublon={}, sommets={}/{}, Σin={}, Σout={}, |E|={})",
                    jobId, duplicate, merged.size(), nodeCount, sumIn, sumOut, edgeCount);
        }
        long durationMs = elapsedMs(start);
        log.info("[Master] {} : degrés de {} sommets calculés par {} partition(s) en {} ms ({} relance(s))",
                jobId, nodeCount, k, durationMs, outcome.stats().failedAttempts());
        return new DegreeResponse(nodeCount, edgeCount, k, consistent, durationMs,
                new ArrayList<>(merged.values()), outcome.stats());
    }

    // ------------------------------------------------------------------ Accessibilité

    /**
     * BFS distribué synchrone par tours (style Pregel) :
     * à chaque tour, chaque partition possédant des sommets de la frontière explore localement
     * sa partition et renvoie les sommets externes atteints, qui forment la frontière suivante.
     * Arrêt dès que t est atteint ou que la frontière est vide.
     */
    public ReachabilityResponse reachable(Graph graph, int source, int target, int workerCount) {
        long start = System.nanoTime();
        SortedSet<Integer> nodes = GraphPartitioner.nodesOf(graph);
        if (!nodes.contains(source) || !nodes.contains(target)) {
            throw new IllegalArgumentException("s=" + source + " et t=" + target + " doivent être des sommets du graphe");
        }
        List<String> used = selectWorkers(workerCount);
        int k = used.size() * partitionsPerWorker;
        if (source == target) {
            return new ReachabilityResponse(source, target, true, 0, 1, k, elapsedMs(start), DispatchStats.empty());
        }
        String jobId = nextJobId();
        List<Map<Integer, List<Integer>>> adjacency = GraphPartitioner.adjacencyPartitions(graph, k);
        List<Set<Integer>> visited = new ArrayList<>(k);
        for (int p = 0; p < k; p++) {
            visited.add(new HashSet<>());
        }

        Set<Integer> frontier = new LinkedHashSet<>(List.of(source));
        DispatchStats stats = DispatchStats.empty();
        boolean found = false;
        int rounds = 0;
        while (!frontier.isEmpty() && !found) {
            rounds++;
            List<List<Integer>> frontierByPart = GraphPartitioner.partitionNodes(frontier, k);
            List<BfsTask> tasks = new ArrayList<>();
            for (int p = 0; p < k; p++) {
                if (!frontierByPart.get(p).isEmpty()) {
                    tasks.add(new BfsTask(jobId + "-bfs-r" + rounds + "-p" + p, p, adjacency.get(p),
                            frontierByPart.get(p), new ArrayList<>(visited.get(p)), target));
                }
            }
            TaskDispatcher.Outcome<BfsResult> outcome = dispatcher.dispatch(tasks, used, "/worker/bfs",
                    BfsResult.class, BfsTask::taskId, BfsTask::partitionId);
            stats = stats.plus(outcome.stats());

            for (BfsResult r : outcome.results()) {
                r.reachedLocal().forEach(v -> visited.get(GraphPartitioner.owner(v, k)).add(v));
                found |= r.targetFound();
            }
            Set<Integer> next = new LinkedHashSet<>();
            for (BfsResult r : outcome.results()) {
                for (int v : r.external()) {
                    if (!visited.get(GraphPartitioner.owner(v, k)).contains(v)) {
                        next.add(v);
                    }
                }
            }
            // Arrêt anticipé : t atteint via un arc frontière, inutile de lancer un tour de plus.
            found |= next.contains(target);
            frontier = next;
        }
        found |= visited.get(GraphPartitioner.owner(target, k)).contains(target);
        int visitedCount = visited.stream().mapToInt(Set::size).sum();
        long durationMs = elapsedMs(start);
        log.info("[Master] {} : {} -> {} accessible={} ({} tour(s), {} sommets visités, {} ms)",
                jobId, source, target, found, rounds, visitedCount, durationMs);
        return new ReachabilityResponse(source, target, found, rounds, visitedCount, k, durationMs, stats);
    }

    // ------------------------------------------------------------------ Benchmark

    /**
     * Mesure le temps des deux calculs en séquentiel local (workers = 0, référence)
     * puis avec chaque nombre de Workers demandé, sur un graphe aléatoire.
     * s = 0 et t = nodes - 1 pour l'accessibilité.
     */
    public BenchmarkResponse benchmark(int nodeCount, int edgeCount, List<Integer> workerCounts, int repeat, long seed) {
        if (repeat <= 0) {
            throw new IllegalArgumentException("repeat doit être > 0");
        }
        for (int w : workerCounts) {
            if (w <= 0 || w > workers.size()) {
                throw new IllegalArgumentException("Nombre de workers invalide : " + w
                        + " (entre 1 et " + workers.size() + ")");
            }
        }
        Graph graph = GraphGenerator.random(nodeCount, edgeCount, seed);
        int s = 0;
        int t = nodeCount - 1;

        List<NodeDegree> expectedDegrees = GraphComputation.sequentialDegrees(graph);
        boolean expectedReachable = GraphComputation.sequentialReachable(graph, s, t);
        double seqDegree = averageMs(repeat, () -> GraphComputation.sequentialDegrees(graph));
        double seqReach = averageMs(repeat, () -> GraphComputation.sequentialReachable(graph, s, t));

        List<BenchmarkRun> runs = new ArrayList<>();
        runs.add(new BenchmarkRun(0, seqDegree, seqReach, 1.0, 1.0, true));
        for (int w : workerCounts) {
            DegreeResponse degree = degree(graph, w); // échauffement + vérification
            ReachabilityResponse reach = reachable(graph, s, t, w);
            boolean match = degree.degrees().equals(expectedDegrees) && reach.reachable() == expectedReachable;
            double degreeMs = averageMs(repeat, () -> degree(graph, w));
            double reachMs = averageMs(repeat, () -> reachable(graph, s, t, w));
            runs.add(new BenchmarkRun(w, degreeMs, reachMs, ratio(seqDegree, degreeMs), ratio(seqReach, reachMs), match));
            log.info("[Master] Benchmark {} worker(s) : degré {} ms, accessibilité {} ms, correct={}",
                    w, degreeMs, reachMs, match);
        }
        return new BenchmarkResponse(nodeCount, edgeCount, seed, repeat, runs);
    }

    // ------------------------------------------------------------------ Utilitaires

    private List<String> selectWorkers(int workerCount) {
        if (workers.isEmpty()) {
            throw new WorkersUnavailableException("Aucun worker configuré (WORKERS_URLS)");
        }
        if (workerCount <= 0 || workerCount >= workers.size()) {
            return workers;
        }
        return workers.subList(0, workerCount);
    }

    private String nextJobId() {
        return "job" + jobCounter.incrementAndGet();
    }

    static List<String> parseUrls(String urls) {
        return Arrays.stream(urls.split(","))
                .map(String::trim)
                .filter(u -> !u.isEmpty())
                .map(u -> u.endsWith("/") ? u.substring(0, u.length() - 1) : u)
                .toList();
    }

    private static double averageMs(int repeat, Supplier<?> action) {
        long total = 0;
        for (int i = 0; i < repeat; i++) {
            long start = System.nanoTime();
            action.get();
            total += System.nanoTime() - start;
        }
        return Math.round(total / 1_000.0 / repeat) / 1_000.0; // ms, 3 décimales
    }

    private static double ratio(double reference, double measured) {
        return measured <= 0 ? 0 : Math.round(reference / measured * 1000) / 1000.0;
    }

    private static long elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }
}

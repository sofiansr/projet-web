package com.example.projetweb2.graph;

import com.example.projetweb2.graph.GraphModels.BenchmarkResponse;
import com.example.projetweb2.graph.GraphModels.DegreeResponse;
import com.example.projetweb2.graph.GraphModels.Graph;
import com.example.projetweb2.graph.GraphModels.ReachabilityResponse;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/**
 * API du Master (partie 5). Le paramètre facultatif {@code workers} limite le calcul
 * aux N premiers Workers de WORKERS_URLS (utile pour comparer les performances).
 */
@RestController
@RequestMapping("/graph")
@Profile("master")
public class MasterController {

    private final MasterService master;

    public MasterController(MasterService master) {
        this.master = master;
    }

    /** Degré (entrant, sortant, total) de chaque sommet. */
    @PostMapping("/degree")
    public DegreeResponse degree(@RequestBody Graph graph,
                                 @RequestParam(defaultValue = "0") int workers) {
        return master.degree(graph, workers);
    }

    /** Existe-t-il un chemin de s vers t ? (BFS distribué) */
    @PostMapping("/reachable")
    public ReachabilityResponse reachable(@RequestBody Graph graph,
                                          @RequestParam int s,
                                          @RequestParam int t,
                                          @RequestParam(defaultValue = "0") int workers) {
        return master.reachable(graph, s, t, workers);
    }

    /** Ex. : POST /graph/benchmark?nodes=100000&edges=500000&workers=1,2,4&repeat=3 */
    @PostMapping("/benchmark")
    public BenchmarkResponse benchmark(@RequestParam(defaultValue = "10000") int nodes,
                                       @RequestParam(defaultValue = "50000") int edges,
                                       @RequestParam(required = false) List<Integer> workers,
                                       @RequestParam(defaultValue = "3") int repeat,
                                       @RequestParam(defaultValue = "42") long seed) {
        List<Integer> counts = workers == null || workers.isEmpty()
                ? java.util.stream.IntStream.rangeClosed(1, master.workers().size()).boxed().toList()
                : workers;
        return master.benchmark(nodes, edges, counts, repeat, seed);
    }

    /** Graphe aléatoire, pratique pour alimenter /graph/degree et /graph/reachable. */
    @GetMapping("/generate")
    public Graph generate(@RequestParam(defaultValue = "20") int nodes,
                          @RequestParam(defaultValue = "40") int edges,
                          @RequestParam(defaultValue = "42") long seed) {
        return GraphGenerator.random(nodes, edges, seed);
    }

    /** Workers configurés et leur état vu par le Master (true = suspect après une panne récente). */
    @GetMapping("/workers")
    public Map<String, Boolean> workers() {
        return master.workersStatus();
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ProblemDetail badRequest(IllegalArgumentException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
    }

    @ExceptionHandler(WorkersUnavailableException.class)
    public ProblemDetail unavailable(WorkersUnavailableException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, e.getMessage());
    }
}

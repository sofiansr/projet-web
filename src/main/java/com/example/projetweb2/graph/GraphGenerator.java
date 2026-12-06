package com.example.projetweb2.graph;

import com.example.projetweb2.graph.GraphModels.Edge;
import com.example.projetweb2.graph.GraphModels.Graph;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;

/** Générateur de graphes orientés aléatoires (reproductibles grâce à la graine), pour les tests et benchmarks. */
public final class GraphGenerator {

    private GraphGenerator() {
    }

    /** Graphe de {@code nodes} sommets (0..nodes-1) et {@code edges} arcs tirés uniformément, sans boucle. */
    public static Graph random(int nodes, int edges, long seed) {
        if (nodes <= 0 || edges < 0) {
            throw new IllegalArgumentException("nodes doit être > 0 et edges >= 0");
        }
        if (nodes == 1 && edges > 0) {
            throw new IllegalArgumentException("Impossible de tirer des arcs sans boucle avec un seul sommet");
        }
        Random random = new Random(seed);
        List<Edge> list = new ArrayList<>(edges);
        while (list.size() < edges) {
            int from = random.nextInt(nodes);
            int to = random.nextInt(nodes);
            if (from != to) {
                list.add(new Edge(from, to));
            }
        }
        return new Graph(IntStream.range(0, nodes).boxed().toList(), list);
    }
}

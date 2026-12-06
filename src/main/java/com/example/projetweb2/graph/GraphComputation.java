package com.example.projetweb2.graph;

import com.example.projetweb2.graph.GraphModels.BfsResult;
import com.example.projetweb2.graph.GraphModels.BfsTask;
import com.example.projetweb2.graph.GraphModels.Edge;
import com.example.projetweb2.graph.GraphModels.Graph;
import com.example.projetweb2.graph.GraphModels.NodeDegree;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Calculs purs (sans état, sans réseau) : utilisés par les Workers sur leur partition,
 * et par le Master pour la version séquentielle de référence (benchmark, vérification).
 */
public final class GraphComputation {

    private GraphComputation() {
    }

    /**
     * Degrés des sommets {@code owned} : seules les extrémités possédées sont comptées,
     * ce qui rend le calcul correct même si {@code edges} contient des arcs frontières.
     */
    public static List<NodeDegree> degrees(Collection<Integer> owned, List<Edge> edges) {
        Map<Integer, int[]> counters = new HashMap<>(); // [entrant, sortant]
        for (int v : owned) {
            counters.put(v, new int[2]);
        }
        for (Edge e : edges) {
            int[] from = counters.get(e.from());
            if (from != null) {
                from[1]++;
            }
            int[] to = counters.get(e.to());
            if (to != null) {
                to[0]++;
            }
        }
        List<NodeDegree> result = new ArrayList<>(counters.size());
        for (int v : owned) {
            int[] c = counters.get(v);
            result.add(NodeDegree.of(v, c[0], c[1]));
        }
        return result;
    }

    /**
     * Exploration locale d'une partition : BFS à partir de la frontière en ne suivant que les
     * sommets de la partition. Les successeurs appartenant à d'autres partitions sont renvoyés
     * dans {@code external} pour que le Master les transmette au tour suivant.
     */
    public static BfsResult localBfs(BfsTask task) {
        Map<Integer, List<Integer>> adjacency = task.adjacency();
        Set<Integer> seen = new HashSet<>(task.visited());
        Deque<Integer> queue = new ArrayDeque<>();
        List<Integer> reachedLocal = new ArrayList<>();
        Set<Integer> external = new LinkedHashSet<>();

        for (int v : task.frontier()) {
            if (adjacency.containsKey(v) && seen.add(v)) {
                queue.add(v);
                reachedLocal.add(v);
            }
        }
        while (!queue.isEmpty()) {
            int u = queue.poll();
            for (int w : adjacency.getOrDefault(u, List.of())) {
                if (adjacency.containsKey(w)) {
                    if (seen.add(w)) {
                        queue.add(w);
                        reachedLocal.add(w);
                    }
                } else {
                    external.add(w);
                }
            }
        }
        boolean found = seen.contains(task.target()) && adjacency.containsKey(task.target());
        return new BfsResult(task.taskId(), task.partitionId(), reachedLocal, new ArrayList<>(external), found);
    }

    // ------------------------------------------------------------------ Versions séquentielles

    public static List<NodeDegree> sequentialDegrees(Graph graph) {
        return degrees(GraphPartitioner.nodesOf(graph), graph.edges());
    }

    public static boolean sequentialReachable(Graph graph, int source, int target) {
        if (source == target) {
            return true;
        }
        Map<Integer, List<Integer>> adjacency = new HashMap<>();
        for (Edge e : graph.edges()) {
            adjacency.computeIfAbsent(e.from(), x -> new ArrayList<>()).add(e.to());
        }
        Set<Integer> seen = new HashSet<>(List.of(source));
        Deque<Integer> queue = new ArrayDeque<>(List.of(source));
        while (!queue.isEmpty()) {
            for (int w : adjacency.getOrDefault(queue.poll(), List.of())) {
                if (w == target) {
                    return true;
                }
                if (seen.add(w)) {
                    queue.add(w);
                }
            }
        }
        return false;
    }
}

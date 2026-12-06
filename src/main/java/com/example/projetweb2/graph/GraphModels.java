package com.example.projetweb2.graph;

import java.util.List;
import java.util.Map;

/**
 * DTOs échangés entre le Master, les Workers et les clients de l'API graphe (partie 5).
 * Tous les objets sont immuables (records) et sérialisés en JSON.
 */
public final class GraphModels {

    private GraphModels() {
    }

    // ------------------------------------------------------------------ Graphe

    /** Arc orienté {@code from -> to}. */
    public record Edge(int from, int to) {
    }

    /**
     * Graphe orienté G = (V, E).
     * {@code nodes} est facultatif : les extrémités des arcs sont ajoutées automatiquement,
     * il ne sert qu'à déclarer des sommets isolés.
     */
    public record Graph(List<Integer> nodes, List<Edge> edges) {
        public Graph {
            nodes = nodes == null ? List.of() : nodes;
            edges = edges == null ? List.of() : edges;
        }
    }

    // ------------------------------------------------------------------ Degré

    /** Degré d'un sommet d'un graphe orienté : total = entrant + sortant. */
    public record NodeDegree(int node, int inDegree, int outDegree, int degree) {
        public static NodeDegree of(int node, int in, int out) {
            return new NodeDegree(node, in, out, in + out);
        }
    }

    /**
     * Tâche "degré" envoyée à un Worker : les sommets dont il est propriétaire
     * et tous les arcs incidents à ces sommets (un arc frontière est envoyé aux deux partitions,
     * mais chacune ne compte que l'extrémité qui lui appartient : pas de double comptage).
     */
    public record DegreeTask(String taskId, int partitionId, List<Integer> nodes, List<Edge> edges) {
    }

    public record DegreeResult(String taskId, int partitionId, List<NodeDegree> degrees) {
    }

    public record DegreeResponse(
            int nodeCount,
            int edgeCount,
            int partitions,
            boolean consistent,
            long durationMs,
            List<NodeDegree> degrees,
            DispatchStats dispatch) {
    }

    // ------------------------------------------------------------------ Accessibilité (BFS)

    /**
     * Tâche BFS d'un tour : le Worker explore localement sa partition à partir de la frontière
     * (sommets lui appartenant, nouvellement atteints) et renvoie les sommets locaux atteints
     * ainsi que les sommets externes (appartenant à d'autres partitions) découverts.
     *
     * @param adjacency liste d'adjacence sortante des sommets de la partition (toutes les clés = sommets possédés)
     * @param visited   sommets de la partition déjà visités lors des tours précédents
     */
    public record BfsTask(
            String taskId,
            int partitionId,
            Map<Integer, List<Integer>> adjacency,
            List<Integer> frontier,
            List<Integer> visited,
            int target) {
    }

    public record BfsResult(
            String taskId,
            int partitionId,
            List<Integer> reachedLocal,
            List<Integer> external,
            boolean targetFound) {
    }

    public record ReachabilityResponse(
            int source,
            int target,
            boolean reachable,
            int rounds,
            int visitedCount,
            int partitions,
            long durationMs,
            DispatchStats dispatch) {
    }

    // ------------------------------------------------------------------ Distribution / résilience

    /** Une tentative d'exécution d'une tâche sur un Worker. outcome = OK | TIMEOUT | ERROR. */
    public record Attempt(String worker, String outcome, String detail, long durationMs) {
    }

    /** Historique d'une tâche : toutes ses tentatives, et le Worker qui l'a finalement traitée. */
    public record TaskTrace(String taskId, int partitionId, String completedBy, List<Attempt> attempts) {
    }

    /**
     * Statistiques d'envoi des tâches.
     * {@code retriedTasks} ne contient que les tâches qui ont dû être relancées.
     */
    public record DispatchStats(int tasks, int attempts, int failedAttempts, List<TaskTrace> retriedTasks) {
        public static DispatchStats empty() {
            return new DispatchStats(0, 0, 0, List.of());
        }

        public DispatchStats plus(DispatchStats other) {
            List<TaskTrace> merged = new java.util.ArrayList<>(retriedTasks);
            merged.addAll(other.retriedTasks);
            return new DispatchStats(tasks + other.tasks, attempts + other.attempts,
                    failedAttempts + other.failedAttempts, merged);
        }
    }

    // ------------------------------------------------------------------ Benchmark

    /**
     * Une mesure : {@code workers = 0} est l'exécution séquentielle locale (référence).
     * Les durées sont des moyennes sur {@code repeat} exécutions.
     */
    public record BenchmarkRun(
            int workers,
            double degreeMs,
            double reachabilityMs,
            double degreeSpeedup,
            double reachabilitySpeedup,
            boolean resultsMatchSequential) {
    }

    public record BenchmarkResponse(int nodes, int edges, long seed, int repeat, List<BenchmarkRun> runs) {
    }

    // ------------------------------------------------------------------ Worker

    /** État d'un Worker, y compris l'injection de pannes. failMode = ERROR | SLOW. */
    public record WorkerStatus(boolean failEnabled, String failMode, long slowDelayMs, long tasksProcessed) {
    }
}

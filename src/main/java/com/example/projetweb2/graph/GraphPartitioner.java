package com.example.projetweb2.graph;

import com.example.projetweb2.graph.GraphModels.DegreeTask;
import com.example.projetweb2.graph.GraphModels.Edge;
import com.example.projetweb2.graph.GraphModels.Graph;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SortedSet;
import java.util.TreeSet;

/**
 * Partitionnement du graphe PAR SOMMETS (vertex partitioning).
 *
 * <p>Chaque sommet v appartient à exactement une partition : {@code owner(v) = v mod k}.
 * Un Worker ne calcule que des valeurs relatives aux sommets qu'il possède :
 * <ul>
 *   <li>Degré : un arc (u, v) dont u et v sont dans des partitions différentes (arc frontière)
 *       est envoyé aux deux partitions ; la partition de u n'incrémente que deg⁺(u),
 *       celle de v que deg⁻(v). Chaque extrémité est donc comptée une et une seule fois :
 *       pas de double comptage, et Σ deg⁺ = Σ deg⁻ = |E|.</li>
 *   <li>BFS : une partition reçoit la liste d'adjacence sortante de ses sommets seulement.</li>
 * </ul>
 * Le modulo répartit les sommets de manière équilibrée quand les identifiants sont denses.
 */
public final class GraphPartitioner {

    private GraphPartitioner() {
    }

    /** Partition propriétaire du sommet {@code node} parmi {@code k}. */
    public static int owner(int node, int k) {
        return Math.floorMod(node, k);
    }

    /** V = sommets déclarés ∪ extrémités des arcs, triés. */
    public static SortedSet<Integer> nodesOf(Graph graph) {
        SortedSet<Integer> nodes = new TreeSet<>(graph.nodes());
        for (Edge e : graph.edges()) {
            nodes.add(e.from());
            nodes.add(e.to());
        }
        return nodes;
    }

    /** Répartit les sommets dans k partitions disjointes (certaines peuvent être vides). */
    public static List<List<Integer>> partitionNodes(Collection<Integer> nodes, int k) {
        requirePositive(k);
        List<List<Integer>> parts = new ArrayList<>(k);
        for (int p = 0; p < k; p++) {
            parts.add(new ArrayList<>());
        }
        for (int v : nodes) {
            parts.get(owner(v, k)).add(v);
        }
        return parts;
    }

    /**
     * Une tâche de calcul de degré par partition non vide : ses sommets + les arcs incidents.
     */
    public static List<DegreeTask> degreeTasks(Graph graph, int k, String jobId) {
        requirePositive(k);
        List<List<Integer>> parts = partitionNodes(nodesOf(graph), k);
        List<List<Edge>> edgesByPart = new ArrayList<>(k);
        for (int p = 0; p < k; p++) {
            edgesByPart.add(new ArrayList<>());
        }
        for (Edge e : graph.edges()) {
            int pFrom = owner(e.from(), k);
            int pTo = owner(e.to(), k);
            edgesByPart.get(pFrom).add(e);
            if (pTo != pFrom) {
                edgesByPart.get(pTo).add(e); // arc frontière : envoyé aux deux propriétaires
            }
        }
        List<DegreeTask> tasks = new ArrayList<>();
        for (int p = 0; p < k; p++) {
            if (!parts.get(p).isEmpty()) {
                tasks.add(new DegreeTask(jobId + "-deg-p" + p, p, parts.get(p), edgesByPart.get(p)));
            }
        }
        return tasks;
    }

    /**
     * Listes d'adjacence sortantes par partition. Chaque sommet possédé est une clé
     * (liste vide s'il n'a pas de successeur), ce qui permet au Worker de savoir quels
     * sommets lui appartiennent.
     */
    public static List<Map<Integer, List<Integer>>> adjacencyPartitions(Graph graph, int k) {
        requirePositive(k);
        List<Map<Integer, List<Integer>>> adjacency = new ArrayList<>(k);
        for (int p = 0; p < k; p++) {
            adjacency.add(new HashMap<>());
        }
        for (int v : nodesOf(graph)) {
            adjacency.get(owner(v, k)).put(v, new ArrayList<>());
        }
        for (Edge e : graph.edges()) {
            adjacency.get(owner(e.from(), k)).get(e.from()).add(e.to());
        }
        return adjacency;
    }

    private static void requirePositive(int k) {
        if (k <= 0) {
            throw new IllegalArgumentException("Le nombre de partitions doit être > 0 (reçu : " + k + ")");
        }
    }
}

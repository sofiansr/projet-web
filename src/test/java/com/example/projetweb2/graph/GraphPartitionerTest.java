package com.example.projetweb2.graph;

import com.example.projetweb2.graph.GraphModels.DegreeTask;
import com.example.projetweb2.graph.GraphModels.Edge;
import com.example.projetweb2.graph.GraphModels.Graph;
import com.example.projetweb2.graph.GraphModels.NodeDegree;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GraphPartitionerTest {

    @Test
    void nodesOfIncludesIsolatedNodesAndEdgeEndpoints() {
        Graph g = new Graph(List.of(7), List.of(new Edge(1, 2), new Edge(2, 3)));
        assertEquals(List.of(1, 2, 3, 7), new ArrayList<>(GraphPartitioner.nodesOf(g)));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 7})
    void partitionsAreDisjointAndCoverAllNodes(int k) {
        Graph g = GraphGenerator.random(100, 300, 1);
        List<List<Integer>> parts = GraphPartitioner.partitionNodes(GraphPartitioner.nodesOf(g), k);
        Set<Integer> seen = new HashSet<>();
        for (List<Integer> part : parts) {
            for (int v : part) {
                assertTrue(seen.add(v), "sommet " + v + " dans deux partitions");
            }
        }
        assertEquals(GraphPartitioner.nodesOf(g), new java.util.TreeSet<>(seen));
    }

    @Test
    void boundaryEdgeIsSentToBothPartitionsButCountedOnce() {
        // 0 et 1 sont dans des partitions différentes avec k = 2
        Graph g = new Graph(List.of(), List.of(new Edge(0, 1)));
        List<DegreeTask> tasks = GraphPartitioner.degreeTasks(g, 2, "t");
        assertEquals(2, tasks.size());
        tasks.forEach(t -> assertEquals(List.of(new Edge(0, 1)), t.edges()));

        Map<Integer, NodeDegree> merged = new TreeMap<>();
        for (DegreeTask t : tasks) {
            GraphComputation.degrees(t.nodes(), t.edges()).forEach(d -> merged.put(d.node(), d));
        }
        assertEquals(NodeDegree.of(0, 0, 1), merged.get(0));
        assertEquals(NodeDegree.of(1, 1, 0), merged.get(1));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 4, 5})
    void partitionedDegreesEqualSequentialDegrees(int k) {
        Graph g = GraphGenerator.random(200, 1000, 7);
        Map<Integer, NodeDegree> merged = new TreeMap<>();
        for (DegreeTask t : GraphPartitioner.degreeTasks(g, k, "t")) {
            GraphComputation.degrees(t.nodes(), t.edges()).forEach(d -> merged.put(d.node(), d));
        }
        assertEquals(GraphComputation.sequentialDegrees(g), new ArrayList<>(merged.values()));
    }

    @Test
    void adjacencyContainsEveryOwnedNodeAsKey() {
        Graph g = new Graph(List.of(5), List.of(new Edge(0, 1), new Edge(1, 2)));
        List<Map<Integer, List<Integer>>> adj = GraphPartitioner.adjacencyPartitions(g, 2);
        assertEquals(Set.of(0, 2), adj.get(0).keySet());
        assertEquals(Set.of(1, 5), adj.get(1).keySet());
        assertEquals(List.of(1), adj.get(0).get(0));
        assertTrue(adj.get(1).get(5).isEmpty());
    }

    @Test
    void negativeNodeIdsAreSupported() {
        assertEquals(1, GraphPartitioner.owner(-1, 2));
        assertFalse(GraphPartitioner.degreeTasks(new Graph(List.of(), List.of(new Edge(-3, 4))), 3, "t").isEmpty());
    }

    @Test
    void zeroPartitionsIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> GraphPartitioner.partitionNodes(List.of(1), 0));
    }
}

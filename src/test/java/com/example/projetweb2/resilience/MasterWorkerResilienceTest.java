package com.example.projetweb2.resilience;

import com.example.projetweb2.graph.GraphComputation;
import com.example.projetweb2.graph.GraphGenerator;
import com.example.projetweb2.graph.GraphModels.BfsTask;
import com.example.projetweb2.graph.GraphModels.DegreeResponse;
import com.example.projetweb2.graph.GraphModels.DegreeResult;
import com.example.projetweb2.graph.GraphModels.DegreeTask;
import com.example.projetweb2.graph.GraphModels.Graph;
import com.example.projetweb2.graph.HttpWorkerClient;
import com.example.projetweb2.graph.MasterService;
import com.example.projetweb2.graph.TaskDispatcher;
import com.example.projetweb2.graph.WorkerClient;
import com.example.projetweb2.graph.WorkersUnavailableException;
import com.example.projetweb2.support.Ports;
import org.junit.jupiter.api.Test;
import org.mockito.stubbing.Answer;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Résilience du Master-Worker (Dev 3), sans Resilience4j : relance sur un autre Worker,
 * timeout par tentative, Worker « suspect » évité un temps.
 *
 * <p>MasterServiceTest (Dev 3) couvre déjà : worker en erreur, worker lent, worker suspect
 * évité, tous en panne. Ici : worker réellement injoignable (connexion refusée),
 * nombre max de tentatives, fin de la suspicion, échec en temps borné, résultat tardif.
 */
class MasterWorkerResilienceTest {

    private static final String W1 = "http://w1";
    private static final String W2 = "http://w2";
    private static final String W3 = "http://w3";

    /** Worker simulé correct : calcule le vrai résultat de la tâche. */
    private static final Answer<Object> HEALTHY_WORKER = invocation -> {
        Object task = invocation.getArgument(2);
        if (task instanceof DegreeTask t) {
            return new DegreeResult(t.taskId(), t.partitionId(), GraphComputation.degrees(t.nodes(), t.edges()));
        }
        return GraphComputation.localBfs((BfsTask) task);
    };

    private final WorkerClient client = mock(WorkerClient.class, HEALTHY_WORKER);

    private static MasterService master(TaskDispatcher dispatcher, String... workers) {
        return new MasterService(dispatcher, String.join(",", workers), 1);
    }

    @Test
    void unreachableWorkerIsReplacedAndTheResultStaysExact() {
        // Vrai client HTTP vers un port fermé : « connexion refusée », comme un pod supprimé.
        String deadWorker = "http://localhost:" + Ports.free();
        WorkerClient realHttp = new HttpWorkerClient(500);
        WorkerClient mixed = new WorkerClient() {
            @Override
            public <R> R post(String url, String path, Object body, Class<R> type) {
                return url.equals(deadWorker) ? realHttp.post(url, path, body, type) : client.post(url, path, body, type);
            }
        };
        MasterService master = master(new TaskDispatcher(mixed, 1_000, 0, 60_000), W1, deadWorker, W3);
        Graph g = GraphGenerator.random(300, 1200, 21);

        DegreeResponse degree = master.degree(g, 0);
        assertTrue(degree.consistent());
        assertEquals(GraphComputation.sequentialDegrees(g), degree.degrees());
        assertEquals(deadWorker, degree.dispatch().retriedTasks().getFirst().attempts().getFirst().worker());

        assertEquals(GraphComputation.sequentialReachable(g, 0, 299), master.reachable(g, 0, 299, 0).reachable());
    }

    @Test
    void aTaskIsTriedAtMostMaxAttemptsTimes() {
        doThrow(new IllegalStateException("500")).when(client).post(anyString(), anyString(), any(), any());
        TaskDispatcher dispatcher = new TaskDispatcher(client, 1_000, 2, 60_000);
        DegreeTask task = new DegreeTask("t", 0, List.of(0), List.of());

        assertThrows(WorkersUnavailableException.class, () -> dispatcher.dispatch(List.of(task), List.of(W1, W2, W3),
                "/worker/degree", DegreeResult.class, DegreeTask::taskId, DegreeTask::partitionId));
        verify(client, times(2)).post(anyString(), anyString(), any(), any());
    }

    @Test
    void suspectedWorkerIsUsedAgainOnceItsSuspicionExpires() {
        // W1 tombe une fois puis revient (redémarrage d'un pod).
        doThrow(new IllegalStateException("500")).doAnswer(HEALTHY_WORKER)
                .when(client).post(eq(W1), anyString(), any(), any());
        TaskDispatcher dispatcher = new TaskDispatcher(client, 1_000, 0, 300);
        MasterService master = master(dispatcher, W1, W2, W3);
        Graph g = GraphGenerator.random(90, 300, 22);

        master.degree(g, 0);
        assertTrue(dispatcher.suspicionStatus(List.of(W1)).get(W1), "W1 doit être suspect après son échec");

        await().atMost(Duration.ofSeconds(2)).until(() -> !dispatcher.suspicionStatus(List.of(W1)).get(W1));
        DegreeResponse afterRecovery = master.degree(g, 0);

        assertEquals(0, afterRecovery.dispatch().failedAttempts());
        verify(client, times(2)).post(eq(W1), anyString(), any(), any()); // l'échec + le retour
    }

    @Test
    void whenEveryWorkerHangsTheMasterGivesUpInBoundedTime() {
        doAnswer(invocation -> {
            Thread.sleep(10_000); // ne répond jamais à temps
            return null;
        }).when(client).post(anyString(), anyString(), any(), any());
        MasterService master = master(new TaskDispatcher(client, 100, 0, 60_000), W1, W2, W3);

        // 4 tentatives de 100 ms par tâche, en parallèle : bien moins de 3 s.
        assertTimeoutPreemptively(Duration.ofSeconds(3),
                () -> assertThrows(WorkersUnavailableException.class,
                        () -> master.degree(GraphGenerator.random(30, 60, 23), 0)));
    }

    @Test
    void aLateAnswerIsNeverCountedTwice() {
        AtomicInteger lateAnswers = new AtomicInteger();
        doAnswer(invocation -> {
            Thread.sleep(300); // répond, mais après le timeout de 100 ms
            lateAnswers.incrementAndGet();
            return HEALTHY_WORKER.answer(invocation);
        }).when(client).post(eq(W2), anyString(), any(), any());
        MasterService master = master(new TaskDispatcher(client, 100, 0, 60_000), W1, W2, W3);
        Graph g = GraphGenerator.random(300, 900, 24);

        DegreeResponse r = master.degree(g, 0);

        // consistent = aucun sommet en double et chaque arc compté une seule fois
        assertTrue(r.consistent());
        assertEquals(GraphComputation.sequentialDegrees(g), r.degrees());
        assertEquals(0, lateAnswers.get(), "la tentative abandonnée doit être interrompue");
        assertFalse(r.dispatch().retriedTasks().isEmpty());
    }
}

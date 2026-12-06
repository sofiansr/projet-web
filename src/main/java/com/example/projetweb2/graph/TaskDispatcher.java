package com.example.projetweb2.graph;

import com.example.projetweb2.graph.GraphModels.Attempt;
import com.example.projetweb2.graph.GraphModels.DispatchStats;
import com.example.projetweb2.graph.GraphModels.TaskTrace;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.ToIntFunction;

/**
 * Distribue des tâches aux Workers en parallèle et les relance en cas de panne.
 *
 * <p>Principe :
 * <ul>
 *   <li>La tâche i est d'abord envoyée au Worker {@code i mod n} (répartition circulaire).</li>
 *   <li>Chaque tentative est bornée par {@code graph.worker-timeout-ms}. En cas d'erreur ou de
 *       dépassement, le Worker est marqué « suspect » pendant {@code graph.suspicion-ms} et la tâche
 *       est relancée sur un autre Worker (non suspect et pas encore essayé, si possible).</li>
 *   <li>Après {@code graph.max-attempts} échecs (par défaut n + 1), le calcul échoue
 *       ({@link WorkersUnavailableException} -> HTTP 503) : on ne renvoie jamais un résultat partiel.</li>
 * </ul>
 * Correction : une tâche contient toutes ses données et son traitement est déterministe
 * (idempotent). Le Master retient exactement UN résultat par tâche : la réponse tardive d'un
 * Worker abandonné est ignorée (connexion fermée), donc aucun résultat n'est compté deux fois.
 */
@Slf4j
@Component
@Profile("master")
public class TaskDispatcher {

    /** Résultats dans l'ordre des tâches + statistiques d'exécution. */
    public record Outcome<R>(List<R> results, DispatchStats stats) {
    }

    private record TaskRun<R>(R result, TaskTrace trace) {
    }

    private final WorkerClient client;
    private final long timeoutMs;
    private final int maxAttempts;
    private final long suspicionMs;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final Map<String, Long> suspectedUntil = new ConcurrentHashMap<>();

    public TaskDispatcher(WorkerClient client,
                          @Value("${graph.worker-timeout-ms:2000}") long timeoutMs,
                          @Value("${graph.max-attempts:0}") int maxAttempts,
                          @Value("${graph.suspicion-ms:5000}") long suspicionMs) {
        this.client = client;
        this.timeoutMs = timeoutMs;
        this.maxAttempts = maxAttempts;
        this.suspicionMs = suspicionMs;
    }

    public <T, R> Outcome<R> dispatch(List<T> tasks, List<String> workers, String path, Class<R> responseType,
                                      Function<T, String> idOf, ToIntFunction<T> partitionOf) {
        if (workers.isEmpty()) {
            throw new WorkersUnavailableException("Aucun worker configuré (WORKERS_URLS)");
        }
        List<Future<TaskRun<R>>> futures = new ArrayList<>(tasks.size());
        for (int i = 0; i < tasks.size(); i++) {
            int index = i;
            T task = tasks.get(i);
            futures.add(executor.submit(() -> runTask(index, task, workers, path, responseType,
                    idOf.apply(task), partitionOf.applyAsInt(task))));
        }

        List<R> results = new ArrayList<>(tasks.size());
        List<TaskTrace> retried = new ArrayList<>();
        int attempts = 0;
        try {
            for (Future<TaskRun<R>> f : futures) {
                TaskRun<R> run = f.get();
                results.add(run.result());
                attempts += run.trace().attempts().size();
                if (run.trace().attempts().size() > 1) {
                    retried.add(run.trace());
                }
            }
        } catch (ExecutionException e) {
            futures.forEach(f -> f.cancel(true));
            if (e.getCause() instanceof RuntimeException re) {
                throw re;
            }
            throw new IllegalStateException(e.getCause());
        } catch (InterruptedException e) {
            futures.forEach(f -> f.cancel(true));
            Thread.currentThread().interrupt();
            throw new WorkersUnavailableException("Distribution interrompue");
        }
        return new Outcome<>(results, new DispatchStats(tasks.size(), attempts, attempts - tasks.size(), retried));
    }

    /** État des Workers vu par le Master : true = suspect (en panne récente). */
    public Map<String, Boolean> suspicionStatus(List<String> workers) {
        Map<String, Boolean> status = new LinkedHashMap<>();
        workers.forEach(w -> status.put(w, isSuspected(w)));
        return status;
    }

    private <T, R> TaskRun<R> runTask(int index, T task, List<String> workers, String path, Class<R> responseType,
                                      String taskId, int partitionId) throws InterruptedException {
        int max = maxAttempts > 0 ? maxAttempts : workers.size() + 1;
        List<Attempt> attempts = new ArrayList<>();
        Set<String> tried = new HashSet<>();

        for (int a = 0; a < max; a++) {
            String worker = pickWorker(workers, index, a, tried);
            tried.add(worker);
            long start = System.nanoTime();
            Future<R> call = executor.submit(() -> client.post(worker, path, task, responseType));
            try {
                R result = call.get(timeoutMs, TimeUnit.MILLISECONDS);
                attempts.add(new Attempt(worker, "OK", null, elapsedMs(start)));
                suspectedUntil.remove(worker);
                if (a > 0) {
                    log.info("[Master] {} relancée avec succès sur {} (tentative {})", taskId, worker, a + 1);
                }
                return new TaskRun<>(result, new TaskTrace(taskId, partitionId, worker, List.copyOf(attempts)));
            } catch (TimeoutException e) {
                call.cancel(true);
                recordFailure(attempts, worker, "TIMEOUT", "aucune réponse après " + timeoutMs + " ms", start, taskId);
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                String outcome = isTimeout(cause) ? "TIMEOUT" : "ERROR";
                recordFailure(attempts, worker, outcome, String.valueOf(cause.getMessage()), start, taskId);
            } catch (InterruptedException e) {
                call.cancel(true);
                throw e;
            }
        }
        throw new WorkersUnavailableException("La tâche " + taskId + " a échoué " + max
                + " fois, aucun worker disponible : " + attempts);
    }

    /**
     * Choix du Worker pour la tentative {@code attempt} : d'abord un Worker sain jamais essayé,
     * puis un Worker jamais essayé (même suspect), sinon on reboucle sur la liste.
     */
    private String pickWorker(List<String> workers, int index, int attempt, Set<String> tried) {
        int n = workers.size();
        int start = index % n;
        for (int o = 0; o < n; o++) {
            String w = workers.get((start + o) % n);
            if (!tried.contains(w) && !isSuspected(w)) {
                return w;
            }
        }
        for (int o = 0; o < n; o++) {
            String w = workers.get((start + o) % n);
            if (!tried.contains(w)) {
                return w;
            }
        }
        return workers.get((start + attempt) % n);
    }

    private void recordFailure(List<Attempt> attempts, String worker, String outcome, String detail,
                               long start, String taskId) {
        attempts.add(new Attempt(worker, outcome, detail, elapsedMs(start)));
        suspectedUntil.put(worker, System.currentTimeMillis() + suspicionMs);
        log.warn("[Master] {} : échec sur {} ({} : {}), relance", taskId, worker, outcome, detail);
    }

    private boolean isSuspected(String worker) {
        Long until = suspectedUntil.get(worker);
        return until != null && until > System.currentTimeMillis();
    }

    private static boolean isTimeout(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof SocketTimeoutException || c instanceof java.net.http.HttpTimeoutException) {
                return true;
            }
        }
        return false;
    }

    private static long elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }
}

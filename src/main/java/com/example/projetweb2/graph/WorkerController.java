package com.example.projetweb2.graph;

import com.example.projetweb2.graph.GraphModels.BfsResult;
import com.example.projetweb2.graph.GraphModels.BfsTask;
import com.example.projetweb2.graph.GraphModels.DegreeResult;
import com.example.projetweb2.graph.GraphModels.DegreeTask;
import com.example.projetweb2.graph.GraphModels.WorkerStatus;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.Locale;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Worker de la partie 5 : sans état, il traite les tâches que lui envoie le Master.
 * Comme une tâche contient toutes ses données, n'importe quel Worker peut la (re)traiter :
 * c'est ce qui permet au Master de relancer une tâche ailleurs en cas de panne.
 *
 * <p>Injection de pannes (tests de résilience) : {@code POST /worker/fail?enabled=true&mode=ERROR|SLOW}.
 */
@Slf4j
@RestController
@RequestMapping("/worker")
@Profile("worker")
public class WorkerController {

    public enum FailMode { ERROR, SLOW }

    private static final long DEFAULT_SLOW_DELAY_MS = 10_000;

    private volatile boolean failEnabled = false;
    private volatile FailMode failMode = FailMode.ERROR;
    private volatile long slowDelayMs = DEFAULT_SLOW_DELAY_MS;
    private final AtomicLong tasksProcessed = new AtomicLong();

    @PostMapping("/degree")
    public DegreeResult degree(@RequestBody DegreeTask task) throws InterruptedException {
        injectFailure(task.taskId());
        DegreeResult result = new DegreeResult(task.taskId(), task.partitionId(),
                GraphComputation.degrees(task.nodes(), task.edges()));
        tasksProcessed.incrementAndGet();
        log.info("[Worker] {} : degré de {} sommets ({} arcs reçus)",
                task.taskId(), task.nodes().size(), task.edges().size());
        return result;
    }

    @PostMapping("/bfs")
    public BfsResult bfs(@RequestBody BfsTask task) throws InterruptedException {
        injectFailure(task.taskId());
        BfsResult result = GraphComputation.localBfs(task);
        tasksProcessed.incrementAndGet();
        log.info("[Worker] {} : frontière={} -> {} sommets locaux, {} externes, cible trouvée={}",
                task.taskId(), task.frontier().size(), result.reachedLocal().size(),
                result.external().size(), result.targetFound());
        return result;
    }

    /**
     * Active/désactive la panne simulée.
     * ERROR : répond 500 à toutes les tâches. SLOW : attend {@code delayMs} (par défaut 10 s,
     * donc plus que WORKER_TIMEOUT_MS) avant de répondre, pour simuler un résultat tardif.
     */
    @PostMapping("/fail")
    public WorkerStatus fail(@RequestParam boolean enabled,
                             @RequestParam(defaultValue = "ERROR") String mode,
                             @RequestParam(defaultValue = "" + DEFAULT_SLOW_DELAY_MS) long delayMs) {
        try {
            failMode = FailMode.valueOf(mode.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "mode doit valoir ERROR ou SLOW");
        }
        slowDelayMs = delayMs;
        failEnabled = enabled;
        log.warn("[Worker] Panne simulée : enabled={} mode={} delayMs={}", enabled, failMode, delayMs);
        return status();
    }

    @GetMapping("/status")
    public WorkerStatus status() {
        return new WorkerStatus(failEnabled, failMode.name(), slowDelayMs, tasksProcessed.get());
    }

    private void injectFailure(String taskId) throws InterruptedException {
        if (!failEnabled) {
            return;
        }
        if (failMode == FailMode.ERROR) {
            log.warn("[Worker] {} : panne simulée -> 500", taskId);
            throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR, "Panne simulée du worker");
        }
        log.warn("[Worker] {} : lenteur simulée ({} ms)", taskId, slowDelayMs);
        Thread.sleep(slowDelayMs);
    }
}

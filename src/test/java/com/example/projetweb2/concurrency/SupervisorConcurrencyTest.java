package com.example.projetweb2.concurrency;

import com.example.projetweb2.support.ForkRegistry;
import com.example.projetweb2.supervisor.SupervisorController;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Concurrence sur le superviseur (Dev 1) : 5 threads jouent les threads HTTP de Tomcat
 * et appellent directement le contrôleur, comme le ferait le serveur web.
 * L'exclusion mutuelle est vérifiée par un {@link ForkRegistry} indépendant du code testé.
 */
class SupervisorConcurrencyTest {

    private static final int N = 5;

    @Test
    void withLockTwoPhilosophersNeverHoldTheSameFork() {
        SupervisorController supervisor = new SupervisorController(N, "WITH_LOCK");
        ForkRegistry registry = new ForkRegistry(N);
        AtomicIntegerArray meals = new AtomicIntegerArray(N);

        // Le timeout détecte un éventuel interblocage.
        assertTimeoutPreemptively(Duration.ofSeconds(30), () -> runInParallel(id -> {
            while (meals.get(id) < 200) {
                if (tryAcquire(supervisor, id)) {
                    registry.take(id, id, (id + 1) % N);
                    LockSupport.parkNanos(20_000); // mange un court instant
                    registry.release(id, id, (id + 1) % N);
                    supervisor.release(id);
                    meals.incrementAndGet(id);
                }
            }
        }));

        assertEquals(0, registry.violations(), "une fourchette a été attribuée à deux philosophes");
    }

    /**
     * Démonstration de la faille de l'étape 3.1 : sans verrou, « vérifier puis réserver »
     * n'est pas atomique, deux voisins peuvent obtenir la même fourchette.
     * La course est probabiliste : si elle n'est pas observée, le test est ignoré (pas d'échec en CI).
     */
    @Test
    void noLockLetsTwoNeighboursGetTheSameFork() {
        SupervisorController supervisor = new SupervisorController(N, "NO_LOCK");
        ForkRegistry registry = new ForkRegistry(N);
        CyclicBarrier sameInstant = new CyclicBarrier(N);
        AtomicBoolean stop = new AtomicBoolean();

        assertTimeoutPreemptively(Duration.ofSeconds(60), () -> runInParallel(id -> {
            for (int round = 0; round < 5_000 && !stop.get(); round++) {
                try {
                    sameInstant.await(1, TimeUnit.SECONDS); // les 5 demandes partent en même temps
                } catch (BrokenBarrierException | TimeoutException otherThreadStopped) {
                    return;
                }
                if (tryAcquire(supervisor, id)) {
                    if (!registry.take(id, id, (id + 1) % N)) {
                        stop.set(true); // faille démontrée, inutile de continuer
                    }
                    LockSupport.parkNanos(200_000);
                    registry.release(id, id, (id + 1) % N);
                    supervisor.release(id);
                }
            }
        }));

        System.out.println("[MESURE] NO_LOCK : violations observées = " + registry.violations());
        assumeTrue(registry.violations() > 0, "course non observée sur cette exécution");
    }

    /**
     * Faille de l'étape 2 (une fourchette à la fois) : si les 5 philosophes prennent leur
     * fourchette gauche en même temps, plus aucun ne peut obtenir la droite : interblocage.
     */
    @Test
    void oneByOneDeadlocksWhenEveryoneTakesTheLeftFork() {
        SupervisorController supervisor = new SupervisorController(N, "ONE_BY_ONE");
        for (int id = 0; id < N; id++) {
            supervisor.acquire(id); // fourchette gauche : accordée
        }
        for (int id = 0; id < N; id++) {
            int philosopher = id;
            ResponseStatusException refused = assertThrows(ResponseStatusException.class,
                    () -> supervisor.acquire(philosopher)); // fourchette droite : prise par le voisin
            assertEquals(HttpStatus.CONFLICT, refused.getStatusCode());
        }
    }

    // ------------------------------------------------------------------ outils

    private interface PhilosopherLoop {
        void run(int id) throws Exception;
    }

    private static boolean tryAcquire(SupervisorController supervisor, int id) {
        try {
            supervisor.acquire(id);
            return true;
        } catch (ResponseStatusException conflict) {
            return false; // 409 : fourchette occupée, on réessaiera
        }
    }

    /** Lance un thread par philosophe et propage la première erreur. */
    private static void runInParallel(PhilosopherLoop loop) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(N);
        List<Future<?>> futures = new ArrayList<>();
        for (int id = 0; id < N; id++) {
            int philosopher = id;
            futures.add(pool.submit(() -> {
                loop.run(philosopher);
                return null;
            }));
        }
        try {
            for (Future<?> f : futures) {
                f.get();
            }
        } finally {
            pool.shutdownNow();
        }
    }
}

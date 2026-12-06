package com.example.projetweb2.integration;

import com.example.projetweb2.philosopher.SupervisorStrategy;
import com.example.projetweb2.support.ForkRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Superviseur (Dev 1) démarré pour de vrai (Tomcat, profil supervisor, mode WITH_LOCK).
 * 1) Contrat HTTP vérifié avec MockMvc.
 * 2) 5 philosophes = 5 vrais clients {@link SupervisorStrategy} qui passent par HTTP.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "SUPERVISOR_MODE=WITH_LOCK")
@ActiveProfiles("supervisor")
@AutoConfigureMockMvc
class SupervisorHttpIntegrationTest {

    private static final int N = 5;

    @Autowired
    private MockMvc mvc;

    @LocalServerPort
    private int port;

    // Le superviseur garde son état entre les tests : on rend toutes les fourchettes.
    @AfterEach
    void releaseEverything() throws Exception {
        for (int id = 0; id < N; id++) {
            mvc.perform(post("/forks/release").param("philosopherId", String.valueOf(id)));
        }
    }

    @Test
    void httpContractOfTheSupervisor() throws Exception {
        mvc.perform(post("/forks/acquire").param("philosopherId", "0")).andExpect(status().isNoContent());
        // P1 partage la fourchette 1 avec P0 : refusé
        mvc.perform(post("/forks/acquire").param("philosopherId", "1")).andExpect(status().isConflict());
        mvc.perform(post("/forks/release").param("philosopherId", "0")).andExpect(status().isNoContent());
        mvc.perform(post("/forks/acquire").param("philosopherId", "1")).andExpect(status().isNoContent());

        mvc.perform(post("/forks/acquire").param("philosopherId", "9")).andExpect(status().isBadRequest());
        mvc.perform(post("/forks/acquire")).andExpect(status().isBadRequest());
    }

    @Test
    void fivePhilosophersOverHttpNeverShareAFork() {
        String supervisorUrl = "http://localhost:" + port;
        ForkRegistry registry = new ForkRegistry(N);

        assertTimeoutPreemptively(Duration.ofSeconds(60), () -> {
            ExecutorService pool = Executors.newFixedThreadPool(N);
            List<Future<?>> philosophers = new ArrayList<>();
            for (int i = 0; i < N; i++) {
                int id = i;
                SupervisorStrategy client = new SupervisorStrategy(supervisorUrl, "WITH_LOCK");
                philosophers.add(pool.submit(() -> {
                    for (int meal = 0; meal < 5; meal++) {
                        client.acquireForks(id); // réessaie tout seul tant que la réponse est 409
                        registry.take(id, id, (id + 1) % N);
                        Thread.sleep(20);
                        registry.release(id, id, (id + 1) % N);
                        client.releaseForks(id);
                    }
                    return null;
                }));
            }
            for (Future<?> p : philosophers) {
                p.get();
            }
            pool.shutdownNow();
        });

        assertEquals(0, registry.violations());
    }
}

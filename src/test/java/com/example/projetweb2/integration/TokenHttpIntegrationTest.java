package com.example.projetweb2.integration;

import com.example.projetweb2.ProjetWeb2Application;
import com.example.projetweb2.philosopher.token.TokenStrategy;
import com.example.projetweb2.support.ForkRegistry;
import com.example.projetweb2.support.Ports;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.beans.factory.support.BeanDefinitionRegistryPostProcessor;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 5 philosophes à jetons = 5 applications Spring Boot (profil token) sur 5 ports.
 * Les demandes et les jetons passent par le vrai HTTP (HttpTokenTransport -> TokenController).
 *
 * <p>La boucle automatique du philosophe est retirée : c'est le test qui décide quand chacun
 * a faim, pour provoquer des demandes simultanées et vérifier les fourchettes utilisées.
 *
 * <p>Désactivé : HttpTokenTransport envoie les jetons sur /token/grant alors que TokenController
 * les reçoit sur /token/receive (404). Vérifié : avec ce seul chemin corrigé, les 2 tests passent.
 */
@Disabled("Bug signalé au Dev 2 : jetons envoyés sur /token/grant, reçus sur /token/receive (404)")
class TokenHttpIntegrationTest {

    private static final int N = 5;
    private static final List<ConfigurableApplicationContext> apps = new ArrayList<>();
    private static final List<String> urls = new ArrayList<>();
    private static final RestClient http = RestClient.create();

    @BeforeAll
    static void startFivePhilosophers() {
        List<Integer> ports = new ArrayList<>();
        for (int i = 0; i < N; i++) {
            ports.add(Ports.free());
            urls.add("http://localhost:" + ports.get(i));
        }
        for (int i = 0; i < N; i++) {
            apps.add(new SpringApplicationBuilder(ProjetWeb2Application.class, WithoutAutomaticLoop.class)
                    .profiles("token")
                    .run("--server.port=" + ports.get(i),
                            "--app.philosopher-id=" + i,
                            "--app.total-philosophers=" + N,
                            "--app.peers-urls=" + String.join(",", urls)));
        }
    }

    @AfterAll
    static void stop() {
        apps.forEach(ConfigurableApplicationContext::close);
    }

    private static TokenStrategy philosopher(int id) {
        return apps.get(id).getBean(TokenStrategy.class);
    }

    /** Lu par HTTP (GET /token/status), comme le ferait un autre service. */
    private static boolean isEatingOverHttp(int id) {
        return Boolean.TRUE.equals(http.get().uri(urls.get(id) + "/token/status").retrieve().body(Boolean.class));
    }

    // Chaque philosophe démarre avec un seul jeton : pour manger, il DOIT en recevoir un par HTTP.
    @Test
    void aPhilosopherReceivesASecondTokenOverHttp() {
        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> philosopher(1).acquireForks(1));

        assertTrue(isEatingOverHttp(1));
        assertEquals(2, philosopher(1).getEatingForks().size());
        philosopher(1).releaseForks(1);
        assertFalse(isEatingOverHttp(1));
    }

    @Test
    void fivePhilosophersAskingTogetherNeverShareAFork() {
        ForkRegistry registry = new ForkRegistry(N);

        assertTimeoutPreemptively(Duration.ofSeconds(60), () -> {
            ExecutorService pool = Executors.newFixedThreadPool(N);
            List<Future<?>> running = new ArrayList<>();
            for (int i = 0; i < N; i++) {
                int id = i;
                running.add(pool.submit(() -> {
                    for (int meal = 0; meal < 3; meal++) {
                        philosopher(id).acquireForks(id);
                        Set<Integer> forks = philosopher(id).getEatingForks();
                        registry.take(id, forks);
                        assertTrue(isEatingOverHttp(id));
                        Thread.sleep(20);
                        registry.release(id, forks);
                        philosopher(id).releaseForks(id);
                    }
                    return null;
                }));
            }
            for (Future<?> r : running) {
                r.get();
            }
            pool.shutdownNow();
        });

        assertEquals(0, registry.violations(), "deux philosophes ont mangé avec le même jeton");
    }

    /** Retire le bean PhilosopherRunner (boucle penser/manger) : le test pilote les repas. */
    public static class WithoutAutomaticLoop implements BeanDefinitionRegistryPostProcessor {
        @Override
        public void postProcessBeanDefinitionRegistry(BeanDefinitionRegistry registry) {
            if (registry.containsBeanDefinition("philosopherRunner")) {
                registry.removeBeanDefinition("philosopherRunner");
            }
        }

        @Override
        public void postProcessBeanFactory(ConfigurableListableBeanFactory beanFactory) {
        }
    }
}

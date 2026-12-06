package com.example.projetweb2.integration;

import com.example.projetweb2.ProjetWeb2Application;
import com.example.projetweb2.philosopher.token.TokenStrategy;
import com.example.projetweb2.support.ForkRegistry;
import com.example.projetweb2.support.Ports;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 5 philosophes à jetons (Dev 2) = 5 applications Spring Boot (profil token) sur 5 ports.
 * Les demandes et les jetons passent par le vrai HTTP (HttpTokenTransport -> TokenController).
 *
 * <p>La boucle automatique du philosophe est retirée : c'est le test qui décide quand chacun
 * a faim, pour provoquer des demandes simultanées et vérifier l'état des voisins.
 */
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

    @Test
    void twoNeighboursAskingAtTheSameTimeEatOneAfterTheOther() {
        // P0 et P1 se disputent la fourchette 1 : l'un doit attendre que l'autre ait fini.
        assertTimeoutPreemptively(Duration.ofSeconds(20), () -> runMeals(List.of(0, 1), 3));
        assertFalse(isEatingOverHttp(0));
        assertFalse(isEatingOverHttp(1));
    }

    @Test
    void fivePhilosophersShareTheForksOverHttp() {
        ForkRegistry registry = new ForkRegistry(N);
        assertTimeoutPreemptively(Duration.ofSeconds(60), () -> runMeals(List.of(0, 1, 2, 3, 4), 5, registry));
        assertEquals(0, registry.violations());
    }

    private void runMeals(List<Integer> ids, int meals) throws Exception {
        runMeals(ids, meals, new ForkRegistry(N));
    }

    private void runMeals(List<Integer> ids, int meals, ForkRegistry registry) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(ids.size());
        List<Future<?>> running = new ArrayList<>();
        for (int id : ids) {
            running.add(pool.submit(() -> {
                for (int meal = 0; meal < meals; meal++) {
                    philosopher(id).acquireForks(id);
                    registry.take(id, id, (id + 1) % N);

                    // Je tiens mes deux fourchettes : mes voisins ne peuvent pas manger.
                    assertTrue(isEatingOverHttp(id));
                    assertFalse(isEatingOverHttp((id + N - 1) % N), "le voisin gauche de P" + id + " mange");
                    assertFalse(isEatingOverHttp((id + 1) % N), "le voisin droit de P" + id + " mange");
                    Thread.sleep(20);

                    registry.release(id, id, (id + 1) % N);
                    philosopher(id).releaseForks(id);
                }
                return null;
            }));
        }
        for (Future<?> r : running) {
            r.get();
        }
        pool.shutdownNow();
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

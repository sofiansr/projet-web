package com.example.projetweb2.integration;

import com.example.projetweb2.ProjetWeb2Application;
import com.example.projetweb2.common.PhilosopherEvent;
import com.example.projetweb2.common.PhilosopherState;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Chaîne complète des événements : philosophes (profil naive, vraie boucle penser/manger)
 * -> Kafka (broker embarqué, pas besoin de Docker) -> monitor -> GET /dashboard.
 */
class KafkaMonitorIntegrationTest {

    private static final int PHILOSOPHERS = 2;
    private static final List<ConfigurableApplicationContext> apps = new ArrayList<>();
    private static EmbeddedKafkaKraftBroker kafka;
    private static String dashboardUrl;

    @BeforeAll
    static void start() {
        kafka = new EmbeddedKafkaKraftBroker(1, 1, "philosopher-events");
        kafka.afterPropertiesSet();
        String broker = "--spring.kafka.bootstrap-servers=" + kafka.getBrokersAsString();

        ConfigurableApplicationContext monitor = new SpringApplicationBuilder(ProjetWeb2Application.class)
                .profiles("monitor")
                .run("--server.port=0", broker,
                        // lit aussi les événements émis avant que le monitor soit abonné
                        "--spring.kafka.consumer.auto-offset-reset=earliest");
        apps.add(monitor);
        dashboardUrl = "http://localhost:" + monitor.getEnvironment().getProperty("local.server.port") + "/dashboard";

        for (int i = 0; i < PHILOSOPHERS; i++) {
            apps.add(new SpringApplicationBuilder(ProjetWeb2Application.class)
                    .profiles("naive")
                    .run("--server.port=0", broker, "--app.philosopher-id=" + i));
        }
    }

    @AfterAll
    static void stop() {
        // La boucle de PhilosopherRunner tourne dans un thread qui n'est pas arrêté à la
        // fermeture du contexte (signalé au groupe) : on l'interrompt nous-mêmes.
        Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.getName().startsWith("philosopher-"))
                .forEach(Thread::interrupt);
        apps.forEach(ConfigurableApplicationContext::close);
        kafka.destroy();
    }

    private static List<PhilosopherEvent> dashboard() {
        return RestClient.create().get().uri(dashboardUrl).retrieve()
                .body(new ParameterizedTypeReference<List<PhilosopherEvent>>() { });
    }

    @Test
    void everyMealIsVisibleOnTheDashboardInLamportOrder() {
        // Un cycle dure au plus 6 s (penser 1-3 s + manger 1-3 s).
        await().atMost(Duration.ofSeconds(60)).until(() -> dashboard().stream()
                .filter(e -> e.state() == PhilosopherState.DONE)
                .map(PhilosopherEvent::philosopherId).distinct().count() == PHILOSOPHERS);

        List<PhilosopherEvent> events = dashboard();

        // Ordre total du monitor : horodatage de Lamport, puis identifiant du philosophe.
        for (int i = 1; i < events.size(); i++) {
            PhilosopherEvent before = events.get(i - 1);
            PhilosopherEvent after = events.get(i);
            assertTrue(before.logicalTimestamp() < after.logicalTimestamp()
                    || (before.logicalTimestamp() == after.logicalTimestamp()
                    && before.philosopherId() <= after.philosopherId()), "dashboard mal trié");
        }

        // Pour chaque philosophe : HUNGRY -> EATING -> DONE, avec des dates strictement croissantes.
        List<PhilosopherState> cycle = List.of(PhilosopherState.HUNGRY, PhilosopherState.EATING, PhilosopherState.DONE);
        for (int id = 0; id < PHILOSOPHERS; id++) {
            int philosopher = id;
            List<PhilosopherEvent> own = events.stream().filter(e -> e.philosopherId() == philosopher).toList();
            for (int i = 0; i < own.size(); i++) {
                assertEquals(cycle.get(i % 3), own.get(i).state(), "P" + id + " : cycle incorrect");
                if (i > 0) {
                    assertTrue(own.get(i).logicalTimestamp() > own.get(i - 1).logicalTimestamp());
                }
            }
        }
    }
}

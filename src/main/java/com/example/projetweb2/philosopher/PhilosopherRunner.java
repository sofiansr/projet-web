package com.example.projetweb2.philosopher;

// boucle infinie (penser -> avoir faim -> manger -> terminer)
// utilise LamportClock
// appelle EatingStrategy et envoie les event

import com.example.projetweb2.common.LamportClock;
import com.example.projetweb2.common.PhilosopherEvent;
import com.example.projetweb2.common.PhilosopherState;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.Random;

@Slf4j
@RequiredArgsConstructor

@Component
@Profile({"naive", "supervisor-client", "token", "zookeeper"})
public class PhilosopherRunner implements CommandLineRunner {

    private final EatingStrategy eatingStrategy;
    private final LamportClock clock;
    private final KafkaTemplate<String, PhilosopherEvent> kafkaTemplate;
    private final Random random = new Random();

    @Value("${app.philosopher-id}")
    private int philosopherId;

    @Override
    public void run(String... args) throws Exception {
        new Thread(this::lifecycleLoop, "philosopher-" + philosopherId).start();
    }

    private void lifecycleLoop() {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                // 1. Penser
                log.info("[P{}] Réfléchit...", philosopherId);
                Thread.sleep(1000 + random.nextInt(2000));

                // 2. Avoir faim et demander les fourchettes
                sendEvent(PhilosopherState.HUNGRY);
                eatingStrategy.acquireForks(philosopherId);

                // 3. Manger
                sendEvent(PhilosopherState.EATING);
                Thread.sleep(1000 + random.nextInt(2000));

                // 4. Libérer les fourchettes et terminer
                eatingStrategy.releaseForks(philosopherId);
                sendEvent(PhilosopherState.DONE);

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                log.error("[P{}] Erreur dans la boucle : {}", philosopherId, e.getMessage());
            }
        }
    }

    private void sendEvent(PhilosopherState state) {
        int timestamp = clock.tick();
        PhilosopherEvent event = new PhilosopherEvent(philosopherId, state, timestamp);
        log.info("[P{}] État={} | Horloge={}", philosopherId, state, timestamp);
        kafkaTemplate.send("philosopher-events", String.valueOf(philosopherId), event);
    }
}

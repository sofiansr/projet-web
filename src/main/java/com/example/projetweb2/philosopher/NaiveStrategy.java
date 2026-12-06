package com.example.projetweb2.philosopher;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

@Component
@Profile("naive")
public class NaiveStrategy implements EatingStrategy {
    @Override
    public void acquireForks(int philosopherId) {
        // Aucune ressource partagée, le philosophe mange directement
    }

    @Override
    public void releaseForks(int philosopherId) {
        // Rien à libérer
    }
}

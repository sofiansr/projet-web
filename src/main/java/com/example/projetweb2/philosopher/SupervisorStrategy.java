package com.example.projetweb2.philosopher;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

@Component
@Profile("supervisor-client")
public class SupervisorStrategy implements EatingStrategy {

    private final RestClient restClient;
    private final String supervisorMode;

    public SupervisorStrategy(@Value("${SUPERVISOR_URL:http://localhost:8080}") String supervisorUrl,
                              @Value("${SUPERVISOR_MODE:ONE_BY_ONE}") String supervisorMode) {
        this.restClient = RestClient.builder().baseUrl(supervisorUrl).build();
        this.supervisorMode = supervisorMode;
    }

    @Override
    public void acquireForks(int philosopherId) {
        int acquisitionCount = "ONE_BY_ONE".equals(supervisorMode) ? 2 : 1;
        int acquiredCount = 0;
        try {
            while (acquiredCount < acquisitionCount) {
                acquireOne(philosopherId);
                acquiredCount++;
            }
        } catch (RuntimeException acquisitionFailure) {
            if (acquiredCount > 0) {
                try {
                    releaseForks(philosopherId);
                } catch (RuntimeException releaseFailure) {
                    acquisitionFailure.addSuppressed(releaseFailure);
                }
            }
            throw acquisitionFailure;
        }
    }

    @Override
    public void releaseForks(int philosopherId) {
        restClient.post()
                .uri(uriBuilder -> uriBuilder.path("/forks/release").queryParam("philosopherId", philosopherId).build())
                .retrieve()
                .toBodilessEntity();
    }

    private void acquireOne(int philosopherId) {
        while (true) {
            try {
                restClient.post()
                        .uri(uriBuilder -> uriBuilder.path("/forks/acquire")
                                .queryParam("philosopherId", philosopherId).build())
                        .retrieve()
                        .toBodilessEntity();
                return;
            } catch (HttpClientErrorException ex) {
                if (ex.getStatusCode() != HttpStatus.CONFLICT) {
                    throw ex;
                }
                sleepBackoff();
            }
        }
    }

    private void sleepBackoff() {
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for forks", e);
        }
    }
}

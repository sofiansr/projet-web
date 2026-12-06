package com.example.projetweb2.philosopher.token;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;

@Slf4j
@Component
@Profile("token")
public class HttpTokenTransport implements TokenTransport {

    private final List<String> peerUrls;
    private final RestClient restClient;
    private final int maxAttempts;
    private final long retryDelayMs;

    public HttpTokenTransport(
            @Value("${app.peers-urls}") String peersUrls,
            @Value("${app.token-http-timeout-ms:1000}") long timeoutMs,
            @Value("${app.token-http-max-attempts:3}") int maxAttempts,
            @Value("${app.token-http-retry-delay-ms:100}") long retryDelayMs) {
        this.peerUrls = Arrays.stream(peersUrls.split(","))
                .map(String::trim)
                .filter(u -> !u.isEmpty())
                .map(u -> u.endsWith("/") ? u.substring(0, u.length() - 1) : u)
                .toList();
        this.maxAttempts = Math.max(1, maxAttempts);
        this.retryDelayMs = retryDelayMs;

        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(Duration.ofMillis(timeoutMs));
        factory.setReadTimeout(Duration.ofMillis(timeoutMs));
        this.restClient = RestClient.builder().requestFactory(factory).build();
    }

    @Override
    public void sendRequest(int toPhilosopher, ForkRequest request) {
        postWithRetry(toPhilosopher, "/token/request", request);
    }

    @Override
    public void sendToken(int toPhilosopher, TokenMessage message) {
        postWithRetry(toPhilosopher, "/token/grant", message);
    }

    private void postWithRetry(int toPhilosopher, String path, Object body) {
        String url = peerUrls.get(toPhilosopher) + path;
        RuntimeException lastError = null;

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                restClient.post()
                        .uri(url)
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(body)
                        .retrieve()
                        .toBodilessEntity();
                return;
            } catch (RuntimeException e) {
                lastError = e;
                log.warn("Tentative {}/{} échouée vers {} : {}", attempt, maxAttempts, url, e.getMessage());
                if (attempt < maxAttempts) {
                    sleepQuietly(retryDelayMs);
                }
            }
        }
        throw new IllegalStateException("Échec définitif d'envoi vers " + url + " après " + maxAttempts + " tentatives", lastError);
    }

    private void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
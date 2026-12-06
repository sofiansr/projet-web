package com.example.projetweb2.graph;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.time.Duration;

/** Client HTTP du Master vers les Workers, avec timeouts de connexion et de lecture. */
@Component
@Profile("master")
public class HttpWorkerClient implements WorkerClient {

    private final RestClient restClient;

    public HttpWorkerClient(@Value("${graph.worker-timeout-ms:2000}") long timeoutMs) {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(Duration.ofMillis(timeoutMs));
        factory.setReadTimeout(Duration.ofMillis(timeoutMs));
        this.restClient = RestClient.builder().requestFactory(factory).build();
    }

    @Override
    public <R> R post(String workerUrl, String path, Object body, Class<R> responseType) {
        return restClient.post()
                .uri(workerUrl + path)
                .contentType(MediaType.APPLICATION_JSON)
                .body(body)
                .retrieve()
                .body(responseType);
    }
}

package com.example.projetweb2.philosopher.token;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.util.List;

@Slf4j
@Component
@Profile("token")
public class HttpTokenTransport implements TokenTransport {

    private final List<String> peerUrls;
    private final RestClient restClient;

    public HttpTokenTransport(@Value("${app.peers-urls}") List<String> peerUrls) {
        this.peerUrls = peerUrls;
        this.restClient = RestClient.create();
    }

    @Override
    public void sendRequest(int toPhilosopher, ForkRequest req) {
        String url = peerUrls.get(toPhilosopher) + "/token/request";
        try {
            restClient.post().uri(url).body(req).retrieve().toBodilessEntity();
        } catch (Exception e) {
            log.warn("Échec envoi ForkRequest vers P{} ({}) : {}", toPhilosopher, url, e.getMessage());
        }
    }

    @Override
    public void sendToken(int toPhilosopher, TokenMessage msg) {
        String url = peerUrls.get(toPhilosopher) + "/token/receive";
        try {
            restClient.post().uri(url).body(msg).retrieve().toBodilessEntity();
        } catch (Exception e) {
            log.warn("Échec envoi TokenMessage vers P{} ({}) : {}", toPhilosopher, url, e.getMessage());
        }
    }
}
package com.example.projetweb2.philosopher.token;

import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/token")
@Profile("token")
@RequiredArgsConstructor
public class TokenController {

    private final TokenStrategy tokenStrategy;

    @PostMapping("/request")
    public void receiveRequest(@RequestBody ForkRequest req) {
        tokenStrategy.onRequest(req);
    }

    @PostMapping("/receive")
    public void receiveToken(@RequestBody TokenMessage msg) {
        tokenStrategy.onToken(msg);
    }

    @GetMapping("/status")
    public boolean status() {
        return tokenStrategy.isEating();
    }
}
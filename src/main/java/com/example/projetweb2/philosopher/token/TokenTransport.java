package com.example.projetweb2.philosopher.token;

public interface TokenTransport {
    void sendRequest(int toPhilosopher, ForkRequest req);
    void sendToken(int toPhilosopher, TokenMessage msg);
}
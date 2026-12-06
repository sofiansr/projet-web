package com.example.projetweb2.philosopher.token;

public record ForkRequest(int requesterId, int forkId, int timestamp) {
}
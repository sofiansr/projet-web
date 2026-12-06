package com.example.projetweb2.philosopher.token;

// Un philosophe demande n'importe quelle fourchette disponible (à tout le monde)

public record ForkRequest(int requesterId, int timestamp) {
}
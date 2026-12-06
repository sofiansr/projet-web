package com.example.projetweb2.graph;

/**
 * Transport Master -> Worker. L'implémentation réelle est HTTP ({@link HttpWorkerClient}) ;
 * l'interface permet de tester la logique de relance sans réseau.
 */
@FunctionalInterface
public interface WorkerClient {

    /** Envoie {@code body} en POST sur {@code workerUrl + path} et renvoie la réponse désérialisée. */
    <R> R post(String workerUrl, String path, Object body, Class<R> responseType);
}

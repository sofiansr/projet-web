package com.example.projetweb2.graph;

/** Une tâche a échoué sur toutes les tentatives autorisées : le résultat ne peut pas être calculé. */
public class WorkersUnavailableException extends RuntimeException {

    public WorkersUnavailableException(String message) {
        super(message);
    }
}

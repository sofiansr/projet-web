package com.example.projetweb2.support;

import java.io.IOException;
import java.net.ServerSocket;

public final class Ports {

    private Ports() {
    }

    /** Port TCP libre, pour connaître l'URL d'un service avant de le démarrer. */
    public static int free() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}

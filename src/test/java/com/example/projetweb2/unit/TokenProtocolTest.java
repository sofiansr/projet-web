package com.example.projetweb2.unit;

import com.example.projetweb2.common.LamportClock;
import com.example.projetweb2.philosopher.token.ForkRequest;
import com.example.projetweb2.philosopher.token.TokenMessage;
import com.example.projetweb2.philosopher.token.TokenStrategy;
import com.example.projetweb2.philosopher.token.TokenTransport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

/**
 * Règles du protocole à jetons (Dev 2), testées sur UN philosophe isolé :
 * le réseau est remplacé par un mock Mockito, on vérifie les messages qu'il envoie.
 *
 * <p>On teste P1 parmi 5 : il gère la fourchette 1 (jeton détenu au départ),
 * et doit obtenir la fourchette 2 auprès de P2. La fourchette 1 est disputée avec P0.
 */
class TokenProtocolTest {

    private final TokenTransport transport = mock(TokenTransport.class);
    private final LamportClock clock = new LamportClock();
    private final ExecutorService philosopherThread = Executors.newSingleThreadExecutor();
    private TokenStrategy p1;

    @BeforeEach
    void createPhilosopher() {
        p1 = new TokenStrategy(1, 5, transport, clock);
    }

    @AfterEach
    void stop() {
        philosopherThread.shutdownNow();
    }

    /** P1 a faim : acquireForks() bloque dans un autre thread, en attendant la fourchette 2. */
    private Future<?> becomeHungry() {
        Future<?> meal = philosopherThread.submit(() -> {
            p1.acquireForks(1);
            return null;
        });
        verify(transport, timeout(1_000)).sendRequest(eq(2), any());
        return meal;
    }

    private void eat() throws Exception {
        Future<?> meal = becomeHungry();
        p1.onToken(new TokenMessage(2, 2, 1));
        meal.get(1, TimeUnit.SECONDS);
    }

    @Test
    void hungryPhilosopherAsksOnlyForTheMissingForkWithItsLamportTime() throws Exception {
        clock.update(9); // horloge à 10
        Future<?> meal = becomeHungry();

        // La demande est datée par l'horloge (10 + 1) et ne vise que la fourchette manquante.
        verify(transport).sendRequest(2, new ForkRequest(1, 2, 11));
        verify(transport, never()).sendRequest(eq(0), any());
        assertFalse(p1.isEating());

        p1.onToken(new TokenMessage(2, 2, 30));
        meal.get(1, TimeUnit.SECONDS);
        assertTrue(p1.isEating());
        assertEquals(31, clock.getTime()); // réception : max(11, 30) + 1
    }

    @Test
    void thinkingPhilosopherGivesItsForkImmediately() {
        p1.onRequest(new ForkRequest(0, 1, 5));

        // réception : max(0, 5) + 1 = 6, puis envoi du jeton : 7
        verify(transport).sendToken(0, new TokenMessage(1, 1, 7));
    }

    @Test
    void eatingPhilosopherKeepsTheForkUntilItReleasesIt() throws Exception {
        eat();

        p1.onRequest(new ForkRequest(0, 1, 100));
        verify(transport, never()).sendToken(anyInt(), any());

        p1.releaseForks(1);
        verify(transport).sendToken(eq(0), any());
        assertFalse(p1.isEating());
    }

    @Test
    void hungryPhilosopherWithTheOlderRequestKeepsTheFork() {
        becomeHungry(); // demande datée 1

        p1.onRequest(new ForkRequest(0, 1, 5)); // demande plus récente de P0
        verify(transport, never()).sendToken(anyInt(), any());
    }

    // Sans cette règle, deux voisins affamés se garderaient chacun leur jeton : interblocage.
    @Test
    void hungryPhilosopherWithTheYoungerRequestGivesTheForkAndAsksAgain() {
        clock.update(50);
        becomeHungry(); // demande datée 52

        p1.onRequest(new ForkRequest(0, 1, 10)); // P0 a demandé avant

        verify(transport).sendToken(eq(0), any());
        verify(transport).sendRequest(0, new ForkRequest(1, 1, 52));
    }

    @Test
    void equalTimestampsAreBrokenByTheSmallerPhilosopherId() {
        becomeHungry(); // demande datée 1

        p1.onRequest(new ForkRequest(0, 1, 1)); // même date, mais 0 < 1 : P0 est prioritaire
        verify(transport).sendToken(eq(0), any());
    }

    @Test
    void networkFailureWhileSendingATokenDoesNotCrashThePhilosopher() {
        doThrow(new IllegalStateException("connexion refusée")).when(transport).sendToken(anyInt(), any());

        assertDoesNotThrow(() -> p1.onRequest(new ForkRequest(0, 1, 5)));
    }
}

package com.example.projetweb2.unit;

import com.example.projetweb2.common.LamportClock;
import com.example.projetweb2.philosopher.token.ForkRequest;
import com.example.projetweb2.philosopher.token.TokenMessage;
import com.example.projetweb2.philosopher.token.TokenStrategy;
import com.example.projetweb2.philosopher.token.TokenTransport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.Set;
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
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Règles du protocole à jetons, testées sur UN philosophe isolé : le réseau est remplacé
 * par un mock Mockito, on vérifie les messages qu'il envoie.
 *
 * <p>On teste P1 parmi 5. Il détient au départ le jeton de la fourchette 1 et doit en obtenir
 * un second, n'importe lequel, auprès des autres (deux fourchettes quelconques, sujet § 3.3).
 */
class TokenProtocolTest {

    /** Délai de retransmission très long : aucune retransmission ne parasite les tests. */
    private static final long NO_RETRY_MS = 60_000;

    private final TokenTransport transport = mock(TokenTransport.class);
    private final LamportClock clock = new LamportClock();
    private final ExecutorService philosopherThread = Executors.newSingleThreadExecutor();
    private TokenStrategy p1;

    @BeforeEach
    void createPhilosopher() {
        p1 = new TokenStrategy(1, 5, NO_RETRY_MS, transport, clock);
    }

    @AfterEach
    void stop() {
        philosopherThread.shutdownNow();
    }

    /** P1 a faim : acquireForks() bloque dans un autre thread, en attendant un second jeton. */
    private Future<?> becomeHungry(TokenStrategy philosopher) {
        Future<?> meal = philosopherThread.submit(() -> {
            philosopher.acquireForks(1);
            return null;
        });
        verify(transport, timeout(1_000)).sendRequest(eq(0), any()); // la diffusion est partie
        return meal;
    }

    private void eatWithForks1And2() throws Exception {
        Future<?> meal = becomeHungry(p1);
        p1.onToken(new TokenMessage(2, 2, 1));
        meal.get(1, TimeUnit.SECONDS);
        assertEquals(Set.of(1, 2), p1.getEatingForks());
    }

    @Test
    void hungryPhilosopherBroadcastsOneTimestampedRequestToEveryPeer() throws Exception {
        clock.update(9); // horloge à 10
        Future<?> meal = becomeHungry(p1);

        // Même demande, datée par l'horloge (10 + 1), envoyée à tous sauf à lui-même.
        for (int peer : new int[]{0, 2, 3, 4}) {
            verify(transport).sendRequest(peer, new ForkRequest(1, 11));
        }
        verify(transport, never()).sendRequest(eq(1), any());
        assertFalse(p1.isEating());

        p1.onToken(new TokenMessage(3, 3, 30)); // n'importe quelle fourchette convient
        meal.get(1, TimeUnit.SECONDS);
        assertTrue(p1.isEating());
        assertEquals(Set.of(1, 3), p1.getEatingForks());
        assertEquals(31, clock.getTime()); // réception : max(11, 30) + 1
    }

    @Test
    void thinkingPhilosopherGivesItsForkImmediately() {
        p1.onRequest(new ForkRequest(0, 5));

        // réception : max(0, 5) + 1 = 6, puis envoi du jeton : 7
        verify(transport).sendToken(0, new TokenMessage(1, 1, 7));
        assertTrue(p1.getOwnedForks().isEmpty());
    }

    @Test
    void eatingPhilosopherKeepsItsTwoForksUntilItReleasesThem() throws Exception {
        eatWithForks1And2();

        p1.onRequest(new ForkRequest(0, 100));
        verify(transport, never()).sendToken(anyInt(), any());

        p1.releaseForks(1);
        verify(transport).sendToken(eq(0), any());
        assertFalse(p1.isEating());
    }

    // Un philosophe qui mange n'a besoin que de 2 jetons : un 3e doit être cédé tout de suite.
    @Test
    void eatingPhilosopherGivesASpareForkAtOnce() throws Exception {
        eatWithForks1And2();
        p1.onToken(new TokenMessage(3, 3, 5));

        p1.onRequest(new ForkRequest(0, 100));

        verify(transport).sendToken(eq(0), argThat(token -> token.forkId() == 3));
        assertTrue(p1.isEating());
    }

    @Test
    void hungryPhilosopherWithTheOlderRequestKeepsItsFork() {
        becomeHungry(p1); // demande datée 1

        p1.onRequest(new ForkRequest(0, 5)); // demande plus récente de P0
        verify(transport, never()).sendToken(anyInt(), any());
    }

    // Sans cette règle, deux affamés garderaient chacun leur unique jeton : interblocage.
    @Test
    void hungryPhilosopherWithTheYoungerRequestGivesItsFork() {
        clock.update(50);
        becomeHungry(p1); // demande datée 52

        p1.onRequest(new ForkRequest(0, 10)); // P0 a demandé avant

        verify(transport).sendToken(eq(0), argThat(token -> token.forkId() == 1));
    }

    @Test
    void equalTimestampsAreBrokenByTheSmallerPhilosopherId() {
        becomeHungry(p1); // demande datée 1

        p1.onRequest(new ForkRequest(0, 1)); // même date, mais 0 < 1 : P0 est prioritaire
        verify(transport).sendToken(eq(0), any());
    }

    // Les retransmissions d'une même demande ne doivent pas coûter deux jetons.
    @Test
    void aRetransmittedRequestIsServedOnlyOnce() throws Exception {
        eatWithForks1And2();
        p1.onRequest(new ForkRequest(0, 100));
        p1.onRequest(new ForkRequest(0, 100)); // retransmission

        p1.releaseForks(1);

        verify(transport, times(1)).sendToken(eq(0), any());
    }

    @Test
    void aTokenThatCannotBeSentIsKeptInsteadOfLost() {
        doThrow(new IllegalStateException("connexion refusée")).when(transport).sendToken(anyInt(), any());

        assertDoesNotThrow(() -> p1.onRequest(new ForkRequest(0, 5)));
        assertEquals(Set.of(1), p1.getOwnedForks()); // jeton récupéré localement
    }

    @Test
    void anUnansweredRequestIsRetransmittedWithTheSameTimestamp() {
        TokenStrategy impatient = new TokenStrategy(1, 5, 50, transport, clock);
        becomeHungry(impatient);

        // Personne ne répond : nouvelle diffusion toutes les 50 ms.
        ArgumentCaptor<ForkRequest> sent = ArgumentCaptor.forClass(ForkRequest.class);
        verify(transport, timeout(2_000).atLeast(3)).sendRequest(eq(2), sent.capture());

        // Même estampille à chaque fois : le philosophe garde sa place dans l'ordre de priorité.
        assertEquals(1, sent.getAllValues().stream().map(ForkRequest::timestamp).distinct().count());
    }
}

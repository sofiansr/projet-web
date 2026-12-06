package com.example.projetweb2.philosopher.token;

import com.example.projetweb2.common.LamportClock;
import com.example.projetweb2.common.PhilosopherState;
import com.example.projetweb2.philosopher.EatingStrategy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

@Slf4j
@Component
@Profile("token")
public class TokenStrategy implements EatingStrategy {

    private final int philosopherId;
    private final int leftFork;
    private final int rightFork;
    private final int leftNeighbor;
    private final int rightNeighbor;

    private final TokenTransport transport;
    private final LamportClock clock;

    private final Set<Integer> ownedForks = new HashSet<>();
    private final Map<Integer, ForkRequest> deferredRequests = new HashMap<>();

    private PhilosopherState state = PhilosopherState.THINKING;
    private int myRequestTimestamp = Integer.MAX_VALUE;

    @Autowired
    public TokenStrategy(
            @Value("${app.philosopher-id:0}") int philosopherId,
            @Value("${app.total-philosophers:5}") int totalPhilosophers,
            TokenTransport transport,
            LamportClock clock) {
        this.philosopherId = philosopherId;
        this.transport = transport;
        this.clock = clock;

        this.leftFork = philosopherId;
        this.rightFork = (philosopherId + 1) % totalPhilosophers;
        this.leftNeighbor = (philosopherId - 1 + totalPhilosophers) % totalPhilosophers;
        this.rightNeighbor = (philosopherId + 1) % totalPhilosophers;

        // Règle d'init : la fourchette i est détenue au départ par le philosophe i
        this.ownedForks.add(philosopherId);
    }

    // ---------- API publique ----------

    @Override
    public void acquireForks(int ignored) throws InterruptedException {
        becomeHungryAndRequestMissingForks();
        try {
            awaitBothForks();
        } catch (InterruptedException e) {
            releaseForks(ignored);
            throw e;
        }
    }

    @Override
    public void releaseForks(int ignored) {
        sendAfterUnlock(out -> {
            state = PhilosopherState.THINKING;
            myRequestTimestamp = Integer.MAX_VALUE;

            // On ne sert (et ne retire) que les demandes dont on détient actuellement le jeton
            deferredRequests.values().removeIf(req -> {
                if (!ownedForks.contains(req.forkId())) {
                    return false;
                }
                giveFork(req, out);
                return true;
            });
        });
    }

    public void onRequest(ForkRequest req) {
        sendAfterUnlock(out -> {
            clock.update(req.timestamp());
            serveOrDefer(req, out);
        });
    }

    public void onToken(TokenMessage msg) {
        sendAfterUnlock(out -> {
            clock.update(msg.timestamp());
            ownedForks.add(msg.forkId());
            notifyAll();

            // Traite immédiatement une demande qui attendait l'arrivée de ce jeton
            ForkRequest pending = deferredRequests.remove(msg.forkId());
            if (pending != null) {
                serveOrDefer(pending, out);
            }
        });
    }

    public synchronized boolean isEating() {
        return state == PhilosopherState.EATING;
    }

    // ---------- Étapes de acquireForks ----------

    private void becomeHungryAndRequestMissingForks() {
        sendAfterUnlock(out -> {
            state = PhilosopherState.HUNGRY;
            myRequestTimestamp = clock.tick();
            requestIfMissing(leftFork, leftNeighbor, out);
            requestIfMissing(rightFork, rightNeighbor, out);
        });
    }

    private synchronized void awaitBothForks() throws InterruptedException {
        while (!hasBothForks()) {
            wait();
        }
        state = PhilosopherState.EATING;
        log.info("[P{}] Possède les jetons {} et {}, commence à manger", philosopherId, leftFork, rightFork);
    }

    // ---------- Règles métier (appelées sous verrou) ----------

    private void serveOrDefer(ForkRequest req, List<Runnable> out) {
        if (!ownedForks.contains(req.forkId()) || hasPriorityOver(req)) {
            deferredRequests.put(req.forkId(), req);
            return;
        }

        giveFork(req, out);

        // Si on a faim en cédant le jeton à un plus prioritaire, on le redemande aussitôt
        if (state == PhilosopherState.HUNGRY) {
            ForkRequest reRequest = new ForkRequest(philosopherId, req.forkId(), myRequestTimestamp);
            out.add(() -> transport.sendRequest(req.requesterId(), reRequest));
        }
    }

    private boolean hasBothForks() {
        return ownedForks.contains(leftFork) && ownedForks.contains(rightFork);
    }

    private boolean hasPriorityOver(ForkRequest req) {
        return switch (state) {
            case EATING -> true;
            case THINKING, DONE -> false;
            case HUNGRY -> myRequestTimestamp < req.timestamp()
                    || (myRequestTimestamp == req.timestamp() && philosopherId < req.requesterId());
        };
    }

    private void requestIfMissing(int fork, int neighbor, List<Runnable> out) {
        if (ownedForks.contains(fork)) {
            return;
        }
        ForkRequest req = new ForkRequest(philosopherId, fork, myRequestTimestamp);
        out.add(() -> transport.sendRequest(neighbor, req));
    }

    private void giveFork(ForkRequest req, List<Runnable> out) {
        ownedForks.remove(req.forkId());
        TokenMessage msg = new TokenMessage(req.forkId(), philosopherId, clock.tick());
        out.add(() -> transport.sendToken(req.requesterId(), msg));
    }

    // ---------- Exécution réseau hors verrou ----------

    private void sendAfterUnlock(Consumer<List<Runnable>> criticalSection) {
        List<Runnable> out = new ArrayList<>();
        synchronized (this) {
            criticalSection.accept(out);
        }
        for (Runnable task : out) {
            try {
                task.run();
            } catch (RuntimeException e) {
                log.error("[P{}] Échec d'envoi réseau", philosopherId, e);
            }
        }
    }
}
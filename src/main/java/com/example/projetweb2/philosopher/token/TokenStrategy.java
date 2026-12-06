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
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

@Slf4j
@Component
@Profile("token")
public class TokenStrategy implements EatingStrategy {

    private static final Comparator<ForkRequest> PRIORITY_ORDER = Comparator
            .comparingInt(ForkRequest::timestamp)
            .thenComparingInt(ForkRequest::requesterId);

    private final int philosopherId;
    private final int totalPhilosophers;
    private final long retryTimeoutMs;
    private final TokenTransport transport;
    private final LamportClock clock;

    private PhilosopherState state = PhilosopherState.THINKING;
    private int requestTimestamp = -1;

    // Jetons actuellement détenus par ce philosophe (démarre avec sa fourchette F_i)
    private final Set<Integer> ownedForks = new HashSet<>();
    // Les 2 jetons verrouillés pendant le repas
    private final Set<Integer> eatingForks = new HashSet<>();
    // Demandes mémorisées (clé = requesterId pour dédupliquer les retransmissions)
    private final Map<Integer, ForkRequest> deferredRequests = new HashMap<>();

    @Autowired
    public TokenStrategy(
            @Value("${app.philosopher-id:0}") int philosopherId,
            @Value("${app.total-philosophers:5}") int totalPhilosophers,
            @Value("${app.token-retry-timeout-ms:300}") long retryTimeoutMs,
            TokenTransport transport,
            LamportClock clock) {
        if (totalPhilosophers < 2) {
            throw new IllegalArgumentException("totalPhilosophers doit être >= 2");
        }
        this.philosopherId = philosopherId;
        this.totalPhilosophers = totalPhilosophers;
        this.retryTimeoutMs = retryTimeoutMs;
        this.transport = transport;
        this.clock = clock;
        this.ownedForks.add(philosopherId);
    }

    public TokenStrategy(int philosopherId, int totalPhilosophers, TokenTransport transport, LamportClock clock) {
        this(philosopherId, totalPhilosophers, 300L, transport, clock);
    }

    @Override
    public void acquireForks(int ignored) throws InterruptedException {
        becomeHungryAndBroadcast();
        try {
            while (!tryStartEatingOrWait()) {
                rebroadcastRequest();
            }
            // Cède immédiatement d'éventuelles fourchettes en surplus (> 2)
            sendAfterUnlock(this::serveDeferredRequests);
        } catch (InterruptedException e) {
            releaseForks(ignored);
            throw e;
        }
    }

    @Override
    public void releaseForks(int ignored) {
        sendAfterUnlock(out -> {
            eatingForks.clear();
            state = PhilosopherState.THINKING;
            requestTimestamp = -1;
            serveDeferredRequests(out);
        });
    }

    public void onRequest(ForkRequest request) {
        if (request.requesterId() == philosopherId) {
            return;
        }
        sendAfterUnlock(out -> {
            clock.update(request.timestamp());
            ForkRequest existing = deferredRequests.get(request.requesterId());
            if (existing == null || request.timestamp() >= existing.timestamp()) {
                deferredRequests.put(request.requesterId(), request);
            }
            serveDeferredRequests(out);
        });
    }

    public void onToken(TokenMessage message) {
        sendAfterUnlock(out -> {
            clock.update(message.timestamp());
            ownedForks.add(message.forkId());
            notifyAll();
            serveDeferredRequests(out);
        });
    }

    public synchronized boolean isEating() {
        return state == PhilosopherState.EATING;
    }

    public synchronized Set<Integer> getEatingForks() {
        return Set.copyOf(eatingForks);
    }

    public synchronized Set<Integer> getOwnedForks() {
        return Set.copyOf(ownedForks);
    }

    // ------------------------------------------------------------------ Logique interne

    private void becomeHungryAndBroadcast() {
        sendAfterUnlock(out -> {
            state = PhilosopherState.HUNGRY;
            requestTimestamp = clock.tick();
            if (ownedForks.size() < 2) {
                broadcastRequest(out);
            }
        });
    }

    private void rebroadcastRequest() {
        sendAfterUnlock(out -> {
            if (state == PhilosopherState.HUNGRY && ownedForks.size() < 2) {
                log.debug("[P{}] Timeout d'attente, retransmission de la demande (ts={})",
                        philosopherId, requestTimestamp);
                broadcastRequest(out);
            }
        });
    }

    private void broadcastRequest(List<Runnable> out) {
        // On conserve le même requestTimestamp lors des retransmissions pour garantir l'équité
        ForkRequest req = new ForkRequest(philosopherId, requestTimestamp);
        for (int peer = 0; peer < totalPhilosophers; peer++) {
            if (peer != philosopherId) {
                int target = peer;
                out.add(() -> transport.sendRequest(target, req));
            }
        }
    }

    private synchronized boolean tryStartEatingOrWait() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(retryTimeoutMs);
        while (ownedForks.size() < 2) {
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (remainingMs <= 0) {
                return false;
            }
            wait(remainingMs);
        }
        Iterator<Integer> it = ownedForks.iterator();
        eatingForks.clear();
        eatingForks.add(it.next());
        eatingForks.add(it.next());
        state = PhilosopherState.EATING;
        log.info("[P{}] Possède les jetons {}, commence à manger", philosopherId, eatingForks);
        return true;
    }

    /**
     * Attribue automatiquement les fourchettes disponibles aux demandes en attente,
     * par ordre de priorité Lamport (timestamp croissant, puis requesterId croissant).
     */
    private void serveDeferredRequests(List<Runnable> out) {
        if (deferredRequests.isEmpty() || ownedForks.isEmpty()) {
            return;
        }
        List<ForkRequest> sorted = new ArrayList<>(deferredRequests.values());
        sorted.sort(PRIORITY_ORDER);

        for (ForkRequest req : sorted) {
            Integer forkToGive = pickForkToGive(req);
            if (forkToGive == null) {
                break;
            }
            deferredRequests.remove(req.requesterId());
            giveFork(req.requesterId(), forkToGive, out);
        }
    }

    private Integer pickForkToGive(ForkRequest req) {
        if (ownedForks.isEmpty()) {
            return null;
        }
        return switch (state) {
            case THINKING, DONE -> ownedForks.iterator().next();
            case EATING -> ownedForks.stream()
                    .filter(f -> !eatingForks.contains(f))
                    .findFirst()
                    .orElse(null);
            case HUNGRY -> {
                if (ownedForks.size() > 2) {
                    yield ownedForks.iterator().next();
                }
                if (ownedForks.size() == 1 && hasHigherPriority(req)) {
                    yield ownedForks.iterator().next();
                }
                yield null;
            }
        };
    }

    private boolean hasHigherPriority(ForkRequest req) {
        return req.timestamp() < requestTimestamp
                || (req.timestamp() == requestTimestamp && req.requesterId() < philosopherId);
    }

    private void giveFork(int toPhilosopher, int forkId, List<Runnable> out) {
        ownedForks.remove(forkId);
        TokenMessage msg = new TokenMessage(forkId, philosopherId, clock.tick());
        out.add(() -> {
            try {
                transport.sendToken(toPhilosopher, msg);
            } catch (RuntimeException e) {
                log.warn("[P{}] Échec d'envoi du jeton {} vers P{} -> récupération locale",
                        philosopherId, forkId, toPhilosopher, e);
                reclaimFork(forkId);
            }
        });
    }

    private void reclaimFork(int forkId) {
        sendAfterUnlock(out -> {
            ownedForks.add(forkId);
            notifyAll();
            serveDeferredRequests(out);
        });
    }

    private void sendAfterUnlock(Consumer<List<Runnable>> criticalSection) {
        List<Runnable> out = new ArrayList<>();
        synchronized (this) {
            criticalSection.accept(out);
        }
        for (Runnable task : out) {
            try {
                task.run();
            } catch (RuntimeException e) {
                log.warn("[P{}] Échec d'envoi réseau : {}", philosopherId, e.getMessage());
            }
        }
    }
}
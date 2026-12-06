package com.example.projetweb2.support;

import com.example.projetweb2.philosopher.token.ForkRequest;
import com.example.projetweb2.philosopher.token.TokenMessage;
import com.example.projetweb2.philosopher.token.TokenStrategy;
import com.example.projetweb2.philosopher.token.TokenTransport;

import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * « Réseau » en mémoire entre des {@link TokenStrategy}.
 *
 * <p>Chaque message est livré de façon asynchrone, sur un autre thread, après un délai
 * aléatoire entre {@code minDelayMs} et {@code maxDelayMs} : comme en HTTP, les messages
 * peuvent se croiser et arriver dans le désordre, ce qui multiplie les entrelacements testés.
 */
public class InMemoryTokenTransport implements TokenTransport, AutoCloseable {

    private final ScheduledExecutorService network = Executors.newScheduledThreadPool(4);
    private final long minDelayMs;
    private final long maxDelayMs;
    private final AtomicLong messages = new AtomicLong();
    private volatile List<TokenStrategy> philosophers = List.of();

    public InMemoryTokenTransport(long minDelayMs, long maxDelayMs) {
        this.minDelayMs = minDelayMs;
        this.maxDelayMs = maxDelayMs;
    }

    /** Les philosophes ont besoin du transport pour être construits : on les branche ensuite. */
    public void connect(List<TokenStrategy> philosophers) {
        this.philosophers = philosophers;
    }

    @Override
    public void sendRequest(int toPhilosopher, ForkRequest req) {
        deliver(() -> philosophers.get(toPhilosopher).onRequest(req));
    }

    @Override
    public void sendToken(int toPhilosopher, TokenMessage msg) {
        deliver(() -> philosophers.get(toPhilosopher).onToken(msg));
    }

    public long messageCount() {
        return messages.get();
    }

    private void deliver(Runnable delivery) {
        messages.incrementAndGet();
        long delay = ThreadLocalRandom.current().nextLong(minDelayMs, maxDelayMs + 1);
        network.schedule(delivery, delay, TimeUnit.MILLISECONDS);
    }

    @Override
    public void close() {
        network.shutdownNow();
    }
}

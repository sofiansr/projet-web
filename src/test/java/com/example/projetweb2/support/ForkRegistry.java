package com.example.projetweb2.support;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;

/**
 * Registre des fourchettes tenu par le test, indépendant du code testé.
 *
 * <p>Un philosophe qui pense avoir obtenu ses fourchettes les « prend » ici avec un CAS.
 * Si le CAS échoue, c'est qu'un autre philosophe croit détenir la même fourchette :
 * l'exclusion mutuelle est violée. Le philosophe rend ses fourchettes ici AVANT de les
 * libérer dans le système testé, ce qui évite les faux positifs.
 */
public class ForkRegistry {

    private static final int FREE = -1;

    private final AtomicIntegerArray holders;
    private final AtomicInteger violations = new AtomicInteger();

    public ForkRegistry(int forks) {
        holders = new AtomicIntegerArray(forks);
        for (int i = 0; i < forks; i++) {
            holders.set(i, FREE);
        }
    }

    /** @return false si une des deux fourchettes est déjà tenue par un autre philosophe. */
    public boolean take(int philosopher, int left, int right) {
        boolean ok = holders.compareAndSet(left, FREE, philosopher);
        ok &= holders.compareAndSet(right, FREE, philosopher);
        if (!ok) {
            violations.incrementAndGet();
        }
        return ok;
    }

    public void release(int philosopher, int left, int right) {
        holders.compareAndSet(left, philosopher, FREE);
        holders.compareAndSet(right, philosopher, FREE);
    }

    public int violations() {
        return violations.get();
    }
}

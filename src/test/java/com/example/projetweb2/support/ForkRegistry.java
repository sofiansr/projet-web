package com.example.projetweb2.support;

import java.util.Collection;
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

    /** @return false si une des fourchettes est déjà tenue par un autre philosophe. */
    public boolean take(int philosopher, int... forks) {
        boolean ok = true;
        for (int fork : forks) {
            ok &= holders.compareAndSet(fork, FREE, philosopher);
        }
        if (!ok) {
            violations.incrementAndGet();
        }
        return ok;
    }

    public boolean take(int philosopher, Collection<Integer> forks) {
        return take(philosopher, toArray(forks));
    }

    public void release(int philosopher, int... forks) {
        for (int fork : forks) {
            holders.compareAndSet(fork, philosopher, FREE);
        }
    }

    public void release(int philosopher, Collection<Integer> forks) {
        release(philosopher, toArray(forks));
    }

    public int violations() {
        return violations.get();
    }

    private static int[] toArray(Collection<Integer> forks) {
        return forks.stream().mapToInt(Integer::intValue).toArray();
    }
}

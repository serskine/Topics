package util;

import java.util.Iterator;
import java.util.concurrent.ThreadLocalRandom;

/** Generates process-wide request IDs from a random seed and a monotonic counter. */
public class KeyGen implements Iterator<Long> {

    // A random seed keeps ids from different processes from colliding, which matters for duplicate detection.
    private static KeyGen INSTANCE = new KeyGen(ThreadLocalRandom.current().nextLong());
    private long current;

    /** Returns the next process-wide request ID. */
    public static long generate() {
        return INSTANCE.next();
    }

    /** Creates an ID sequence starting from the supplied seed. */
    public KeyGen(final long seed) {
        this.current = seed;
    }

    /** Always returns {@code true} because this sequence has no fixed end. */
    @Override
    public boolean hasNext() {
        return true;
    }

    /** Returns the next ID in this sequence. */
    @Override
    public synchronized Long next() {
        return current++;
    }
}

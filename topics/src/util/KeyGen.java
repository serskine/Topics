package util;

import java.util.Iterator;
import java.util.concurrent.ThreadLocalRandom;

public class KeyGen implements Iterator<Long> {

    // A random seed keeps ids from different processes from colliding, which matters for duplicate detection.
    private static KeyGen INSTANCE = new KeyGen(ThreadLocalRandom.current().nextLong());
    private long current;

    public static long generate() {
        return INSTANCE.next();
    }

    public KeyGen(final long seed) {
        this.current = seed;
    }

    @Override
    public boolean hasNext() {
        return true;
    }

    @Override
    public synchronized Long next() {
        return current++;
    }
}

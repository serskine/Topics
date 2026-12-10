package util;

import java.util.Iterator;

public class KeyGen implements Iterator<Long> {

    private static KeyGen INSTANCE = new KeyGen(System.currentTimeMillis());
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
    public Long next() {
        return current++;
    }
}

package util;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Remembers the most recent {@code capacity} ids so duplicates can be detected in bounded memory.
 * Older ids are forgotten, so a duplicate that arrives after {@code capacity} other ids is not caught.
 */
public class RecentIds {

    private final Map<Long, Boolean> ids;

    /** Creates a bounded ID history that retains at most {@code capacity} entries. */
    public RecentIds(final int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive: " + capacity);
        }
        this.ids = new LinkedHashMap<>() {
            /** Evicts the oldest ID after the configured capacity is exceeded. */
            @Override
            protected boolean removeEldestEntry(final Map.Entry<Long, Boolean> eldest) {
                return size() > capacity;
            }
        };
    }

    /** Records an ID and returns whether it was new to the retained history. */
    public synchronized boolean add(final long id) {
        return ids.put(id, Boolean.TRUE) == null;
    }
}

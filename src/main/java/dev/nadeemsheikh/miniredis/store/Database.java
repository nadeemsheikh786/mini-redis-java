package dev.nadeemsheikh.miniredis.store;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.LongSupplier;

/**
 * The key space. NOT thread safe: like Redis, the server runs one command at a time
 * (see {@link dev.nadeemsheikh.miniredis.command.CommandProcessor}).
 *
 * <p>Expiry works the Redis way, in two parts:
 * <ul>
 *   <li>lazy: every read checks the deadline of the key it touches;</li>
 *   <li>active: {@link #activeExpireCycle(int)} samples random keys with a TTL and deletes the
 *       expired ones, and repeats while more than 25% of the sample was expired.</li>
 * </ul>
 */
public final class Database {

    /** A value and its absolute deadline in epoch millis, or {@link #NO_EXPIRY}. */
    private record Entry(Object value, long expireAt) {}

    public static final long NO_EXPIRY = -1;

    private final Map<String, Entry> data = new HashMap<>();
    /** Keys that have a TTL. Kept apart so the active cycle samples only these. */
    private final List<String> volatileKeys = new ArrayList<>();
    private final Map<String, Integer> volatileIndex = new HashMap<>();
    private final LongSupplier clock;

    public Database(LongSupplier clock) {
        this.clock = clock;
    }

    public Database() {
        this(System::currentTimeMillis);
    }

    public long now() {
        return clock.getAsLong();
    }

    // ------------------------------------------------------------------ generic

    /** Value of a live key, or null. Deletes the key when it has expired (lazy expiry). */
    public Object get(String key) {
        Entry e = data.get(key);
        if (e == null) {
            return null;
        }
        if (e.expireAt != NO_EXPIRY && e.expireAt <= now()) {
            remove(key);
            return null;
        }
        return e.value;
    }

    public boolean exists(String key) {
        return get(key) != null;
    }

    /** Store a value and clear any TTL (SET semantics). */
    public void put(String key, Object value) {
        data.put(key, new Entry(value, NO_EXPIRY));
        untrack(key);
    }

    /** Replace a value and keep the current TTL (APPEND, INCR, LPUSH semantics). */
    public void replaceKeepTtl(String key, Object value) {
        Entry old = data.get(key);
        long expireAt = old == null ? NO_EXPIRY : old.expireAt;
        data.put(key, new Entry(value, expireAt));
    }

    public boolean remove(String key) {
        untrack(key);
        return data.remove(key) != null;
    }

    /** Set an absolute deadline. Returns false when the key does not exist. A past deadline deletes the key. */
    public boolean expireAt(String key, long epochMillis) {
        Object value = get(key);
        if (value == null) {
            return false;
        }
        if (epochMillis <= now()) {
            remove(key);
            return true;
        }
        data.put(key, new Entry(value, epochMillis));
        track(key);
        return true;
    }

    public boolean persist(String key) {
        Object value = get(key);
        Entry e = data.get(key);
        if (value == null || e.expireAt == NO_EXPIRY) {
            return false;
        }
        data.put(key, new Entry(value, NO_EXPIRY));
        untrack(key);
        return true;
    }

    /** Remaining TTL in ms: -2 when the key does not exist, -1 when it has no TTL. */
    public long pttl(String key) {
        if (get(key) == null) {
            return -2;
        }
        long expireAt = data.get(key).expireAt;
        return expireAt == NO_EXPIRY ? -1 : Math.max(0, expireAt - now());
    }

    /** Absolute deadline of a live key, or NO_EXPIRY. */
    public long expireAtOf(String key) {
        return get(key) == null ? NO_EXPIRY : data.get(key).expireAt;
    }

    public List<String> keys(String pattern) {
        List<String> result = new ArrayList<>();
        for (String key : new ArrayList<>(data.keySet())) {
            if (Glob.matches(pattern, key) && exists(key)) {
                result.add(key);
            }
        }
        return result;
    }

    /** Number of keys, including expired keys that were not collected yet (same as Redis DBSIZE). */
    public int size() {
        return data.size();
    }

    public void clear() {
        data.clear();
        volatileKeys.clear();
        volatileIndex.clear();
    }

    // ------------------------------------------------------------------ typed access

    /** Thrown when a command is used on a key that holds another type. */
    public static final class WrongTypeException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public WrongTypeException() {
            super("WRONGTYPE Operation against a key holding the wrong kind of value", null, false, false);
        }
    }

    public String getString(String key) {
        return cast(get(key), String.class);
    }

    @SuppressWarnings("unchecked")
    public ArrayDeque<String> getList(String key, boolean create) {
        ArrayDeque<String> list = cast(get(key), ArrayDeque.class);
        if (list == null && create) {
            list = new ArrayDeque<>();
            put(key, list);
        }
        return list;
    }

    @SuppressWarnings("unchecked")
    public LinkedHashMap<String, String> getHash(String key, boolean create) {
        LinkedHashMap<String, String> hash = cast(get(key), LinkedHashMap.class);
        if (hash == null && create) {
            hash = new LinkedHashMap<>();
            put(key, hash);
        }
        return hash;
    }

    /** Redis deletes a list or hash when its last element is removed. */
    public void deleteIfEmpty(String key) {
        Object value = get(key);
        if ((value instanceof ArrayDeque<?> l && l.isEmpty()) || (value instanceof Map<?, ?> m && m.isEmpty())) {
            remove(key);
        }
    }

    public String typeOf(String key) {
        Object value = get(key);
        if (value == null) {
            return "none";
        }
        if (value instanceof String) {
            return "string";
        }
        if (value instanceof ArrayDeque<?>) {
            return "list";
        }
        return "hash";
    }

    private static <T> T cast(Object value, Class<T> type) {
        if (value == null) {
            return null;
        }
        if (!type.isInstance(value)) {
            throw new WrongTypeException();
        }
        return type.cast(value);
    }

    // ------------------------------------------------------------------ active expiry

    /**
     * One run of the active expiry algorithm.
     *
     * @param sampleSize keys to test in each round (Redis uses 20)
     * @return number of keys deleted
     */
    public int activeExpireCycle(int sampleSize) {
        int deleted = 0;
        long now = now();
        while (!volatileKeys.isEmpty()) {
            int expiredInRound = 0;
            int tested = Math.min(sampleSize, volatileKeys.size());
            for (int i = 0; i < tested && !volatileKeys.isEmpty(); i++) {
                String key = volatileKeys.get(ThreadLocalRandom.current().nextInt(volatileKeys.size()));
                Entry e = data.get(key);
                if (e != null && e.expireAt != NO_EXPIRY && e.expireAt <= now) {
                    remove(key);
                    expiredInRound++;
                }
            }
            deleted += expiredInRound;
            if (expiredInRound * 4 <= tested) {
                break; // 25% or less was expired: stop, like Redis.
            }
        }
        return deleted;
    }

    int volatileCount() {
        return volatileKeys.size();
    }

    private void track(String key) {
        if (!volatileIndex.containsKey(key)) {
            volatileIndex.put(key, volatileKeys.size());
            volatileKeys.add(key);
        }
    }

    /** O(1) removal: move the last key into the hole. */
    private void untrack(String key) {
        Integer index = volatileIndex.remove(key);
        if (index == null) {
            return;
        }
        String last = volatileKeys.remove(volatileKeys.size() - 1);
        if (index < volatileKeys.size()) {
            volatileKeys.set(index, last);
            volatileIndex.put(last, index);
        }
    }

    /** Iterate all keys for tests and persistence. */
    Iterator<String> keyIterator() {
        return data.keySet().iterator();
    }
}

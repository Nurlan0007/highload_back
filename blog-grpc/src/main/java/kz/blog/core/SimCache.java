package kz.blog.core;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

/**
 * In-process stand-in for "Redis (cache-aside)" from the design:
 *  - TTL with +-10% jitter
 *  - single-flight on miss (only one loader per key, others wait) -> no cache stampede
 *  - explicit DEL for invalidation
 * Swap this class for a Jedis/Lettuce implementation to use a real Redis.
 */
public class SimCache {
    private record Entry(Object value, long expiresAtNanos) {}

    private final ConcurrentHashMap<String, Entry> map = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, CompletableFuture<Object>> inflight = new ConcurrentHashMap<>();
    public final LongAdder hits = new LongAdder();
    public final LongAdder misses = new LongAdder();

    @SuppressWarnings("unchecked")
    public <T> T getOrLoad(String key, long ttlMillis, Supplier<T> loader) {
        Entry e = map.get(key);
        if (e != null && e.expiresAtNanos() > System.nanoTime()) {
            hits.increment();
            return (T) e.value();
        }
        misses.increment();

        CompletableFuture<Object> mine = new CompletableFuture<>();
        CompletableFuture<Object> leader = inflight.putIfAbsent(key, mine);
        if (leader != null) {                       // somebody else is loading this key: wait for them
            try {
                return (T) leader.join();
            } catch (CompletionException ce) {
                if (ce.getCause() instanceof RuntimeException re) throw re;
                throw ce;
            }
        }
        try {
            T value = loader.get();
            long ttl = (long) (ttlMillis * (0.9 + 0.2 * ThreadLocalRandom.current().nextDouble()));
            map.put(key, new Entry(value, System.nanoTime() + ttl * 1_000_000L));
            mine.complete(value);
            return value;
        } catch (RuntimeException ex) {
            mine.completeExceptionally(ex);
            throw ex;
        } finally {
            inflight.remove(key);
        }
    }

    public void del(String... keys) {
        for (String k : keys) map.remove(k);
    }
}

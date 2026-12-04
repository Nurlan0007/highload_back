package kz.blog.scale.core;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;

/**
 * Cache-aside in Redis, storing the finished JSON response (a hit costs one GET and no serialisation).
 *
 *   get(key): Redis GET -> hit: return it
 *                       -> miss: load from PostgreSQL, SET with TTL, return it
 *
 * Three protections:
 *  1. Single-flight: when a hot key expires, 500 concurrent requests in one pod would all miss and all query
 *     the DB (cache stampede). Here only the first one loads; the others wait for its result.
 *  2. TTL jitter (+-10 %): keys cached at the same moment do not all expire at the same moment.
 *  3. Circuit breaker "redis": if Redis is down or slow (> 50 ms), stop calling it for 5 s and serve from the DB.
 *     The cache is an optimisation, so its failure must cost latency, never errors.
 *
 * Why one shared Redis and not a cache inside each pod: the HPA starts new pods exactly when load is high,
 * and a new pod with an empty local cache would send all its traffic to the DB at the worst moment.
 */
@Component
public class ResponseCache {
    private static final Logger log = LoggerFactory.getLogger(ResponseCache.class);

    private final StringRedisTemplate redis;
    private final CircuitBreaker cb;
    private final boolean enabled;
    private final ConcurrentHashMap<String, CompletableFuture<String>> inflight = new ConcurrentHashMap<>();
    private final Counter hit, miss, error, coalesced;

    public ResponseCache(StringRedisTemplate redis, CircuitBreakerRegistry cbs, BlogProperties props, MeterRegistry m) {
        this.redis = redis;
        this.cb = cbs.circuitBreaker("redis");
        this.enabled = props.cache().enabled();
        this.hit = m.counter("blog.cache", "result", "hit");
        this.miss = m.counter("blog.cache", "result", "miss");
        this.error = m.counter("blog.cache", "result", "error");          // Redis failed or breaker open -> DB
        this.coalesced = m.counter("blog.cache", "result", "coalesced");  // waited for another request's load
    }

    public String get(String key, Duration ttl, Supplier<String> loader) {
        if (!enabled) return loader.get();

        CompletableFuture<String> mine = new CompletableFuture<>();
        CompletableFuture<String> leader = inflight.putIfAbsent(key, mine);
        if (leader != null) {                       // someone in this pod is already fetching this key
            coalesced.increment();
            try {
                return leader.join();
            } catch (CompletionException e) {
                if (e.getCause() instanceof RuntimeException re) throw re;
                throw e;
            }
        }
        try {
            String value = fetch(key, ttl, loader);
            mine.complete(value);
            return value;
        } catch (Throwable t) {
            mine.completeExceptionally(t);
            throw t;
        } finally {
            inflight.remove(key, mine);
        }
    }

    private String fetch(String key, Duration ttl, Supplier<String> loader) {
        String cached = null;
        boolean redisOk = true;
        try {
            cached = cb.executeSupplier(() -> redis.opsForValue().get(key));
        } catch (Exception e) {                     // timeout, connection refused, or CallNotPermittedException
            redisOk = false;
            error.increment();
        }
        if (cached != null) {
            hit.increment();
            return cached;
        }
        if (redisOk) miss.increment();

        String value = loader.get();
        if (redisOk) {
            long ms = (long) (ttl.toMillis() * (0.9 + 0.2 * ThreadLocalRandom.current().nextDouble()));
            try {
                cb.executeRunnable(() -> redis.opsForValue().set(key, value, Duration.ofMillis(ms)));
            } catch (Exception e) {
                error.increment();
            }
        }
        return value;
    }

    /** Called by the cache invalidator (Kafka consumer). A failure only means the entry lives until its TTL. */
    public void evict(Collection<String> keys) {
        if (!enabled || keys.isEmpty()) return;
        try {
            cb.executeRunnable(() -> redis.delete(keys));
        } catch (Exception e) {
            log.warn("cache evict of {} keys failed ({}); they expire by TTL", keys.size(), e.toString());
        }
    }
}

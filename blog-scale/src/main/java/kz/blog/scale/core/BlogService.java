package kz.blog.scale.core;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadRegistry;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.ratelimiter.RateLimiter;
import io.github.resilience4j.ratelimiter.RateLimiterRegistry;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryRegistry;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientConnectionException;
import java.sql.SQLTransientException;
import java.util.concurrent.Callable;

/**
 * Validation + cache + resilience around the repository. Every DB call goes through, from outside in:
 *
 *   Retry  ->  CircuitBreaker  ->  Bulkhead  ->  JDBC (HikariCP pool)
 *
 *   Bulkhead       : at most N concurrent DB calls per pod (pool size + a short queue). Request N+1 is rejected
 *                    in 10 ms with 503 instead of waiting 1 s for a connection: under overload the service sheds
 *                    load and the requests it accepts stay fast (bounded p99), instead of all becoming slow.
 *   CircuitBreaker : if >= 50 % of the last 100 calls failed (or 80 % were slower than 1 s), the DB is treated
 *                    as down for 5 s: calls fail immediately (503) instead of piling up on a dead server.
 *   Retry          : 3 attempts, 20 ms -> 40 ms with +-50 % jitter, ONLY for transient errors (lost connection,
 *                    serialization failure, deadlock). Writes may be retried too, because they are
 *                    idempotent (the idempotency key makes a repeated CreatePost return the first result).
 *   RateLimiter    : writes per pod per second (429 above it), protects the single primary.
 *
 * Reads and writes have SEPARATE bulkheads and breakers, so a flood of reads cannot starve writes.
 */
@Service
public class BlogService {
    public static final int DEFAULT_LIMIT = 20;

    private final BlogRepository repo;
    private final ResponseCache cache;
    private final ObjectMapper json;
    private final BlogProperties.Cache ttl;
    private final Bulkhead readBh, writeBh;
    private final CircuitBreaker readCb, writeCb;
    private final Retry retry;
    private final RateLimiter writeLimiter;

    public BlogService(BlogRepository repo, ResponseCache cache, ObjectMapper json, BlogProperties props,
                       BulkheadRegistry bh, CircuitBreakerRegistry cb, RetryRegistry rr, RateLimiterRegistry rl) {
        this.repo = repo;
        this.cache = cache;
        this.json = json;
        this.ttl = props.cache();
        this.readBh = bh.bulkhead("db-read");
        this.writeBh = bh.bulkhead("db-write");
        this.readCb = cb.circuitBreaker("db-read");
        this.writeCb = cb.circuitBreaker("db-write");
        this.retry = rr.retry("db", rr.getConfiguration("db").map(base ->
                        io.github.resilience4j.retry.RetryConfig.from(base)
                                .retryOnException(BlogService::isTransient).build())
                .orElseThrow());
        this.writeLimiter = rl.rateLimiter("writes");
    }

    // ------------------------------------------------------------------ reads

    public String getPost(long id) {
        return cache.get("post:" + id, ttl.postTtl(), () -> toJson(read(() -> repo.getPost(id))));
    }

    /** Only the first page with the default size is cached: that is what almost every visitor opens. */
    public String listAuthorPosts(long authorId, int limit, String cursor) {
        checkLimit(limit);
        if (isFirstPage(limit, cursor))
            return cache.get("feed:" + authorId, ttl.feedTtl(), () -> toJson(read(() -> repo.listAuthorPosts(authorId, limit, null))));
        return toJson(read(() -> repo.listAuthorPosts(authorId, limit, cursor)));
    }

    public String listComments(long postId, int limit, String cursor) {
        checkLimit(limit);
        if (isFirstPage(limit, cursor))
            return cache.get("comments:" + postId, ttl.commentsTtl(), () -> toJson(read(() -> repo.listComments(postId, limit, null))));
        return toJson(read(() -> repo.listComments(postId, limit, cursor)));
    }

    public String listReplies(long commentId, int limit, String cursor) {
        checkLimit(limit);
        return toJson(read(() -> repo.listReplies(commentId, limit, cursor)));
    }

    // ------------------------------------------------------------------ writes

    public BlogRepository.Created createPost(String idemKey, long authorId, String title, String body) {
        requireKey(idemKey);
        if (title == null || title.isBlank() || title.length() > 200) throw new BlogError.Invalid("title must be 1..200 characters");
        if (body == null || body.length() > 100_000) throw new BlogError.Invalid("body must be at most 100000 characters");
        byte[] hash = sha256("post", authorId, title, body);
        return write(() -> repo.createPost(idemKey, hash, authorId, title, body));
    }

    public BlogRepository.Created addComment(String idemKey, long postId, long userId, String text, Long parentId) {
        requireKey(idemKey);
        if (text == null || text.isBlank() || text.length() > 10_000) throw new BlogError.Invalid("text must be 1..10000 characters");
        byte[] hash = sha256("comment", postId, userId, text, parentId);
        return write(() -> repo.addComment(idemKey, hash, postId, userId, text, parentId));
    }

    // ------------------------------------------------------------------ resilience plumbing

    /** Each decorate* wraps the previous one, so the LAST one is the OUTERMOST: Retry(CircuitBreaker(Bulkhead(call))). */
    private <T> T read(Callable<T> call) {
        Callable<T> c = Bulkhead.decorateCallable(readBh, call);
        c = CircuitBreaker.decorateCallable(readCb, c);
        c = Retry.decorateCallable(retry, c);
        return run(c);
    }

    /** RateLimiter(Retry(CircuitBreaker(Bulkhead(call)))): a retried write still uses only one rate-limit permit. */
    private <T> T write(Callable<T> call) {
        Callable<T> c = Bulkhead.decorateCallable(writeBh, call);
        c = CircuitBreaker.decorateCallable(writeCb, c);
        c = Retry.decorateCallable(retry, c);
        c = RateLimiter.decorateCallable(writeLimiter, c);
        return run(c);
    }

    private static <T> T run(Callable<T> decorated) {
        try {
            return decorated.call();
        } catch (RuntimeException e) {
            throw e;                                  // BlogError, CallNotPermitted, BulkheadFull, RequestNotPermitted
        } catch (SQLException e) {
            throw new DbUnavailable(e);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * What is worth retrying: the next attempt may succeed. A syntax error or "not found" never will.
     * "No free connection in the pool within 1 s" is NOT retried: it means the pod is overloaded, and
     * retrying would add even more load exactly when there is too much (retry storm).
     */
    static boolean isTransient(Throwable t) {
        if (t instanceof SQLTransientConnectionException) return false;                                // pool exhausted
        if (t instanceof SQLTransientException || t instanceof SQLRecoverableException) return true;
        if (t instanceof SQLException se && se.getSQLState() != null) {
            String s = se.getSQLState();
            return s.startsWith("08")                // connection exception
                    || s.equals("40001")             // serialization_failure
                    || s.equals("40P01")             // deadlock_detected
                    || s.equals("57P01");            // admin_shutdown (server restarting)
        }
        return false;
    }

    /** The DB answered with an error we do not handle, or is unreachable after retries -> 503. */
    public static final class DbUnavailable extends RuntimeException {
        DbUnavailable(SQLException e) { super(e.getMessage(), e); }
    }

    // ------------------------------------------------------------------ helpers

    private String toJson(Object o) {
        try {
            return json.writeValueAsString(o);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private static boolean isFirstPage(int limit, String cursor) {
        return (cursor == null || cursor.isEmpty()) && limit == DEFAULT_LIMIT;
    }

    private static void checkLimit(int limit) {
        if (limit < 1 || limit > 100) throw new BlogError.Invalid("limit must be 1..100");
    }

    private static void requireKey(String key) {
        if (key == null || key.isBlank() || key.length() > 100) throw new BlogError.Invalid("Idempotency-Key header (1..100 chars) is required");
    }

    private static byte[] sha256(Object... parts) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            for (Object p : parts) {
                md.update(String.valueOf(p).getBytes(StandardCharsets.UTF_8));
                md.update((byte) 0);                  // separator: ("ab","c") and ("a","bc") hash differently
            }
            return md.digest();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}

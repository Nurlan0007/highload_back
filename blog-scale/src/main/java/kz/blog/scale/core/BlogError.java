package kz.blog.scale.core;

/**
 * Business answers (404 / 400 / 409). They are NOT infrastructure failures: the circuit breakers ignore them
 * (resilience4j "ignore-exceptions") and the retry never repeats them.
 */
public abstract class BlogError extends RuntimeException {
    protected BlogError(String message) { super(message); }

    public static final class NotFound extends BlogError { public NotFound(String m) { super(m); } }
    public static final class Invalid  extends BlogError { public Invalid(String m)  { super(m); } }
    public static final class Conflict extends BlogError { public Conflict(String m) { super(m); } }
}

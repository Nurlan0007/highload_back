package kz.blog.scale.api;

import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.ratelimiter.RequestNotPermitted;
import kz.blog.scale.core.BlogError;
import kz.blog.scale.core.BlogService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

/**
 * Exceptions -> HTTP status. The resilience outcomes get distinct codes so a client (and the load test) can tell
 * them apart:
 *   429 Too Many Requests   rate limiter: slow down           (Retry-After: 1)
 *   503 Service Unavailable bulkhead full / breaker open / DB down: try again later (Retry-After: 1)
 */
@RestControllerAdvice
public class ErrorHandler {
    private static final Logger log = LoggerFactory.getLogger(ErrorHandler.class);

    public record ErrorBody(String error, String message) {}

    @ExceptionHandler(BlogError.NotFound.class)
    ResponseEntity<ErrorBody> notFound(BlogError e) { return body(HttpStatus.NOT_FOUND, "not_found", e.getMessage()); }

    @ExceptionHandler(BlogError.Invalid.class)
    ResponseEntity<ErrorBody> invalid(BlogError e) { return body(HttpStatus.BAD_REQUEST, "invalid_argument", e.getMessage()); }

    @ExceptionHandler({HttpMessageNotReadableException.class, MethodArgumentTypeMismatchException.class})
    ResponseEntity<ErrorBody> unreadable(Exception e) { return body(HttpStatus.BAD_REQUEST, "invalid_argument", "malformed request"); }

    @ExceptionHandler(BlogError.Conflict.class)
    ResponseEntity<ErrorBody> conflict(BlogError e) { return body(HttpStatus.CONFLICT, "conflict", e.getMessage()); }

    @ExceptionHandler(RequestNotPermitted.class)
    ResponseEntity<ErrorBody> rateLimited(RequestNotPermitted e) {
        return retryLater(HttpStatus.TOO_MANY_REQUESTS, "rate_limited", "too many writes, retry later");
    }

    @ExceptionHandler(BulkheadFullException.class)
    ResponseEntity<ErrorBody> bulkhead(BulkheadFullException e) {
        return retryLater(HttpStatus.SERVICE_UNAVAILABLE, "overloaded", "too many concurrent database calls");
    }

    @ExceptionHandler(CallNotPermittedException.class)
    ResponseEntity<ErrorBody> breakerOpen(CallNotPermittedException e) {
        return retryLater(HttpStatus.SERVICE_UNAVAILABLE, "circuit_open", e.getMessage());
    }

    @ExceptionHandler(BlogService.DbUnavailable.class)
    ResponseEntity<ErrorBody> db(BlogService.DbUnavailable e) {
        log.warn("database error: {}", e.getMessage());
        return retryLater(HttpStatus.SERVICE_UNAVAILABLE, "unavailable", "database unavailable");
    }

    private static ResponseEntity<ErrorBody> body(HttpStatus s, String code, String msg) {
        return ResponseEntity.status(s).body(new ErrorBody(code, msg));
    }

    private static ResponseEntity<ErrorBody> retryLater(HttpStatus s, String code, String msg) {
        return ResponseEntity.status(s).header("Retry-After", "1").body(new ErrorBody(code, msg));
    }
}

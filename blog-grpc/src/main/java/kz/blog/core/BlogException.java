package kz.blog.core;

/** Business errors, independent of the transport (mapped to gRPC status / HTTP code by each adapter). */
public class BlogException extends RuntimeException {
    public enum Kind { INVALID, NOT_FOUND, CONFLICT }

    public final Kind kind;

    public BlogException(Kind kind, String message) {
        super(message);
        this.kind = kind;
    }
}

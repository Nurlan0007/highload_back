package kz.blog.core;

import kz.blog.core.BlogException.Kind;
import kz.blog.core.Models.*;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * The use cases from the design (publish / read / feed / comment) with cache-aside.
 * BOTH the gRPC server and the REST baseline call exactly this class,
 * so the benchmark compares protocols, not business logic.
 */
public class BlogLogic {
    public static final int DEFAULT_LIMIT = 20;
    public static final int MAX_LIMIT = 100;

    private final BlogStore store;
    private final SimCache cache;

    public BlogLogic(BlogStore store, SimCache cache) {
        this.store = store;
        this.cache = cache;
    }

    public SimCache cache() { return cache; }

    // ------------------------------------------------------------ publish flow
    public Created createPost(String idemKey, long authorId, String title, String body) {
        requireKey(idemKey);
        title = sanitize(require(title, "title", 200));
        body = sanitize(require(body, "body", 100_000));
        String hash = sha256(authorId + "\u0000" + title + "\u0000" + body);

        Created c = store.createPost("CreatePost:" + idemKey, hash, authorId, title, body);
        cache.del("feed:" + authorId + ":p1");                       // DEL feed:{author}:p1
        return c;
    }

    // --------------------------------------------------------------- read post
    public PostView getPost(long postId) {
        return cache.getOrLoad("post:" + postId, 10 * 60_000L, () -> store.getPost(postId));   // TTL 10 min
    }

    // -------------------------------------------------------------- author feed
    public Page<PostView> listAuthorPosts(long authorId, int limit, String cursor) {
        limit = normalize(limit);
        if (isFirstPage(cursor) && limit == DEFAULT_LIMIT) {          // only page 1 is cached
            return cache.getOrLoad("feed:" + authorId + ":p1", 60_000L,        // TTL 60 s
                    () -> store.listAuthorPosts(authorId, DEFAULT_LIMIT, ""));
        }
        return store.listAuthorPosts(authorId, limit, cursor);       // deeper pages -> replica directly
    }

    // --------------------------------------------------------------- add comment
    public Created addComment(String idemKey, long postId, long userId, String text, long parentId) {
        requireKey(idemKey);
        text = sanitize(require(text, "text", 5_000));
        if (parentId < 0) throw new BlogException(Kind.INVALID, "parent_id must be >= 0");
        String hash = sha256(postId + "\u0000" + userId + "\u0000" + parentId + "\u0000" + text);

        Created c = store.addComment("AddComment:" + idemKey, hash, postId, userId, text, parentId);
        // DEL comments:{post}:p1 (as in the design). Also DEL post:{id} so comment_count is fresh.
        cache.del("comments:" + postId + ":p1", "post:" + postId);
        return c;
    }

    public Page<CommentView> listComments(long postId, int limit, String cursor) {
        limit = normalize(limit);
        if (isFirstPage(cursor) && limit == DEFAULT_LIMIT) {
            return cache.getOrLoad("comments:" + postId + ":p1", 30_000L,      // TTL 30 s
                    () -> store.listComments(postId, DEFAULT_LIMIT, ""));
        }
        return store.listComments(postId, limit, cursor);
    }

    public Page<CommentView> listReplies(long commentId, int limit, String cursor) {
        return store.listReplies(commentId, normalize(limit), cursor);
    }

    // ----------------------------------------------------------------- helpers
    private static boolean isFirstPage(String cursor) { return cursor == null || cursor.isEmpty(); }

    private static int normalize(int limit) {
        if (limit <= 0) return DEFAULT_LIMIT;
        return Math.min(limit, MAX_LIMIT);
    }

    private static void requireKey(String k) {
        if (k == null || k.isBlank() || k.length() > 100)
            throw new BlogException(Kind.INVALID, "idempotency_key is required (1..100 chars)");
    }

    private static String require(String v, String field, int max) {
        if (v == null || v.isBlank()) throw new BlogException(Kind.INVALID, field + " must not be empty");
        v = v.strip();
        if (v.length() > max) throw new BlogException(Kind.INVALID, field + " is too long (max " + max + ")");
        return v;
    }

    /** minimal XSS protection: neutralize HTML */
    private static String sanitize(String s) {
        return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;");
    }

    private static String sha256(String s) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}

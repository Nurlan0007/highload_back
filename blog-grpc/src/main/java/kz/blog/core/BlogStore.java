package kz.blog.core;

import kz.blog.core.BlogException.Kind;
import kz.blog.core.Models.*;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;

/**
 * In-memory stand-in for "PostgreSQL primary + read replicas" from the design.
 * It keeps the same tables and the same access paths:
 *   post(author_id, published_at DESC, post_id DESC)   -> byAuthor index
 *   comment(post_id, created_at, comment_id)           -> topLevel index
 *   comment(parent_id, created_at)                     -> replies index
 *   idempotency_key(key PRIMARY KEY, request_hash, result)
 * All writes run inside synchronized(tx) = "one transaction on the primary".
 * Validation happens before any mutation, so a failed write never leaves partial state.
 *
 * -Ddb.delay.ms=N simulates N ms of database latency per call (default 0).
 */
public class BlogStore {
    private record Key(long ts, long id) implements Comparable<Key> {
        @Override public int compareTo(Key o) {
            int c = Long.compare(ts, o.ts);
            return c != 0 ? c : Long.compare(id, o.id);
        }
    }

    private record Idem(String requestHash, long resultId) {}

    private static final class Post {
        final long id, authorId, publishedAt;
        final String title, body;
        final AtomicInteger commentCount = new AtomicInteger();
        Post(long id, long authorId, String title, String body, long publishedAt) {
            this.id = id; this.authorId = authorId; this.title = title; this.body = body; this.publishedAt = publishedAt;
        }
    }

    private record Cmt(long id, long postId, long userId, long parentId, String body, long createdAt) {}

    private static final long DB_DELAY_MS = Long.getLong("db.delay.ms", 0L);

    private final Object tx = new Object();
    private final Map<Long, String> users = new ConcurrentHashMap<>();
    private final Map<Long, Post> posts = new ConcurrentHashMap<>();
    private final Map<Long, Cmt> comments = new ConcurrentHashMap<>();
    private final Map<Long, ConcurrentSkipListSet<Key>> byAuthor = new ConcurrentHashMap<>();
    private final Map<Long, ConcurrentSkipListSet<Key>> topLevel = new ConcurrentHashMap<>();
    private final Map<Long, ConcurrentSkipListSet<Key>> replies = new ConcurrentHashMap<>();
    private final Map<String, Idem> idem = new ConcurrentHashMap<>();
    private final AtomicLong lastId = new AtomicLong();

    /** how many times a stored result was returned instead of executing the write again */
    public final LongAdder replayCount = new LongAdder();

    // ---------------------------------------------------------------- writes

    public void addUser(long id, String name) { users.put(id, name); }

    public Created createPost(String idemKey, String requestHash, long authorId, String title, String body) {
        simDelay();
        synchronized (tx) {
            Idem prev = idem.get(idemKey);
            if (prev != null) return replay(prev, requestHash);

            if (!users.containsKey(authorId)) throw new BlogException(Kind.NOT_FOUND, "author " + authorId + " not found");
            long id = nextId();
            long now = System.currentTimeMillis();
            posts.put(id, new Post(id, authorId, title, body, now));
            byAuthor.computeIfAbsent(authorId, k -> new ConcurrentSkipListSet<>()).add(new Key(now, id));
            idem.put(idemKey, new Idem(requestHash, id));
            return new Created(id, false);
        }
    }

    /** INSERT comment + UPDATE post.comment_count + INSERT idempotency record: one transaction. */
    public Created addComment(String idemKey, String requestHash, long postId, long userId, String text, long parentId) {
        simDelay();
        synchronized (tx) {
            Idem prev = idem.get(idemKey);
            if (prev != null) return replay(prev, requestHash);

            Post post = posts.get(postId);
            if (post == null) throw new BlogException(Kind.NOT_FOUND, "post " + postId + " not found");
            if (!users.containsKey(userId)) throw new BlogException(Kind.NOT_FOUND, "user " + userId + " not found");
            if (parentId != 0) {
                Cmt parent = comments.get(parentId);
                if (parent == null) throw new BlogException(Kind.NOT_FOUND, "parent comment " + parentId + " not found");
                if (parent.postId() != postId) throw new BlogException(Kind.INVALID, "parent comment belongs to another post");
            }

            long id = nextId();
            long now = System.currentTimeMillis();
            comments.put(id, new Cmt(id, postId, userId, parentId, text, now));
            Map<Long, ConcurrentSkipListSet<Key>> index = parentId == 0 ? topLevel : replies;
            long indexKey = parentId == 0 ? postId : parentId;
            index.computeIfAbsent(indexKey, k -> new ConcurrentSkipListSet<>()).add(new Key(now, id));
            post.commentCount.incrementAndGet();
            idem.put(idemKey, new Idem(requestHash, id));
            return new Created(id, false);
        }
    }

    private Created replay(Idem prev, String requestHash) {
        if (!prev.requestHash().equals(requestHash))
            throw new BlogException(Kind.CONFLICT, "idempotency key was already used with a different request");
        replayCount.increment();
        return new Created(prev.resultId(), true);
    }

    // ----------------------------------------------------------------- reads

    public PostView getPost(long id) {
        simDelay();
        Post p = posts.get(id);
        if (p == null) throw new BlogException(Kind.NOT_FOUND, "post " + id + " not found");
        return view(p, true);
    }

    /** Keyset pagination: newest first, cursor = (published_at, post_id) of the last item. */
    public Page<PostView> listAuthorPosts(long authorId, int limit, String cursor) {
        simDelay();
        if (!users.containsKey(authorId)) throw new BlogException(Kind.NOT_FOUND, "author " + authorId + " not found");
        ConcurrentSkipListSet<Key> set = byAuthor.get(authorId);
        if (set == null) return new Page<>(List.of(), "");
        NavigableSet<Key> ordered = isBlank(cursor)
                ? set.descendingSet()
                : set.headSet(decode(cursor), false).descendingSet();
        return page(ordered, limit, k -> view(posts.get(k.id()), false));   // feed = summaries, no body
    }

    /** Top-level comments of a post, oldest first. */
    public Page<CommentView> listComments(long postId, int limit, String cursor) {
        simDelay();
        if (!posts.containsKey(postId)) throw new BlogException(Kind.NOT_FOUND, "post " + postId + " not found");
        return commentPage(topLevel.get(postId), limit, cursor);
    }

    public Page<CommentView> listReplies(long commentId, int limit, String cursor) {
        simDelay();
        if (!comments.containsKey(commentId)) throw new BlogException(Kind.NOT_FOUND, "comment " + commentId + " not found");
        return commentPage(replies.get(commentId), limit, cursor);
    }

    public int postTotal() { return posts.size(); }
    public int commentTotal() { return comments.size(); }

    // --------------------------------------------------------------- helpers

    private Page<CommentView> commentPage(ConcurrentSkipListSet<Key> set, int limit, String cursor) {
        if (set == null) return new Page<>(List.of(), "");
        NavigableSet<Key> ordered = isBlank(cursor) ? set : set.tailSet(decode(cursor), false);
        return page(ordered, limit, k -> {
            Cmt c = comments.get(k.id());
            return new CommentView(c.id(), c.postId(), c.userId(), c.parentId(), c.body(), c.createdAt());
        });
    }

    /** Walk the index range; stop after `limit` items; having one more item means a next page exists. */
    private static <T> Page<T> page(NavigableSet<Key> ordered, int limit, Function<Key, T> mapper) {
        List<T> items = new ArrayList<>(limit);
        Key last = null;
        boolean more = false;
        for (Key k : ordered) {
            if (items.size() == limit) { more = true; break; }
            items.add(mapper.apply(k));
            last = k;
        }
        return new Page<>(items, more ? encode(last) : "");
    }

    private PostView view(Post p, boolean withBody) {
        return new PostView(p.id, p.authorId, users.getOrDefault(p.authorId, "?"), p.title,
                withBody ? p.body : "", p.publishedAt, p.commentCount.get());
    }

    /** Time-ordered 64-bit id (millis << 12 | sequence), strictly increasing. Stays below 2^53 until year ~2150. */
    private long nextId() {
        return lastId.updateAndGet(prev -> Math.max(prev + 1, System.currentTimeMillis() << 12));
    }

    private static String encode(Key k) {
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString((k.ts() + ":" + k.id()).getBytes(StandardCharsets.UTF_8));
    }

    private static Key decode(String cursor) {
        try {
            String[] p = new String(Base64.getUrlDecoder().decode(cursor), StandardCharsets.UTF_8).split(":");
            return new Key(Long.parseLong(p[0]), Long.parseLong(p[1]));
        } catch (RuntimeException e) {
            throw new BlogException(Kind.INVALID, "invalid cursor");
        }
    }

    private static boolean isBlank(String s) { return s == null || s.isEmpty(); }

    private static void simDelay() {
        if (DB_DELAY_MS > 0) {
            try { Thread.sleep(DB_DELAY_MS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
    }
}

package kz.blog.db;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * JDBC version of the SIS #2 BlogStore: same six operations, same rules.
 *
 * Pagination has two modes so the benchmark can compare them:
 *   OFFSET : "... ORDER BY ... LIMIT 20 OFFSET n"   the DB must produce and throw away n rows first
 *   KEYSET : "... AND (sort columns) < (last seen values) ORDER BY ... LIMIT 20"   jumps to the position in the index
 * The cursor returned to the client is opaque: "o:<offset>" or "k:<epoch micros>:<id>".
 */
public final class BlogRepository {
    public enum Paging { OFFSET, KEYSET }

    public record PostView(long id, long authorId, String author, String title, String body,
                           OffsetDateTime publishedAt, int commentCount) {}
    public record CommentView(long id, long postId, long userId, Long parentId, String body, OffsetDateTime createdAt) {}
    public record Page<T>(List<T> items, String nextCursor) {}
    public record Created(long id, boolean replayed) {}

    public static final class NotFound extends RuntimeException { NotFound(String m) { super(m); } }
    public static final class Invalid extends RuntimeException { Invalid(String m) { super(m); } }
    public static final class Conflict extends RuntimeException { Conflict(String m) { super(m); } }

    // ------------------------------------------------------------------ SQL (sql/explain.sql uses the same text)

    static final String GET_POST =
            "SELECT p.post_id, p.author_id, u.name, p.title, p.body, p.published_at, p.comment_count " +
            "FROM post p JOIN blog_user u ON u.user_id = p.author_id WHERE p.post_id = ?";

    private static final String FEED_COLS =
            "SELECT p.post_id, p.author_id, u.name, p.title, p.published_at, p.comment_count " +
            "FROM post p JOIN blog_user u ON u.user_id = p.author_id WHERE p.author_id = ? ";
    private static final String FEED_ORDER = "ORDER BY p.published_at DESC, p.post_id DESC LIMIT ?";
    static final String FEED_FIRST  = FEED_COLS + FEED_ORDER;
    static final String FEED_OFFSET = FEED_COLS + FEED_ORDER + " OFFSET ?";
    static final String FEED_KEYSET = FEED_COLS + "AND (p.published_at, p.post_id) < (?, ?) " + FEED_ORDER;

    private static final String CMT_COLS = "SELECT comment_id, post_id, user_id, parent_id, body, created_at FROM comment ";
    private static final String CMT_ORDER = "ORDER BY created_at, comment_id LIMIT ?";
    static final String COMMENTS_FIRST  = CMT_COLS + "WHERE post_id = ? AND parent_id IS NULL " + CMT_ORDER;
    static final String COMMENTS_OFFSET = COMMENTS_FIRST + " OFFSET ?";
    static final String COMMENTS_KEYSET = CMT_COLS + "WHERE post_id = ? AND parent_id IS NULL AND (created_at, comment_id) > (?, ?) " + CMT_ORDER;
    static final String REPLIES_FIRST   = CMT_COLS + "WHERE parent_id = ? " + CMT_ORDER;
    static final String REPLIES_OFFSET  = REPLIES_FIRST + " OFFSET ?";
    static final String REPLIES_KEYSET  = CMT_COLS + "WHERE parent_id = ? AND (created_at, comment_id) > (?, ?) " + CMT_ORDER;

    static final String CLAIM_KEY =
            "INSERT INTO idempotency_key (key, request_hash, result_id) VALUES (?, ?, ?) ON CONFLICT (key) DO NOTHING";
    static final String READ_KEY = "SELECT request_hash, result_id FROM idempotency_key WHERE key = ?";
    static final String INSERT_POST =
            "INSERT INTO post (post_id, author_id, title, body, published_at) VALUES (?, ?, ?, ?, now())";
    static final String BUMP_COUNT = "UPDATE post SET comment_count = comment_count + 1 WHERE post_id = ?";
    static final String PARENT_POST = "SELECT post_id FROM comment WHERE comment_id = ?";
    static final String INSERT_COMMENT =
            "INSERT INTO comment (comment_id, post_id, user_id, parent_id, body, created_at) VALUES (?, ?, ?, ?, ?, now())";

    private final Db db;
    private final Paging paging;
    private final Ids ids = new Ids();

    public BlogRepository(Db db, Paging paging) {
        this.db = db;
        this.paging = paging;
    }

    public Paging paging() { return paging; }

    // ------------------------------------------------------------------ reads

    public PostView getPost(long postId) throws SQLException {
        try (Connection c = db.read(); PreparedStatement ps = c.prepareStatement(GET_POST)) {
            ps.setLong(1, postId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) throw new NotFound("post " + postId + " not found");
                return new PostView(rs.getLong(1), rs.getLong(2), rs.getString(3), rs.getString(4), rs.getString(5),
                        rs.getObject(6, OffsetDateTime.class), rs.getInt(7));
            }
        }
    }

    /** Author feed, newest first, summaries only (no body). */
    public Page<PostView> listAuthorPosts(long authorId, int limit, String cursor) throws SQLException {
        try (Connection c = db.read()) {
            PreparedStatement ps = prepare(c, cursor, FEED_FIRST, FEED_OFFSET, FEED_KEYSET, authorId, limit);
            List<PostView> items = new ArrayList<>(limit + 1);
            try (ps; ResultSet rs = ps.executeQuery()) {
                while (rs.next())
                    items.add(new PostView(rs.getLong(1), rs.getLong(2), rs.getString(3), rs.getString(4), null,
                            rs.getObject(5, OffsetDateTime.class), rs.getInt(6)));
            }
            return page(items, limit, cursor, p -> keyCursor(p.publishedAt(), p.id()));
        }
    }

    /** Top-level comments of a post, oldest first. */
    public Page<CommentView> listComments(long postId, int limit, String cursor) throws SQLException {
        return comments(COMMENTS_FIRST, COMMENTS_OFFSET, COMMENTS_KEYSET, postId, limit, cursor);
    }

    public Page<CommentView> listReplies(long commentId, int limit, String cursor) throws SQLException {
        return comments(REPLIES_FIRST, REPLIES_OFFSET, REPLIES_KEYSET, commentId, limit, cursor);
    }

    private Page<CommentView> comments(String first, String offset, String keyset, long key, int limit, String cursor)
            throws SQLException {
        try (Connection c = db.read()) {
            PreparedStatement ps = prepare(c, cursor, first, offset, keyset, key, limit);
            List<CommentView> items = new ArrayList<>(limit + 1);
            try (ps; ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    long parent = rs.getLong(4);
                    items.add(new CommentView(rs.getLong(1), rs.getLong(2), rs.getLong(3), rs.wasNull() ? null : parent,
                            rs.getString(5), rs.getObject(6, OffsetDateTime.class)));
                }
            }
            return page(items, limit, cursor, cv -> keyCursor(cv.createdAt(), cv.id()));
        }
    }

    /** Asks for limit+1 rows: if the extra row exists there is a next page (no COUNT(*) needed). */
    private PreparedStatement prepare(Connection c, String cursor, String first, String offset, String keyset,
                                      long key, int limit) throws SQLException {
        PreparedStatement ps;
        if (cursor == null || cursor.isEmpty()) {
            ps = c.prepareStatement(first);
            ps.setLong(1, key);
            ps.setInt(2, limit + 1);
        } else if (cursor.startsWith("o:")) {
            if (paging != Paging.OFFSET) throw new Invalid("offset cursor in keyset mode");
            ps = c.prepareStatement(offset);
            ps.setLong(1, key);
            ps.setInt(2, limit + 1);
            ps.setInt(3, Integer.parseInt(cursor.substring(2)));
        } else if (cursor.startsWith("k:")) {
            if (paging != Paging.KEYSET) throw new Invalid("keyset cursor in offset mode");
            String[] p = cursor.split(":");
            ps = c.prepareStatement(keyset);
            ps.setLong(1, key);
            ps.setObject(2, fromMicros(Long.parseLong(p[1])));
            ps.setLong(3, Long.parseLong(p[2]));
            ps.setInt(4, limit + 1);
        } else {
            throw new Invalid("bad cursor");
        }
        return ps;
    }

    private <T> Page<T> page(List<T> items, int limit, String cursor, java.util.function.Function<T, String> key) {
        if (items.size() <= limit) return new Page<>(items, "");
        List<T> pageItems = items.subList(0, limit);
        String next;
        if (paging == Paging.OFFSET) {
            int offset = (cursor == null || cursor.isEmpty()) ? 0 : Integer.parseInt(cursor.substring(2));
            next = "o:" + (offset + limit);
        } else {
            next = key.apply(pageItems.get(limit - 1));
        }
        return new Page<>(pageItems, next);
    }

    static String keyCursor(OffsetDateTime ts, long id) {
        Instant i = ts.toInstant();
        return "k:" + (i.getEpochSecond() * 1_000_000L + i.getNano() / 1_000) + ":" + id;
    }

    static OffsetDateTime fromMicros(long micros) {
        return OffsetDateTime.ofInstant(Instant.EPOCH.plus(micros, ChronoUnit.MICROS), ZoneOffset.UTC);
    }

    // ------------------------------------------------------------------ writes (always on the primary)

    /** INSERT idempotency key + INSERT post in ONE transaction: either both exist or neither does. */
    public Created createPost(String idemKey, byte[] requestHash, long authorId, String title, String body)
            throws SQLException {
        try (Connection c = db.write()) {
            c.setAutoCommit(false);
            try {
                long id = ids.next();
                Created replay = claim(c, "post:" + idemKey, requestHash, id);
                if (replay != null) { c.commit(); return replay; }
                try (PreparedStatement ps = c.prepareStatement(INSERT_POST)) {
                    ps.setLong(1, id);
                    ps.setLong(2, authorId);
                    ps.setString(3, title);
                    ps.setString(4, body);
                    ps.executeUpdate();
                }
                c.commit();
                return new Created(id, false);
            } catch (SQLException | RuntimeException e) {
                c.rollback();
                throw translate(e, "author " + authorId + " not found");
            }
        }
    }

    /** INSERT idempotency key + UPDATE post.comment_count + INSERT comment in ONE transaction. */
    public Created addComment(String idemKey, byte[] requestHash, long postId, long userId, String text, Long parentId)
            throws SQLException {
        try (Connection c = db.write()) {
            c.setAutoCommit(false);
            try {
                long id = ids.next();
                Created replay = claim(c, "comment:" + idemKey, requestHash, id);
                if (replay != null) { c.commit(); return replay; }

                // the UPDATE also proves the post exists and row-locks it until commit
                try (PreparedStatement ps = c.prepareStatement(BUMP_COUNT)) {
                    ps.setLong(1, postId);
                    if (ps.executeUpdate() == 0) throw new NotFound("post " + postId + " not found");
                }
                if (parentId != null) {
                    try (PreparedStatement ps = c.prepareStatement(PARENT_POST)) {
                        ps.setLong(1, parentId);
                        try (ResultSet rs = ps.executeQuery()) {
                            if (!rs.next()) throw new NotFound("parent comment " + parentId + " not found");
                            if (rs.getLong(1) != postId) throw new Invalid("parent comment belongs to another post");
                        }
                    }
                }
                try (PreparedStatement ps = c.prepareStatement(INSERT_COMMENT)) {
                    ps.setLong(1, id);
                    ps.setLong(2, postId);
                    ps.setLong(3, userId);
                    if (parentId == null) ps.setNull(4, Types.BIGINT); else ps.setLong(4, parentId);
                    ps.setString(5, text);
                    ps.executeUpdate();
                }
                c.commit();
                return new Created(id, false);
            } catch (SQLException | RuntimeException e) {
                c.rollback();
                throw translate(e, "user " + userId + " not found");
            }
        }
    }

    /**
     * Idempotency: the first request with a key inserts it; ON CONFLICT DO NOTHING makes a concurrent duplicate
     * WAIT for the first transaction and then insert nothing. Returns null if this request owns the key,
     * otherwise the stored result (replay) or a Conflict if the same key came with a different body.
     */
    private Created claim(Connection c, String key, byte[] hash, long id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(CLAIM_KEY)) {
            ps.setString(1, key);
            ps.setBytes(2, hash);
            ps.setLong(3, id);
            if (ps.executeUpdate() == 1) return null;
        }
        try (PreparedStatement ps = c.prepareStatement(READ_KEY)) {
            ps.setString(1, key);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                if (!Arrays.equals(rs.getBytes(1), hash))
                    throw new Conflict("idempotency key was already used with a different request");
                return new Created(rs.getLong(2), true);
            }
        }
    }

    private static RuntimeException translate(Exception e, String fkMessage) throws SQLException {
        if (e instanceof RuntimeException re) return re;
        SQLException se = (SQLException) e;
        if ("23503".equals(se.getSQLState())) return new NotFound(fkMessage);   // foreign_key_violation
        throw se;
    }

    /** Time-ordered 64-bit ids: epoch_millis << 12 | sequence (up to 4096 ids per millisecond), as in SIS #2. */
    static final class Ids {
        private long last;
        synchronized long next() {
            long candidate = System.currentTimeMillis() << 12;
            last = Math.max(last + 1, candidate);
            return last;
        }
    }
}

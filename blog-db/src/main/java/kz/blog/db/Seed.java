package kz.blog.db;

/**
 * The same formulas as sql/02_seed.sql, so the benchmark can pick valid ids without querying the database.
 * If you change one, change the other.
 */
public final class Seed {
    private Seed() {}

    public static final long EPOCH_MS = 1_704_067_200_000L;   // 2024-01-01T00:00:00Z
    public static final int USERS = 200_000;
    public static final int POSTS = 5_000_000;
    public static final int POWER_AUTHORS = 10;                // authors 1..10, 10 000 posts each
    public static final int HOT_POSTS = 1_000;                 // the newest 1 000 posts, 2 000 top-level comments each
    public static final int TOP_LEVEL = 17_500_000;
    public static final int COMMENTS_WITH_REPLIES = 400_000;   // top-level comments 1..400000 have 10 replies each

    /** post number i (1..5M) -> post_id */
    public static long postId(long i) { return (EPOCH_MS + i * 10_000L) << 12; }

    /** k = 0..999 -> post number of a hot post */
    public static long hotPost(int k) { return POSTS - k; }

    /** top-level comment t (= its comment_id) -> post number it belongs to */
    public static long postOfTopLevel(long t) {
        return t <= 2_000_000 ? POSTS - (t - 1) % HOT_POSTS : 1 + (t * 104_729L) % POSTS;
    }
}

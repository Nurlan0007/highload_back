package kz.blog.db;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Benchmark of the database layer for the T10 workload.
 *
 * mode "single": each operation alone, one call at a time (concurrency 1). Shows how long ONE query takes,
 *                which is what EXPLAIN ANALYZE explains.
 * mode "mixed" : the T10 load at a FIXED rate (default 4000 reads/s + 200 writes/s) for --duration seconds.
 *                Latency = finish time - SCHEDULED start time. If the database falls behind, requests wait in the
 *                queue and that wait is counted (no "coordinated omission"). Requests that fail or never start
 *                before the end count as infinitely slow, so p99 = "inf" means more than 1% of requests failed.
 *
 * Results are appended to results/bench.csv (one row per step / mode / operation).
 *
 * Example:
 *   java -jar target/blog-db.jar --step before --pool none --replica off --paging offset --mode both
 */
public class LoadBench {

    enum Op {
        GET_POST("GetPost", true), LIST_AUTHOR_POSTS("ListAuthorPosts", true), LIST_COMMENTS("ListComments", true),
        LIST_REPLIES("ListReplies", true), CREATE_POST("CreatePost", false), ADD_COMMENT("AddComment", false),
        // single-mode only: a deep page (posts 5001..5020 of a power author, comments 1001..1020 of a hot post)
        FEED_DEEP("ListAuthorPosts page 251", true), COMMENTS_DEEP("ListComments page 51", true);
        final String label; final boolean read;
        Op(String label, boolean read) { this.label = label; this.read = read; }
    }

    /** Mix of the 4000 reads/s and of the 200 writes/s (each sums to 100). */
    static final Op[] READS = {Op.GET_POST, Op.LIST_AUTHOR_POSTS, Op.LIST_COMMENTS, Op.LIST_REPLIES};
    static final int[] READ_PCT = {35, 30, 30, 5};
    static final Op[] WRITES = {Op.CREATE_POST, Op.ADD_COMMENT};
    static final int[] WRITE_PCT = {30, 70};
    static final int PAGE = 20;

    // ------------------------------------------------------------------ args

    static String arg(String[] a, String name, String def) {
        for (int i = 0; i < a.length - 1; i++) if (a[i].equals(name)) return a[i + 1];
        return def;
    }

    public static void main(String[] args) throws Exception {
        System.setProperty("org.slf4j.simpleLogger.defaultLogLevel", "warn");
        String step = arg(args, "--step", "before");
        String mode = arg(args, "--mode", "both");
        Db.Pool pool = Db.Pool.valueOf(arg(args, "--pool", "none").toUpperCase());
        int poolSize = Integer.parseInt(arg(args, "--pool-size", "16"));
        boolean replica = arg(args, "--replica", "off").equals("on");
        BlogRepository.Paging paging = BlogRepository.Paging.valueOf(arg(args, "--paging", "offset").toUpperCase());
        double readRps = Double.parseDouble(arg(args, "--read-rps", "4000"));
        double writeRps = Double.parseDouble(arg(args, "--write-rps", "200"));
        int duration = Integer.parseInt(arg(args, "--duration", "60"));
        int warmup = Integer.parseInt(arg(args, "--warmup", "15"));
        int workers = Integer.parseInt(arg(args, "--workers", "64"));
        int singleCalls = Integer.parseInt(arg(args, "--single-calls", "200"));
        int singleMaxSec = Integer.parseInt(arg(args, "--single-max-sec", "30"));
        Path out = Path.of(arg(args, "--out", "results"));
        String host = arg(args, "--host", "localhost");

        Db.Config cfg = new Db.Config(
                "jdbc:postgresql://" + host + ":" + arg(args, "--primary-port", "15432") + "/blog",
                "jdbc:postgresql://" + host + ":" + arg(args, "--replica-port", "15433") + "/blog",
                "blog", "blog", pool, poolSize, replica,
                Integer.parseInt(arg(args, "--statement-timeout-ms", "5000")));   // a slower query = failed request

        System.out.printf("step=%s mode=%s pool=%s(%d) replica=%s paging=%s statement_timeout=%d ms | Java %s, %d cores%n",
                step, mode, pool, poolSize, replica, paging, cfg.statementTimeoutMs(),
                System.getProperty("java.version"), Runtime.getRuntime().availableProcessors());

        Files.createDirectories(out);
        try (Db db = new Db(cfg)) {
            LoadBench b = new LoadBench(new BlogRepository(db, paging), db);
            if (mode.equals("single") || mode.equals("both")) b.single(step, singleCalls, singleMaxSec, out);
            if (mode.equals("mixed") || mode.equals("both")) b.mixed(step, readRps, writeRps, duration, warmup, workers, out);
        }
        System.exit(0);
    }

    // ------------------------------------------------------------------ workload parameters

    final BlogRepository repo;
    final Db db;
    /** next-page cursors, so "page 2, 3, ..." requests continue where an earlier request stopped */
    final Map<Long, String> feedCursor = new ConcurrentHashMap<>();
    final Map<Long, String> commentCursor = new ConcurrentHashMap<>();
    final Map<Long, String> deepFeedCursor = new ConcurrentHashMap<>();
    final Map<Long, String> deepCommentCursor = new ConcurrentHashMap<>();
    /** recent write requests, replayed to simulate client retries (5% of writes) */
    final List<Object[]> recentWrites = new ArrayList<>();

    LoadBench(BlogRepository repo, Db db) { this.repo = repo; this.db = db; }

    /** Builds one call with random but valid parameters. Runs on the dispatcher thread (single-threaded random). */
    Runnable call(Op op, SplittableRandom r) {
        switch (op) {
            case GET_POST: {
                // 20% one of the 1000 newest posts, 80% any of the 5M posts (most are not in memory)
                long n = r.nextInt(100) < 20 ? Seed.hotPost(r.nextInt(Seed.HOT_POSTS)) : 1 + r.nextInt(Seed.POSTS);
                long id = Seed.postId(n);
                return () -> unchecked(() -> repo.getPost(id));
            }
            case LIST_AUTHOR_POSTS: {
                // 75% first page of any author; 25% "next page" of a power author (walks deep into 10 000 posts)
                if (r.nextInt(100) < 75) {
                    long author = r.nextInt(100) < 10 ? 1 + r.nextInt(Seed.POWER_AUTHORS)
                                                      : Seed.POWER_AUTHORS + 1 + r.nextInt(Seed.USERS - Seed.POWER_AUTHORS);
                    return () -> unchecked(() -> repo.listAuthorPosts(author, PAGE, ""));
                }
                long author = 1 + r.nextInt(Seed.POWER_AUTHORS);
                return () -> unchecked(() -> {
                    var p = repo.listAuthorPosts(author, PAGE, feedCursor.getOrDefault(author, ""));
                    feedCursor.put(author, p.nextCursor());           // "" = end reached, start again
                    return p;
                });
            }
            case LIST_COMMENTS: {
                // 50% a hot post (2000 comments), 50% any post; of the hot ones, half ask for the next page
                if (r.nextInt(100) < 50) {
                    long post = Seed.postId(1 + r.nextInt(Seed.POSTS));
                    return () -> unchecked(() -> repo.listComments(post, PAGE, ""));
                }
                long post = Seed.postId(Seed.hotPost(r.nextInt(Seed.HOT_POSTS)));
                if (r.nextBoolean()) return () -> unchecked(() -> repo.listComments(post, PAGE, ""));
                return () -> unchecked(() -> {
                    var p = repo.listComments(post, PAGE, commentCursor.getOrDefault(post, ""));
                    commentCursor.put(post, p.nextCursor());
                    return p;
                });
            }
            case LIST_REPLIES: {
                long parent = 1 + r.nextInt(Seed.COMMENTS_WITH_REPLIES);   // these have 10 replies each
                return () -> unchecked(() -> repo.listReplies(parent, PAGE, ""));
            }
            case CREATE_POST: {
                Object[] retry = maybeRetry(r, "post");
                String key = retry != null ? (String) retry[1] : UUID.randomUUID().toString();
                long author = retry != null ? (Long) retry[2] : Seed.POWER_AUTHORS + 1 + r.nextInt(Seed.USERS - Seed.POWER_AUTHORS);
                String title = "Benchmark post " + key.substring(0, 8);
                String body = "x".repeat(512);
                byte[] hash = sha256(author + "|" + title + "|" + body);
                if (retry == null) remember(new Object[]{"post", key, author});
                return () -> unchecked(() -> repo.createPost(key, hash, author, title, body));
            }
            case ADD_COMMENT: {
                Object[] retry = maybeRetry(r, "comment");
                String key; long post; Long parent; long user;
                if (retry != null) {
                    key = (String) retry[1]; post = (Long) retry[2]; parent = (Long) retry[3]; user = (Long) retry[4];
                } else {
                    key = UUID.randomUUID().toString();
                    user = 1 + r.nextInt(Seed.USERS);
                    if (r.nextInt(100) < 20) {                     // 20%: a reply
                        long t = 1 + r.nextInt(Seed.COMMENTS_WITH_REPLIES);
                        parent = t;
                        post = Seed.postId(Seed.postOfTopLevel(t));
                    } else {
                        parent = null;
                        post = Seed.postId(r.nextBoolean() ? Seed.hotPost(r.nextInt(Seed.HOT_POSTS)) : 1 + r.nextInt(Seed.POSTS));
                    }
                    remember(new Object[]{"comment", key, post, parent, user});
                }
                String text = "benchmark comment " + key.substring(0, 8);
                byte[] hash = sha256(post + "|" + user + "|" + parent + "|" + text);
                long fPost = post, fUser = user; Long fParent = parent;
                return () -> unchecked(() -> repo.addComment(key, hash, fPost, fUser, text, fParent));
            }
            case FEED_DEEP: {
                long author = 1 + r.nextInt(Seed.POWER_AUTHORS);
                return () -> unchecked(() -> repo.listAuthorPosts(author, PAGE, deepCursor(deepFeedCursor, author, 5000,
                        "SELECT published_at, post_id FROM post WHERE author_id = ? ORDER BY published_at DESC, post_id DESC OFFSET 4999 LIMIT 1")));
            }
            case COMMENTS_DEEP: {
                long post = Seed.postId(Seed.hotPost(r.nextInt(20)));
                return () -> unchecked(() -> repo.listComments(post, PAGE, deepCursor(deepCommentCursor, post, 1000,
                        "SELECT created_at, comment_id FROM comment WHERE post_id = ? AND parent_id IS NULL ORDER BY created_at, comment_id OFFSET 999 LIMIT 1")));
            }
        }
        throw new IllegalArgumentException(op.name());
    }

    /**
     * Cursor for "the page after the first n rows". OFFSET mode: "o:n". KEYSET mode: the sort key of row n, looked up
     * once per key and cached (setup, not measured), so both modes return exactly the same rows.
     */
    String deepCursor(Map<Long, String> cache, long key, int n, String sql) throws Exception {
        if (repo.paging() == BlogRepository.Paging.OFFSET) return "o:" + n;
        String c = cache.get(key);
        if (c != null) return c;
        try (Connection con = db.read(); PreparedStatement ps = con.prepareStatement(sql)) {
            ps.setLong(1, key);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                c = BlogRepository.keyCursor(rs.getObject(1, OffsetDateTime.class), rs.getLong(2));
            }
        }
        cache.put(key, c);
        return c;
    }

    Object[] maybeRetry(SplittableRandom r, String kind) {
        if (r.nextInt(100) >= 5) return null;
        synchronized (recentWrites) {
            for (int i = recentWrites.size() - 1; i >= Math.max(0, recentWrites.size() - 50); i--)
                if (recentWrites.get(i)[0].equals(kind)) return recentWrites.get(i);
        }
        return null;
    }

    void remember(Object[] w) {
        synchronized (recentWrites) {
            recentWrites.add(w);
            if (recentWrites.size() > 200) recentWrites.subList(0, 100).clear();
        }
    }

    interface Body { Object run() throws Exception; }

    static void unchecked(Body b) {
        try { b.run(); } catch (RuntimeException e) { throw e; } catch (Exception e) { throw new RuntimeException(e); }
    }

    static byte[] sha256(String s) {
        try { return MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8)); }
        catch (Exception e) { throw new IllegalStateException(e); }
    }

    // ------------------------------------------------------------------ recording

    static final class Rec {
        long[] lat = new long[1 << 14];
        int n;
        long errors, dropped;
        String firstError;
        synchronized void ok(long nanos) {
            if (n == lat.length) lat = Arrays.copyOf(lat, n * 2);
            lat[n++] = nanos;
        }
        synchronized void error(Throwable t) {
            errors++;
            if (firstError == null) firstError = String.valueOf(t.getCause() != null ? t.getCause() : t);
        }
        synchronized void drop() { dropped++; }
        synchronized void merge(Rec o) {
            for (int i = 0; i < o.n; i++) ok(o.lat[i]);
            errors += o.errors; dropped += o.dropped;
        }
    }

    record Row(String step, String mode, String op, double targetRps, long scheduled, long completed, long errors,
               long dropped, double achievedRps, double mean, double p50, double p95, double p99, double max) {}

    /** Percentile over ALL scheduled requests; failed / dropped ones count as +infinity. */
    static Row row(String step, String mode, String op, double targetRps, Rec r, double seconds) {
        long[] s = Arrays.copyOf(r.lat, r.n);
        Arrays.sort(s);
        long total = r.n + r.errors + r.dropped;
        double mean = r.n == 0 ? Double.NaN : Arrays.stream(s).average().orElse(0) / 1e6;
        return new Row(step, mode, op, targetRps, total, r.n, r.errors, r.dropped, r.n / seconds, mean,
                pct(s, total, 0.50), pct(s, total, 0.95), pct(s, total, 0.99), r.n == 0 ? Double.NaN : s[r.n - 1] / 1e6);
    }

    static double pct(long[] sorted, long total, double q) {
        if (total == 0) return Double.NaN;
        long idx = (long) Math.ceil(q * total) - 1;
        return idx >= sorted.length ? Double.POSITIVE_INFINITY : sorted[(int) idx] / 1e6;
    }

    static void print(Row w) {
        System.out.printf("   %-26s %8d %8d %6d %7d %9.0f %9s %9s %9s %9s %9s%n", w.op(), w.scheduled(), w.completed(),
                w.errors(), w.dropped(), w.achievedRps(), f(w.mean()), f(w.p50()), f(w.p95()), f(w.p99()), f(w.max()));
    }

    static String f(double v) { return Double.isInfinite(v) ? "inf" : Double.isNaN(v) ? "-" : String.format("%.2f", v); }

    static void header() {
        System.out.printf("   %-26s %8s %8s %6s %7s %9s %9s %9s %9s %9s %9s%n", "operation", "sched", "done", "errors",
                "dropped", "done/s", "mean ms", "p50 ms", "p95 ms", "p99 ms", "max ms");
    }

    static void save(Path out, List<Row> rows) throws IOException {
        Path f = out.resolve("bench.csv");
        boolean fresh = !Files.exists(f);
        try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(f, StandardOpenOption.CREATE, StandardOpenOption.APPEND))) {
            if (fresh) w.println("step,mode,op,target_rps,scheduled,completed,errors,dropped,achieved_rps,mean_ms,p50_ms,p95_ms,p99_ms,max_ms");
            for (Row r : rows)
                w.printf(java.util.Locale.ROOT, "%s,%s,\"%s\",%.0f,%d,%d,%d,%d,%.1f,%s,%s,%s,%s,%s%n", r.step(), r.mode(), r.op(),
                        r.targetRps(), r.scheduled(), r.completed(), r.errors(), r.dropped(), r.achievedRps(),
                        c(r.mean()), c(r.p50()), c(r.p95()), c(r.p99()), c(r.max()));
        }
    }

    static String c(double v) { return Double.isInfinite(v) ? "inf" : Double.isNaN(v) ? "" : String.format(java.util.Locale.ROOT, "%.3f", v); }

    // ------------------------------------------------------------------ single: one op at a time

    void single(String step, int calls, int maxSec, Path out) throws IOException {
        System.out.printf("%n== single (concurrency 1, up to %d calls or %d s per operation)%n", calls, maxSec);
        header();
        SplittableRandom r = new SplittableRandom(42);
        List<Row> rows = new ArrayList<>();
        Op[] ops = {Op.GET_POST, Op.LIST_AUTHOR_POSTS, Op.FEED_DEEP, Op.LIST_COMMENTS, Op.COMMENTS_DEEP,
                    Op.LIST_REPLIES, Op.CREATE_POST, Op.ADD_COMMENT};
        for (Op op : ops) {
            for (int i = 0; i < Math.min(20, calls / 10 + 1); i++) {      // warm-up: JIT, plan cache, connection
                try { call(op, r).run(); } catch (RuntimeException ignored) {}
            }
            Rec rec = new Rec();
            long start = System.nanoTime(), deadline = start + maxSec * 1_000_000_000L;
            for (int i = 0; i < calls && System.nanoTime() < deadline; i++) {
                Runnable task = call(op, r);
                long t0 = System.nanoTime();
                try { task.run(); rec.ok(System.nanoTime() - t0); } catch (RuntimeException e) { rec.error(e); }
            }
            Row row = row(step, "single", op.label, 0, rec, (System.nanoTime() - start) / 1e9);
            print(row);
            if (rec.firstError != null) System.out.println("      first error: " + rec.firstError);
            rows.add(row);
        }
        save(out, rows);
    }

    // ------------------------------------------------------------------ mixed: fixed-rate T10 load

    void mixed(String step, double readRps, double writeRps, int duration, int warmup, int workers, Path out)
            throws Exception {
        double rate = readRps + writeRps;
        System.out.printf("%n== mixed: %.0f reads/s + %.0f writes/s, warm-up %d s, measured %d s, %d worker threads%n",
                readRps, writeRps, warmup, duration, workers);
        ThreadPoolExecutor pool = new ThreadPoolExecutor(workers, workers, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>());
        pool.prestartAllCoreThreads();
        Map<Op, Rec> recs = new EnumMap<>(Op.class);
        for (Op op : Op.values()) recs.put(op, new Rec());

        SplittableRandom r = new SplittableRandom(7);
        long intervalNs = (long) (1e9 / rate);
        long start = System.nanoTime() + 200_000_000L;
        long measureFrom = start + warmup * 1_000_000_000L;
        long end = measureFrom + duration * 1_000_000_000L;
        long hardStop = end + 10_000_000_000L;                     // requests not started 10 s after the end are dropped
        long total = (end - start) / intervalNs;

        for (long k = 0; k < total; k++) {
            long intended = start + k * intervalNs;
            // spin until the scheduled time: on Windows sleep() granularity is ~1-15 ms, far too coarse for 238 us steps
            while (System.nanoTime() < intended) Thread.onSpinWait();
            Op op = pick(r, writeRps / rate);
            Runnable task = call(op, r);
            Rec rec = recs.get(op);
            boolean measured = intended >= measureFrom;
            pool.execute(() -> {
                if (System.nanoTime() > hardStop) { if (measured) rec.drop(); return; }
                try {
                    task.run();
                    if (measured) rec.ok(System.nanoTime() - intended);
                } catch (RuntimeException e) {
                    if (measured) rec.error(e);
                }
            });
            if ((k & 0x3FFF) == 0 && k > 0)
                System.out.printf("   t=%3.0fs queued=%d%n", (intended - start) / 1e9, pool.getQueue().size());
        }
        pool.shutdown();
        // after hardStop every queued task only records "dropped" and returns, so the queue drains fast;
        // queries already running end within statement_timeout (5 s)
        pool.awaitTermination(hardStop - System.nanoTime() + 60_000_000_000L, TimeUnit.NANOSECONDS);

        header();
        List<Row> rows = new ArrayList<>();
        Rec reads = new Rec(), writes = new Rec(), all = new Rec();
        for (Op op : Op.values()) {
            if (op == Op.FEED_DEEP || op == Op.COMMENTS_DEEP) continue;
            Rec rec = recs.get(op);
            (op.read ? reads : writes).merge(rec);
            all.merge(rec);
            double share = op.read ? readRps * READ_PCT[Arrays.asList(READS).indexOf(op)] / 100.0
                                   : writeRps * WRITE_PCT[Arrays.asList(WRITES).indexOf(op)] / 100.0;
            Row row = row(step, "mixed", op.label, share, rec, duration);
            print(row);
            if (rec.firstError != null) System.out.println("      first error: " + rec.firstError);
            rows.add(row);
        }
        rows.add(row(step, "mixed", "ALL reads", readRps, reads, duration));
        rows.add(row(step, "mixed", "ALL writes", writeRps, writes, duration));
        rows.add(row(step, "mixed", "ALL", rate, all, duration));
        for (Row w : rows.subList(rows.size() - 3, rows.size())) print(w);
        save(out, rows);
    }

    static Op pick(SplittableRandom r, double writeShare) {
        boolean write = r.nextDouble() < writeShare;
        Op[] ops = write ? WRITES : READS;
        int[] pct = write ? WRITE_PCT : READ_PCT;
        int x = r.nextInt(100), acc = 0;
        for (int i = 0; i < ops.length; i++) { acc += pct[i]; if (x < acc) return ops[i]; }
        return ops[ops.length - 1];
    }
}

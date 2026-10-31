package kz.blog.core;

import kz.blog.core.Models.*;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;

/** Quick sanity test of the business logic (no network). Run:  mvn -q compile exec:java -Dexec.mainClass=kz.blog.core.SelfCheck */
public class SelfCheck {
    static int failed = 0;

    static void check(String name, boolean ok) {
        System.out.println((ok ? "  PASS  " : "  FAIL  ") + name);
        if (!ok) failed++;
    }

    static BlogException expect(Runnable r) {
        try { r.run(); } catch (BlogException e) { return e; }
        return null;
    }

    public static void main(String[] args) throws Exception {
        BlogStore store = new BlogStore();
        SimCache cache = new SimCache();
        BlogLogic logic = new BlogLogic(store, cache);
        for (long u = 1; u <= 5; u++) store.addUser(u, "user" + u);
        ExecutorService pool = Executors.newFixedThreadPool(64);

        System.out.println("Idempotency");
        List<Future<Created>> fs = new ArrayList<>();
        for (int i = 0; i < 200; i++) fs.add(pool.submit(() -> logic.createPost("same-key", 1, "T", "B")));
        Set<Long> ids = new HashSet<>();
        long replayed = 0;
        for (Future<Created> f : fs) { Created c = f.get(); ids.add(c.id()); if (c.replayed()) replayed++; }
        check("200 concurrent retries of one CreatePost -> 1 post", store.postTotal() == 1 && ids.size() == 1);
        check("199 of them were replays", replayed == 199);

        long postId = ids.iterator().next();
        fs.clear();
        for (int i = 0; i < 100; i++) fs.add(pool.submit(() -> logic.addComment("c-key", postId, 2, "hello", 0)));
        for (Future<Created> f : fs) f.get();
        check("100 concurrent retries of one AddComment -> 1 comment", store.commentTotal() == 1);
        check("comment_count == 1 (not 100)", logic.getPost(postId).commentCount() == 1);

        BlogException conflict = expect(() -> logic.addComment("c-key", postId, 2, "DIFFERENT text", 0));
        check("same key + different payload -> CONFLICT", conflict != null && conflict.kind == BlogException.Kind.CONFLICT);

        System.out.println("Cache-aside");
        logic.getPost(postId);
        long h = cache.hits.sum();
        logic.getPost(postId);
        check("second GetPost is a cache hit", cache.hits.sum() == h + 1);
        logic.addComment("c-key-2", postId, 3, "second", 0);
        check("new comment invalidates post cache (count fresh = 2)", logic.getPost(postId).commentCount() == 2);

        System.out.println("Keyset pagination (feed, newest first)");
        for (int i = 1; i <= 54; i++) logic.createPost("p-" + i, 4, "Post " + i, "body " + i);   // author 4 has 54 posts
        List<Long> seen = new ArrayList<>();
        String cursor = "";
        int pages = 0;
        do {
            Page<PostView> p = logic.listAuthorPosts(4, 20, cursor);
            for (PostView v : p.items()) seen.add(v.id());
            cursor = p.nextCursor();
            pages++;
            if (pages == 1) logic.createPost("arrives-mid-pagination", 4, "NEW", "NEW");   // must not shift later pages
        } while (!cursor.isEmpty());
        boolean desc = true;
        for (int i = 1; i < seen.size(); i++) if (seen.get(i) >= seen.get(i - 1)) desc = false;
        check("3 pages (20+20+14), no duplicates, strictly newest-first", pages == 3 && seen.size() == 54 && new HashSet<>(seen).size() == 54 && desc);
        check("feed items are summaries (no body)", logic.listAuthorPosts(4, 20, "").items().get(0).body().isEmpty());
        BlogException bad = expect(() -> logic.listAuthorPosts(4, 20, "###"));
        check("garbage cursor -> INVALID", bad != null && bad.kind == BlogException.Kind.INVALID);

        System.out.println("Comments & replies");
        Created top = logic.addComment("t1", postId, 2, "top", 0);
        for (int i = 0; i < 25; i++) logic.addComment("r" + i, postId, 3, "reply " + i, top.id());
        Page<CommentView> r1 = logic.listReplies(top.id(), 20, "");
        Page<CommentView> r2 = logic.listReplies(top.id(), 20, r1.nextCursor());
        check("replies paginate 20 + 5", r1.items().size() == 20 && r2.items().size() == 5 && r2.nextCursor().isEmpty());
        check("replies are NOT in the top-level list", logic.listComments(postId, 100, "").items().stream().noneMatch(c -> c.parentId() != 0));
        BlogException wrongPost = expect(() -> logic.addComment("x", ids.iterator().next(), 2, "x", 999_999));
        check("reply to unknown parent -> NOT_FOUND", wrongPost != null && wrongPost.kind == BlogException.Kind.NOT_FOUND);

        System.out.println("Validation");
        long pid = logic.createPost("xss", 1, "<b>t</b>", "<script>alert(1)</script>").id();
        check("HTML is escaped", logic.getPost(pid).body().equals("&lt;script&gt;alert(1)&lt;/script&gt;"));
        check("empty title -> INVALID", expect(() -> logic.createPost("e", 1, " ", "b")) != null);
        check("unknown author -> NOT_FOUND", expect(() -> logic.createPost("u", 999, "t", "b")).kind == BlogException.Kind.NOT_FOUND);

        pool.shutdown();
        System.out.println(failed == 0 ? "\nALL CHECKS PASSED" : "\n" + failed + " CHECK(S) FAILED");
        System.exit(failed == 0 ? 0 : 1);
    }
}

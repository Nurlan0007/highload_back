package kz.blog.app;

import kz.blog.core.BlogLogic;
import kz.blog.core.BlogStore;
import kz.blog.core.Models.Created;

/** Demo data: 10 users; author 1 has 200 posts; the newest post of author 1 has 50 comments + 5 replies. */
final class Seed {
    private Seed() {}

    static void run(BlogLogic logic, BlogStore store) {
        for (long u = 1; u <= 10; u++) store.addUser(u, "user" + u);

        String text = "Lorem ipsum dolor sit amet, consectetur adipiscing elit, sed do eiusmod tempor incididunt ut labore. ";
        for (long author = 1; author <= 5; author++) {
            int n = author == 1 ? 200 : 40;
            for (int i = 1; i <= n; i++) {
                logic.createPost("seed-post-" + author + "-" + i, author, "Post " + i + " by user" + author, text.repeat(15));
            }
        }
        long hot = logic.listAuthorPosts(1, 1, "").items().get(0).id();
        Created first = null;
        for (int i = 1; i <= 50; i++) {
            Created c = logic.addComment("seed-comment-" + i, hot, 1 + (i % 10), "Comment number " + i, 0);
            if (first == null) first = c;
        }
        for (int i = 1; i <= 5; i++) {
            logic.addComment("seed-reply-" + i, hot, 2, "Reply " + i, first.id());
        }
    }
}

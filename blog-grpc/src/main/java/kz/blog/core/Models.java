package kz.blog.core;

import java.util.List;

/** Plain transport-independent data shapes shared by the gRPC and REST adapters. */
public final class Models {
    private Models() {}

    public record PostView(long id, long authorId, String author, String title, String body,
                           long publishedAt, int commentCount) {}

    public record CommentView(long id, long postId, long userId, long parentId, String body, long createdAt) {}

    /** nextCursor is "" when there is no next page. */
    public record Page<T>(List<T> items, String nextCursor) {}

    /** replayed = true when the idempotency key was already processed and the stored result was returned. */
    public record Created(long id, boolean replayed) {}
}

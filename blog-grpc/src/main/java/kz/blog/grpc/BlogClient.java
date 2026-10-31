package kz.blog.grpc;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import kz.blog.proto.*;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * gRPC client with:
 *   - a deadline on every attempt (timeouts),
 *   - retries with exponential backoff + full jitter, only for UNAVAILABLE / DEADLINE_EXCEEDED,
 *   - an idempotency key generated ONCE per logical write and re-sent on every retry.
 */
public class BlogClient implements AutoCloseable {

    public record Config(long readDeadlineMs, long writeDeadlineMs, int maxAttempts,
                         long baseBackoffMs, long capBackoffMs, boolean verbose) {
        public static Config defaults() { return new Config(150, 500, 4, 50, 1000, false); }
    }

    private final ManagedChannel channel;
    private final BlogServiceGrpc.BlogServiceBlockingStub stub;
    private final Config cfg;

    public final AtomicInteger attempts = new AtomicInteger();
    public final AtomicInteger retries = new AtomicInteger();
    public final Map<String, AtomicInteger> errorCounts = new ConcurrentHashMap<>();

    public BlogClient(String target, Config cfg) {
        this.cfg = cfg;
        this.channel = ManagedChannelBuilder.forTarget(target).usePlaintext().build();
        this.stub = BlogServiceGrpc.newBlockingStub(channel);
    }

    // ------------------------------------------------------------------ writes

    public CreatePostResponse createPost(long authorId, String title, String body) {
        return createPost(UUID.randomUUID().toString(), authorId, title, body);   // key created once, outside the retry loop
    }

    public CreatePostResponse createPost(String key, long authorId, String title, String body) {
        CreatePostRequest req = CreatePostRequest.newBuilder().setIdempotencyKey(key).setAuthorId(authorId)
                .setTitle(title).setBody(body).build();
        return call(true, s -> s.createPost(req));
    }

    public AddCommentResponse addComment(long postId, long userId, String text, long parentId) {
        return addComment(UUID.randomUUID().toString(), postId, userId, text, parentId);
    }

    public AddCommentResponse addComment(String key, long postId, long userId, String text, long parentId) {
        return call(true, s -> s.addComment(addCommentRequest(key, postId, userId, text, parentId)));
    }

    /** ONE attempt, no retry. Used by the demo to show what happens without idempotency. */
    public AddCommentResponse addCommentOnce(String key, long postId, long userId, String text, long parentId) {
        attempts.incrementAndGet();
        try {
            return stub.withDeadlineAfter(cfg.writeDeadlineMs(), TimeUnit.MILLISECONDS)
                    .addComment(addCommentRequest(key, postId, userId, text, parentId));
        } catch (StatusRuntimeException e) {
            errorCounts.computeIfAbsent(e.getStatus().getCode().name(), k -> new AtomicInteger()).incrementAndGet();
            throw e;
        }
    }

    private static AddCommentRequest addCommentRequest(String key, long postId, long userId, String text, long parentId) {
        return AddCommentRequest.newBuilder().setIdempotencyKey(key).setPostId(postId).setUserId(userId)
                .setText(text).setParentId(parentId).build();
    }

    // ------------------------------------------------------------------- reads

    public Post getPost(long postId) {
        GetPostRequest req = GetPostRequest.newBuilder().setPostId(postId).build();
        return call(false, s -> s.getPost(req));
    }

    public ListPostsResponse listAuthorPosts(long authorId, int limit, String cursor) {
        ListAuthorPostsRequest req = ListAuthorPostsRequest.newBuilder().setAuthorId(authorId).setLimit(limit).setCursor(cursor).build();
        return call(false, s -> s.listAuthorPosts(req));
    }

    public ListCommentsResponse listComments(long postId, int limit, String cursor) {
        ListCommentsRequest req = ListCommentsRequest.newBuilder().setPostId(postId).setLimit(limit).setCursor(cursor).build();
        return call(false, s -> s.listComments(req));
    }

    public ListCommentsResponse listReplies(long commentId, int limit, String cursor) {
        ListRepliesRequest req = ListRepliesRequest.newBuilder().setCommentId(commentId).setLimit(limit).setCursor(cursor).build();
        return call(false, s -> s.listReplies(req));
    }

    // ------------------------------------------------------------ retry engine

    private <T> T call(boolean write, Function<BlogServiceGrpc.BlogServiceBlockingStub, T> rpc) {
        long deadlineMs = write ? cfg.writeDeadlineMs() : cfg.readDeadlineMs();
        for (int attempt = 1; ; attempt++) {
            attempts.incrementAndGet();
            try {
                // a deadline is absolute, so every attempt gets a fresh stub with its own deadline
                return rpc.apply(stub.withDeadlineAfter(deadlineMs, TimeUnit.MILLISECONDS));
            } catch (StatusRuntimeException e) {
                Status.Code code = e.getStatus().getCode();
                errorCounts.computeIfAbsent(code.name(), k -> new AtomicInteger()).incrementAndGet();
                boolean transientError = code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED;
                if (!transientError || attempt >= cfg.maxAttempts()) throw e;     // INVALID_ARGUMENT, NOT_FOUND ... never retried

                retries.incrementAndGet();
                long ceiling = Math.min(cfg.capBackoffMs(), cfg.baseBackoffMs() << Math.min(attempt - 1, 20));
                long sleep = ThreadLocalRandom.current().nextLong(ceiling + 1);   // full jitter
                if (cfg.verbose()) {
                    System.out.printf("      attempt %d failed (%s) -> retry in %d ms%n", attempt, code, sleep);
                }
                try {
                    Thread.sleep(sleep);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
            }
        }
    }

    @Override
    public void close() {
        try {
            channel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}

package kz.blog.grpc;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import kz.blog.core.BlogException;
import kz.blog.core.BlogLogic;
import kz.blog.core.Models.CommentView;
import kz.blog.core.Models.Created;
import kz.blog.core.Models.Page;
import kz.blog.core.Models.PostView;
import kz.blog.proto.*;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/** gRPC adapter: protobuf <-> BlogLogic. No business logic here. */
public class BlogGrpcService extends BlogServiceGrpc.BlogServiceImplBase {
    private final BlogLogic logic;
    private final FaultInjector fault;

    /** writes that were executed but whose response could not be delivered (client deadline already expired) */
    public final AtomicInteger lostResponses = new AtomicInteger();

    public BlogGrpcService(BlogLogic logic, FaultInjector fault) {
        this.logic = logic;
        this.fault = fault;
    }

    @Override
    public void createPost(CreatePostRequest r, StreamObserver<CreatePostResponse> out) {
        handle(out, () -> {
            fault.before();
            Created c = logic.createPost(r.getIdempotencyKey(), r.getAuthorId(), r.getTitle(), r.getBody());
            fault.after();
            return CreatePostResponse.newBuilder().setPostId(c.id()).build();
        });
    }

    @Override
    public void getPost(GetPostRequest r, StreamObserver<Post> out) {
        handle(out, () -> toProto(logic.getPost(r.getPostId())));
    }

    @Override
    public void listAuthorPosts(ListAuthorPostsRequest r, StreamObserver<ListPostsResponse> out) {
        handle(out, () -> {
            Page<PostView> p = logic.listAuthorPosts(r.getAuthorId(), r.getLimit(), r.getCursor());
            ListPostsResponse.Builder b = ListPostsResponse.newBuilder().setNextCursor(p.nextCursor());
            for (PostView v : p.items()) b.addItems(toProto(v));
            return b.build();
        });
    }

    @Override
    public void addComment(AddCommentRequest r, StreamObserver<AddCommentResponse> out) {
        handle(out, () -> {
            fault.before();
            Created c = logic.addComment(r.getIdempotencyKey(), r.getPostId(), r.getUserId(), r.getText(), r.getParentId());
            fault.after();
            return AddCommentResponse.newBuilder().setCommentId(c.id()).build();
        });
    }

    @Override
    public void listComments(ListCommentsRequest r, StreamObserver<ListCommentsResponse> out) {
        handle(out, () -> toProto(logic.listComments(r.getPostId(), r.getLimit(), r.getCursor())));
    }

    @Override
    public void listReplies(ListRepliesRequest r, StreamObserver<ListCommentsResponse> out) {
        handle(out, () -> toProto(logic.listReplies(r.getCommentId(), r.getLimit(), r.getCursor())));
    }

    // ------------------------------------------------------------------ plumbing

    private <T> void handle(StreamObserver<T> out, Supplier<T> work) {
        ServerCallStreamObserver<T> so = (ServerCallStreamObserver<T>) out;
        if (so.isCancelled()) return;                       // client already gave up (deadline): don't even start
        T result;
        try {
            result = work.get();
        } catch (BlogException e) {
            fail(so, toStatus(e));
            return;
        } catch (StatusRuntimeException e) {
            fail(so, e.getStatus());
            return;
        } catch (RuntimeException e) {
            e.printStackTrace();
            fail(so, Status.INTERNAL.withDescription(e.toString()));
            return;
        }
        if (so.isCancelled()) {                             // deadline expired while we were working
            lostResponses.incrementAndGet();
            return;
        }
        so.onNext(result);
        so.onCompleted();
    }

    private static void fail(ServerCallStreamObserver<?> so, Status status) {
        if (!so.isCancelled()) so.onError(status.asRuntimeException());
    }

    static Status toStatus(BlogException e) {
        return switch (e.kind) {
            case INVALID, CONFLICT -> Status.INVALID_ARGUMENT.withDescription(e.getMessage());
            case NOT_FOUND -> Status.NOT_FOUND.withDescription(e.getMessage());
        };
    }

    private static Post toProto(PostView v) {
        return Post.newBuilder().setPostId(v.id()).setAuthorId(v.authorId()).setAuthor(v.author())
                .setTitle(v.title()).setBody(v.body()).setPublishedAt(v.publishedAt())
                .setCommentCount(v.commentCount()).build();
    }

    private static ListCommentsResponse toProto(Page<CommentView> p) {
        ListCommentsResponse.Builder b = ListCommentsResponse.newBuilder().setNextCursor(p.nextCursor());
        for (CommentView c : p.items()) {
            b.addItems(Comment.newBuilder().setCommentId(c.id()).setPostId(c.postId()).setUserId(c.userId())
                    .setParentId(c.parentId()).setBody(c.body()).setCreatedAt(c.createdAt()).build());
        }
        return b.build();
    }
}

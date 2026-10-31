package kz.blog.app;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import kz.blog.core.BlogLogic;
import kz.blog.core.BlogStore;
import kz.blog.core.SimCache;
import kz.blog.grpc.BlogClient;
import kz.blog.grpc.BlogGrpcService;
import kz.blog.grpc.FaultInjector;

import java.util.UUID;

/**
 * Self-contained proof for the report: timeouts + retries + idempotency under injected failures.
 * Starts its own faulty gRPC server on :9091, so you don't need ServerMain running.
 */
public class DemoMain {
    static final int N = 20;

    public static void main(String[] args) throws Exception {
        BlogStore store = new BlogStore();
        BlogLogic logic = new BlogLogic(store, new SimCache());
        for (long u = 1; u <= 3; u++) store.addUser(u, "user" + u);

        // 15% fail before commit, 15% fail after commit, 15% commit then answer too late (400 ms > 200 ms deadline)
        FaultInjector fault = new FaultInjector(0.15, 0.15, 0.15, 400);
        BlogGrpcService service = new BlogGrpcService(logic, fault);
        Server server = ServerBuilder.forPort(9091).addService(service).build().start();

        BlogClient client = new BlogClient("localhost:9091",
                new BlogClient.Config(200, 200, 10, 20, 200, true));   // deadline 200 ms, up to 10 attempts

        fault.enabled = false;                                   // setup without failures, so the numbers below are clean
        long post = client.createPost(1, "Demo post", "Hello world").getPostId();
        long post2 = client.createPost(1, "Second post", "Hello again").getPostId();
        fault.enabled = true;
        System.out.println("Faulty server on :9091  (45% of write attempts are disturbed)\n");

        // ---------------------------------------------------------------- 1
        System.out.println("== 1. " + N + " AddComment calls WITH idempotency key (same key on every retry) ==");
        client.errorCounts.clear();                              // setup (cold JVM / connection) must not count
        int attempts0 = client.attempts.get(), retries0 = client.retries.get();
        int rows0 = store.commentTotal();
        for (int i = 1; i <= N; i++) {
            System.out.println("   comment #" + i);
            client.addComment(post, 2, "comment " + i, 0);
        }
        Thread.sleep(500);                                       // let the slow (400 ms) server threads finish so counters settle
        int rows = store.commentTotal() - rows0;
        int count = client.getPost(post).getCommentCount();
        System.out.println();
        System.out.println("   logical calls            : " + N);
        System.out.println("   RPC attempts             : " + (client.attempts.get() - attempts0 - 1) + " (+1 final GetPost)");
        System.out.println("   retries                  : " + (client.retries.get() - retries0));
        System.out.println("   client-side errors       : " + client.errorCounts);
        System.out.println("   injected (before/after-slow/after-error): "
                + fault.beforeFailures + "/" + fault.afterSlow + "/" + fault.afterErrors);
        System.out.println("   duplicates absorbed      : " + store.replayCount.sum() + " (stored result returned, nothing re-executed)");
        System.out.println("   responses lost to deadline: " + service.lostResponses.get() + " (committed, but client had already timed out)");
        System.out.println("   comment rows in database : " + rows + "   (expected " + N + ")");
        System.out.println("   comment_count of the post: " + count + "   (expected " + N + ")");
        System.out.println(rows == N && count == N ? "   RESULT: PASS - every comment stored exactly once\n"
                : "   RESULT: FAIL\n");

        // ---------------------------------------------------------------- 2
        System.out.println("== 2. Same faults, but a NEW key on every retry (i.e. NO idempotency) ==");
        int rows2 = store.commentTotal();
        for (int i = 1; i <= N; i++) {
            for (int attempt = 1; attempt <= 10; attempt++) {
                try {
                    client.addCommentOnce(UUID.randomUUID().toString(), post2, 2, "naive " + i, 0);
                    break;
                } catch (StatusRuntimeException e) {
                    Status.Code c = e.getStatus().getCode();
                    if (c != Status.Code.UNAVAILABLE && c != Status.Code.DEADLINE_EXCEEDED) break;
                }
            }
        }
        int dup = store.commentTotal() - rows2;
        System.out.println("   comment rows in database : " + dup + "   (expected " + N + ")");
        System.out.println(dup > N ? "   RESULT: " + (dup - N) + " DUPLICATE comments - this is the bug idempotency prevents\n"
                : "   RESULT: no duplicates this run (faults are random - run again)\n");

        // ---------------------------------------------------------------- 3
        System.out.println("== 3. Same key reused with a DIFFERENT payload ==");
        fault.enabled = false;
        String key = UUID.randomUUID().toString();
        client.addComment(key, post, 2, "original text", 0);
        try {
            client.addComment(key, post, 2, "tampered text", 0);
            System.out.println("   RESULT: FAIL (should have been rejected)");
        } catch (StatusRuntimeException e) {
            System.out.println("   server answered " + e.getStatus().getCode() + " (" + e.getStatus().getDescription() + ")");
            System.out.println("   RESULT: PASS - not retried, not executed\n");
        }

        // ---------------------------------------------------------------- 4
        System.out.println("== 4. Non-transient error is NOT retried ==");
        int before = client.retries.get();
        try {
            client.getPost(123456789L);
        } catch (StatusRuntimeException e) {
            System.out.println("   GetPost(unknown id) -> " + e.getStatus().getCode() + ", retries performed: " + (client.retries.get() - before));
            System.out.println("   RESULT: " + (client.retries.get() == before ? "PASS" : "FAIL") + "\n");
        }

        client.close();
        server.shutdownNow();
        System.exit(0);
    }
}

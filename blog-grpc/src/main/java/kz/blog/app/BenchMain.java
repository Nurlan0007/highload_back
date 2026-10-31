package kz.blog.app;

import kz.blog.grpc.BlogClient;
import kz.blog.proto.*;

import java.io.PrintWriter;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Latency + payload-size benchmark: gRPC (HTTP/2 + protobuf) vs REST (HTTP/1.1 + JSON).
 * Needs ServerMain running.  Args: --grpc localhost:9090 --rest localhost:8080 --warmup 1000 --calls 5000 --out results
 */
public class BenchMain {

    /** one call; if sizes == true it returns {requestBytes, responseBytes}, otherwise null (keeps the timed path clean) */
    interface Op { int[] run(boolean sizes) throws Exception; }

    record Scenario(String name, Op grpc, Op rest) {}

    record Stats(int calls, int errors, double meanMs, double p50, double p95, double p99, double rps) {}

    public static void main(String[] args) throws Exception {
        String grpcTarget = ServerMain.arg(args, "--grpc", "localhost:9090");
        String restBase = "http://" + ServerMain.arg(args, "--rest", "localhost:18080");
        int warmup = Integer.parseInt(ServerMain.arg(args, "--warmup", "1000"));
        int calls = Integer.parseInt(ServerMain.arg(args, "--calls", "5000"));
        Path out = Path.of(ServerMain.arg(args, "--out", "results"));
        int[] levels = {1, 10, 50};

        BlogClient g = new BlogClient(grpcTarget, new BlogClient.Config(10_000, 10_000, 1, 0, 0, false));
        HttpClient h = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();

        // ---- fixtures: find the hot post (50 comments) and create a 5 KB and a 50 KB post
        long hot = g.listAuthorPosts(1, 1, "").getItems(0).getPostId();
        long mid = g.createPost(1, "5 KB post", "x".repeat(5_000)).getPostId();
        long big = g.createPost(1, "50 KB post", "x".repeat(50_000)).getPostId();

        List<Scenario> scenarios = List.of(
                new Scenario("GetPost (5 KB)",
                        s -> {
                            Post r = g.getPost(mid);
                            return s ? new int[]{GetPostRequest.newBuilder().setPostId(mid).build().getSerializedSize(), r.getSerializedSize()} : null;
                        },
                        s -> get(h, restBase + "/v1/posts/" + mid)),
                new Scenario("GetPost (50 KB)",
                        s -> {
                            Post r = g.getPost(big);
                            return s ? new int[]{GetPostRequest.newBuilder().setPostId(big).build().getSerializedSize(), r.getSerializedSize()} : null;
                        },
                        s -> get(h, restBase + "/v1/posts/" + big)),
                new Scenario("ListAuthorPosts (20 items)",
                        s -> {
                            ListPostsResponse r = g.listAuthorPosts(1, 20, "");
                            return s ? new int[]{ListAuthorPostsRequest.newBuilder().setAuthorId(1).setLimit(20).build().getSerializedSize(), r.getSerializedSize()} : null;
                        },
                        s -> get(h, restBase + "/v1/authors/1/posts?limit=20")),
                new Scenario("ListComments (20 items)",
                        s -> {
                            ListCommentsResponse r = g.listComments(hot, 20, "");
                            return s ? new int[]{ListCommentsRequest.newBuilder().setPostId(hot).setLimit(20).build().getSerializedSize(), r.getSerializedSize()} : null;
                        },
                        s -> get(h, restBase + "/v1/posts/" + hot + "/comments?limit=20")),
                new Scenario("AddComment (write)",
                        s -> {
                            String key = UUID.randomUUID().toString();
                            AddCommentResponse r = g.addComment(key, hot, 3, "benchmark comment", 0);
                            return s ? new int[]{AddCommentRequest.newBuilder().setIdempotencyKey(key).setPostId(hot).setUserId(3)
                                    .setText("benchmark comment").build().getSerializedSize(), r.getSerializedSize()} : null;
                        },
                        s -> post(h, restBase + "/v1/posts/" + hot + "/comments",
                                "{\"user_id\":3,\"text\":\"benchmark comment\",\"parent_id\":0}")));

        System.out.printf("Java %s | %d cores | warm-up %d | measured calls %d per cell | concurrency %s%n%n",
                System.getProperty("java.version"), Runtime.getRuntime().availableProcessors(), warmup, calls, Arrays.toString(levels));

        Files.createDirectories(out);
        try (PrintWriter lat = new PrintWriter(Files.newBufferedWriter(out.resolve("latency.csv")));
             PrintWriter pay = new PrintWriter(Files.newBufferedWriter(out.resolve("payload.csv")))) {
            lat.println("scenario,protocol,concurrency,calls,errors,mean_ms,p50_ms,p95_ms,p99_ms,rps");
            pay.println("scenario,protocol,request_bytes,response_bytes");

            for (Scenario sc : scenarios) {
                System.out.println("== " + sc.name());
                System.out.printf("   %-6s %5s %9s %9s %9s %9s %10s %6s%n", "proto", "conc", "mean ms", "p50 ms", "p95 ms", "p99 ms", "req/s", "errors");
                for (String proto : new String[]{"gRPC", "REST"}) {
                    Op op = proto.equals("gRPC") ? sc.grpc() : sc.rest();
                    run(op, warmup, 10);                                   // warm-up: JIT, connections, caches
                    for (int c : levels) {
                        Stats st = run(op, calls, c);
                        System.out.printf("   %-6s %5d %9.3f %9.3f %9.3f %9.3f %10.0f %6d%n", proto, c, st.meanMs(), st.p50(), st.p95(), st.p99(), st.rps(), st.errors());
                        lat.printf("\"%s\",%s,%d,%d,%d,%.4f,%.4f,%.4f,%.4f,%.1f%n", sc.name(), proto, c, st.calls(), st.errors(), st.meanMs(), st.p50(), st.p95(), st.p99(), st.rps());
                    }
                    int[] sz = op.run(true);
                    pay.printf("\"%s\",%s,%d,%d%n", sc.name(), proto, sz[0], sz[1]);
                }
                System.out.println();
            }
        }

        System.out.println("Payload sizes (bytes, application payload only; HTTP headers / gRPC framing excluded):");
        for (String line : Files.readAllLines(out.resolve("payload.csv"))) System.out.println("   " + line);
        System.out.println("\nCSV files written to " + out.toAbsolutePath() + "  ->  python plot.py  to draw charts");
        g.close();
        System.exit(0);
    }

    // ----------------------------------------------------------------- load generator

    static Stats run(Op op, int total, int threads) throws Exception {
        double[] lat = new double[total];
        AtomicInteger next = new AtomicInteger();
        AtomicInteger errors = new AtomicInteger();
        List<Thread> ts = new ArrayList<>();
        long t0 = System.nanoTime();
        for (int t = 0; t < threads; t++) {
            Thread th = new Thread(() -> {
                int i;
                while ((i = next.getAndIncrement()) < total) {
                    long s = System.nanoTime();
                    try {
                        op.run(false);
                        lat[i] = (System.nanoTime() - s) / 1e6;
                    } catch (Exception e) {
                        lat[i] = -1;
                        errors.incrementAndGet();
                    }
                }
            });
            ts.add(th);
            th.start();
        }
        for (Thread th : ts) th.join();
        double wall = (System.nanoTime() - t0) / 1e9;

        double[] ok = Arrays.stream(lat).filter(x -> x >= 0).sorted().toArray();
        if (ok.length == 0) return new Stats(total, errors.get(), 0, 0, 0, 0, 0);
        double mean = Arrays.stream(ok).average().orElse(0);
        return new Stats(total, errors.get(), mean, pct(ok, 50), pct(ok, 95), pct(ok, 99), total / wall);
    }

    static double pct(double[] sorted, double p) {
        int idx = (int) Math.ceil(p / 100.0 * sorted.length) - 1;
        return sorted[Math.max(0, Math.min(idx, sorted.length - 1))];
    }

    // ----------------------------------------------------------------- REST helpers

    static int[] get(HttpClient h, String url) throws Exception {
        HttpResponse<byte[]> r = h.send(HttpRequest.newBuilder(URI.create(url)).GET().build(), HttpResponse.BodyHandlers.ofByteArray());
        if (r.statusCode() / 100 != 2) throw new IllegalStateException("HTTP " + r.statusCode());
        return new int[]{0, r.body().length};
    }

    static int[] post(HttpClient h, String url, String json) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/json")
                .header("Idempotency-Key", UUID.randomUUID().toString())
                .POST(HttpRequest.BodyPublishers.ofString(json)).build();
        HttpResponse<byte[]> r = h.send(req, HttpResponse.BodyHandlers.ofByteArray());
        if (r.statusCode() / 100 != 2) throw new IllegalStateException("HTTP " + r.statusCode());
        return new int[]{json.getBytes(StandardCharsets.UTF_8).length, r.body().length};
    }
}

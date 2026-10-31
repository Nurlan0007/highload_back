package kz.blog.rest;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import kz.blog.core.BlogException;
import kz.blog.core.BlogLogic;
import kz.blog.core.Models.CommentView;
import kz.blog.core.Models.Created;
import kz.blog.core.Models.Page;
import kz.blog.core.Models.PostView;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * REST/JSON baseline = the API from the system-design drawing, HTTP/1.1 + JSON (JDK built-in server).
 * Calls the SAME BlogLogic as the gRPC server.
 */
public class RestServer {
    private static final Gson GSON = new Gson();

    static {
        // The JDK server writes headers and body separately; without TCP_NODELAY, Nagle + delayed-ACK adds ~40 ms
        // to many responses. A production REST server disables Nagle, so the baseline must too (fair comparison).
        System.setProperty("sun.net.httpserver.nodelay", "true");
    }

    private final BlogLogic logic;
    private final HttpServer server;
    private final ExecutorService pool;

    public RestServer(BlogLogic logic, int port, int threads) throws IOException {
        this.logic = logic;
        this.pool = Executors.newFixedThreadPool(threads);
        this.server = HttpServer.create(new InetSocketAddress(port), 1024);
        this.server.setExecutor(pool);
        this.server.createContext("/v1/", this::handle);
    }

    public void start() { server.start(); }

    public void stop() {
        server.stop(0);
        pool.shutdownNow();
    }

    private void handle(HttpExchange ex) throws IOException {
        try {
            String method = ex.getRequestMethod();
            String[] p = ex.getRequestURI().getPath().split("/");          // ["", "v1", resource, id, sub]
            Map<String, String> q = query(ex.getRequestURI().getRawQuery());
            int limit = q.containsKey("limit") ? Integer.parseInt(q.get("limit")) : 0;
            String cursor = q.getOrDefault("cursor", "");

            if (p.length == 3 && p[2].equals("posts") && method.equals("POST")) {                 // POST /v1/posts
                JsonObject b = body(ex);
                Created c = logic.createPost(key(ex), num(b, "author_id"), str(b, "title"), str(b, "body"));
                send(ex, c.replayed() ? 200 : 201, Map.of("post_id", c.id()));

            } else if (p.length == 4 && p[2].equals("posts") && method.equals("GET")) {           // GET /v1/posts/{id}
                send(ex, 200, json(logic.getPost(Long.parseLong(p[3]))));

            } else if (p.length == 5 && p[2].equals("authors") && p[4].equals("posts") && method.equals("GET")) {
                Page<PostView> page = logic.listAuthorPosts(Long.parseLong(p[3]), limit, cursor);
                List<Object> items = new ArrayList<>();
                for (PostView v : page.items()) items.add(json(v));
                send(ex, 200, Map.of("items", items, "next_cursor", page.nextCursor()));

            } else if (p.length == 5 && p[2].equals("posts") && p[4].equals("comments") && method.equals("POST")) {
                JsonObject b = body(ex);
                Created c = logic.addComment(key(ex), Long.parseLong(p[3]), num(b, "user_id"), str(b, "text"),
                        b.has("parent_id") ? b.get("parent_id").getAsLong() : 0);
                send(ex, c.replayed() ? 200 : 201, Map.of("comment_id", c.id()));

            } else if (p.length == 5 && p[2].equals("posts") && p[4].equals("comments") && method.equals("GET")) {
                send(ex, 200, commentsJson(logic.listComments(Long.parseLong(p[3]), limit, cursor)));

            } else if (p.length == 5 && p[2].equals("comments") && p[4].equals("replies") && method.equals("GET")) {
                send(ex, 200, commentsJson(logic.listReplies(Long.parseLong(p[3]), limit, cursor)));

            } else {
                send(ex, 404, Map.of("error", "no such route"));
            }
        } catch (BlogException e) {
            int code = switch (e.kind) { case INVALID -> 400; case NOT_FOUND -> 404; case CONFLICT -> 422; };
            send(ex, code, Map.of("error", e.getMessage()));
        } catch (NumberFormatException | com.google.gson.JsonParseException | IllegalStateException | NullPointerException e) {
            send(ex, 400, Map.of("error", "malformed request"));
        } catch (Exception e) {
            e.printStackTrace();
            send(ex, 500, Map.of("error", "internal"));
        }
    }

    // ------------------------------------------------------------- JSON mapping

    private static Map<String, Object> json(PostView v) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("post_id", v.id());
        m.put("author_id", v.authorId());
        m.put("author", v.author());
        m.put("title", v.title());
        m.put("body", v.body());
        m.put("published_at", v.publishedAt());
        m.put("comment_count", v.commentCount());
        return m;
    }

    private static Map<String, Object> commentsJson(Page<CommentView> page) {
        List<Object> items = new ArrayList<>();
        for (CommentView c : page.items()) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("comment_id", c.id());
            m.put("post_id", c.postId());
            m.put("user_id", c.userId());
            m.put("parent_id", c.parentId());
            m.put("body", c.body());
            m.put("created_at", c.createdAt());
            items.add(m);
        }
        return Map.of("items", items, "next_cursor", page.nextCursor());
    }

    // ------------------------------------------------------------------ helpers

    private static String key(HttpExchange ex) {
        String k = ex.getRequestHeaders().getFirst("Idempotency-Key");
        if (k == null) throw new BlogException(BlogException.Kind.INVALID, "Idempotency-Key header is required");
        return k;
    }

    private static JsonObject body(HttpExchange ex) throws IOException {
        return JsonParser.parseString(new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)).getAsJsonObject();
    }

    private static long num(JsonObject o, String f) { return o.get(f).getAsLong(); }

    private static String str(JsonObject o, String f) { return o.get(f).getAsString(); }

    private static Map<String, String> query(String raw) {
        Map<String, String> m = new HashMap<>();
        if (raw == null) return m;
        for (String pair : raw.split("&")) {
            int i = pair.indexOf('=');
            if (i > 0) m.put(URLDecoder.decode(pair.substring(0, i), StandardCharsets.UTF_8),
                    URLDecoder.decode(pair.substring(i + 1), StandardCharsets.UTF_8));
        }
        return m;
    }

    private static void send(HttpExchange ex, int status, Object payload) throws IOException {
        byte[] bytes = GSON.toJson(payload).getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }
}

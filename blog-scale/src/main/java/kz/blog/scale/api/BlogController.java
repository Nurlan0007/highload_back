package kz.blog.scale.api;

import kz.blog.scale.core.BlogRepository.Created;
import kz.blog.scale.core.BlogService;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * The same six operations as the SIS #2 REST baseline / gRPC service.
 *
 * Why REST here and not gRPC: Kubernetes Services balance CONNECTIONS (kube-proxy, L4). gRPC keeps one HTTP/2
 * connection per client and sends every call over it, so all calls of a client land on one pod, and pods added
 * by the HPA get no traffic unless you add an L7 proxy (Envoy/Linkerd) or client-side balancing.
 * Short HTTP/1.1 requests from many clients spread over all pods.
 */
@RestController
@RequestMapping("/v1")
@ConditionalOnProperty(name = "blog.role", havingValue = "api", matchIfMissing = true)
public class BlogController {

    public record CreatePostRequest(long authorId, String title, String body) {}
    public record AddCommentRequest(long userId, String text, Long parentId) {}

    private final BlogService service;

    public BlogController(BlogService service) {
        this.service = service;
    }

    @GetMapping("/posts/{id}")
    public ResponseEntity<String> getPost(@PathVariable long id) {
        return json(service.getPost(id));
    }

    @GetMapping("/authors/{id}/posts")
    public ResponseEntity<String> authorPosts(@PathVariable long id,
                                              @RequestParam(defaultValue = "20") int limit,
                                              @RequestParam(required = false) String cursor) {
        return json(service.listAuthorPosts(id, limit, cursor));
    }

    @GetMapping("/posts/{id}/comments")
    public ResponseEntity<String> comments(@PathVariable long id,
                                           @RequestParam(defaultValue = "20") int limit,
                                           @RequestParam(required = false) String cursor) {
        return json(service.listComments(id, limit, cursor));
    }

    @GetMapping("/comments/{id}/replies")
    public ResponseEntity<String> replies(@PathVariable long id,
                                          @RequestParam(defaultValue = "20") int limit,
                                          @RequestParam(required = false) String cursor) {
        return json(service.listReplies(id, limit, cursor));
    }

    /** 201 Created the first time; 200 OK with "replayed": true when the same Idempotency-Key comes again. */
    @PostMapping("/posts")
    public ResponseEntity<Created> createPost(@RequestHeader(name = "Idempotency-Key", required = false) String key,
                                              @RequestBody CreatePostRequest req) {
        return created(service.createPost(key, req.authorId(), req.title(), req.body()));
    }

    @PostMapping("/posts/{id}/comments")
    public ResponseEntity<Created> addComment(@RequestHeader(name = "Idempotency-Key", required = false) String key,
                                              @PathVariable long id, @RequestBody AddCommentRequest req) {
        return created(service.addComment(key, id, req.userId(), req.text(), req.parentId()));
    }

    private static ResponseEntity<String> json(String body) {
        return ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(body);
    }

    private static ResponseEntity<Created> created(Created c) {
        return ResponseEntity.status(c.replayed() ? HttpStatus.OK : HttpStatus.CREATED).body(c);
    }
}

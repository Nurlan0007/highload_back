package kz.blog.app;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import kz.blog.core.BlogLogic;
import kz.blog.core.BlogStore;
import kz.blog.core.SimCache;
import kz.blog.grpc.BlogGrpcService;
import kz.blog.grpc.FaultInjector;
import kz.blog.rest.RestServer;

import java.util.concurrent.Executors;

/**
 * Starts BOTH servers in one process, sharing one BlogLogic / store / cache:
 *   gRPC  on :9090
 *   REST  on :8080   (baseline for the benchmark)
 * Args: --grpc-port 9090 --rest-port 8080
 */
public class ServerMain {
    public static void main(String[] args) throws Exception {
        int grpcPort = Integer.parseInt(arg(args, "--grpc-port", "9090"));
        int restPort = Integer.parseInt(arg(args, "--rest-port", "18080"));

        BlogStore store = new BlogStore();
        BlogLogic logic = new BlogLogic(store, new SimCache());
        Seed.run(logic, store);

        Server grpc = ServerBuilder.forPort(grpcPort)
                .executor(Executors.newFixedThreadPool(64))
                .addService(new BlogGrpcService(logic, FaultInjector.off()))
                .build().start();
        RestServer rest = new RestServer(logic, restPort, 64);
        rest.start();

        System.out.println("Seeded: " + store.postTotal() + " posts, " + store.commentTotal() + " comments");
        System.out.println("gRPC  server listening on localhost:" + grpcPort);
        System.out.println("REST  server listening on http://localhost:" + restPort);
        System.out.println("Press Ctrl+C to stop.");

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            grpc.shutdownNow();
            rest.stop();
        }));
        grpc.awaitTermination();
    }

    static String arg(String[] args, String name, String def) {
        for (int i = 0; i < args.length - 1; i++) if (args[i].equals(name)) return args[i + 1];
        return def;
    }
}

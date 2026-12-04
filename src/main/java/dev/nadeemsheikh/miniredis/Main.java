package dev.nadeemsheikh.miniredis;

import dev.nadeemsheikh.miniredis.command.CommandProcessor;
import dev.nadeemsheikh.miniredis.persistence.AppendOnlyFile;
import dev.nadeemsheikh.miniredis.server.RedisServer;
import dev.nadeemsheikh.miniredis.store.Database;
import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Path;

/**
 * Usage: java -jar mini-redis.jar [--port 6379] [--bind 127.0.0.1] [--aof appendonly.aof | --no-aof]
 */
public final class Main {

    private Main() {}

    public static void main(String[] args) throws IOException {
        int port = 6379;
        String bind = "127.0.0.1";
        Path aof = Path.of("appendonly.aof");
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--port" -> port = Integer.parseInt(args[++i]);
                case "--bind" -> bind = args[++i];
                case "--aof" -> aof = Path.of(args[++i]);
                case "--no-aof" -> aof = null;
                default -> {
                    System.err.println("Usage: [--port 6379] [--bind 127.0.0.1] [--aof file | --no-aof]");
                    System.exit(2);
                }
            }
        }

        Database db = new Database();
        CommandProcessor processor = new CommandProcessor(db);
        long start = System.nanoTime();
        AppendOnlyFile log = aof == null ? null : AppendOnlyFile.loadAndOpen(aof, processor);
        if (log != null) {
            processor.setLog(log);
            System.out.printf("Loaded %d keys from %s in %d ms%n", db.size(), aof, (System.nanoTime() - start) / 1_000_000);
        }

        RedisServer server = new RedisServer(processor, port, InetAddress.getByName(bind));
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                server.close();
                if (log != null) {
                    log.close();
                }
            } catch (IOException e) {
                System.err.println("shutdown: " + e.getMessage());
            }
        }));
        server.start();
        System.out.printf("mini-redis ready on %s:%d%n", bind, server.port());
    }
}

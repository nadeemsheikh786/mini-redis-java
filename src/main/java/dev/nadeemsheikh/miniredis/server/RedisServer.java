package dev.nadeemsheikh.miniredis.server;

import dev.nadeemsheikh.miniredis.command.CommandProcessor;
import dev.nadeemsheikh.miniredis.resp.Reply;
import dev.nadeemsheikh.miniredis.resp.RespReader;
import dev.nadeemsheikh.miniredis.resp.RespWriter;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * TCP server. One virtual thread per connection (Java 21), so 10,000 idle clients cost
 * almost nothing, while commands still run one at a time in {@link CommandProcessor}.
 *
 * <p>Pipelining works: replies are buffered and flushed only when the client has no more
 * bytes waiting, so a batch of pipelined commands gets one write back.
 */
public final class RedisServer implements AutoCloseable {

    private final CommandProcessor processor;
    private final ServerSocket serverSocket;
    private final ExecutorService connections = Executors.newVirtualThreadPerTaskExecutor();
    private final ScheduledExecutorService expiry = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "active-expire");
        t.setDaemon(true);
        return t;
    });
    private final Set<Socket> clients = ConcurrentHashMap.newKeySet();
    private volatile boolean running = true;

    public RedisServer(CommandProcessor processor, int port, InetAddress bind) throws IOException {
        this.processor = processor;
        this.serverSocket = new ServerSocket(port, 511, bind);
    }

    public int port() {
        return serverSocket.getLocalPort();
    }

    /** Start the accept loop and the active expiry timer (10 times a second, like Redis' hz 10). */
    public void start() {
        expiry.scheduleAtFixedRate(processor::activeExpire, 100, 100, TimeUnit.MILLISECONDS);
        Thread.ofPlatform().name("accept").daemon(false).start(this::acceptLoop);
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket socket = serverSocket.accept();
                socket.setTcpNoDelay(true);
                clients.add(socket);
                connections.submit(() -> serve(socket));
            } catch (IOException e) {
                if (running) {
                    System.err.println("accept failed: " + e.getMessage());
                }
            }
        }
    }

    private void serve(Socket socket) {
        try (socket) {
            InputStream in = new BufferedInputStream(socket.getInputStream(), 16 * 1024);
            OutputStream out = new BufferedOutputStream(socket.getOutputStream(), 16 * 1024);
            RespReader reader = new RespReader(in);
            while (running) {
                List<String> command;
                try {
                    command = reader.readCommand();
                } catch (RespReader.ProtocolException e) {
                    RespWriter.write(Reply.error("ERR " + e.getMessage()), out);
                    out.flush();
                    return; // Redis closes the connection after a protocol error.
                }
                if (command == null) {
                    return;
                }
                if (command.isEmpty()) {
                    continue; // Empty inline line.
                }
                if ("QUIT".equals(command.get(0).toUpperCase(Locale.ROOT))) {
                    RespWriter.write(Reply.OK, out);
                    out.flush();
                    return;
                }
                RespWriter.write(processor.execute(command), out);
                if (in.available() == 0) {
                    out.flush();
                }
            }
        } catch (SocketException e) {
            // Client went away.
        } catch (IOException e) {
            System.err.println("connection error: " + e.getMessage());
        } finally {
            clients.remove(socket);
        }
    }

    @Override
    public void close() throws IOException {
        running = false;
        expiry.shutdownNow();
        serverSocket.close();
        for (Socket s : clients) {
            try {
                s.close();
            } catch (IOException ignored) {
                // Closing anyway.
            }
        }
        connections.shutdownNow();
    }
}

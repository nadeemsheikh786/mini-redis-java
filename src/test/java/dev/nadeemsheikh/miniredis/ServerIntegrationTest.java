package dev.nadeemsheikh.miniredis;

import static org.junit.Assert.assertEquals;

import dev.nadeemsheikh.miniredis.command.CommandProcessor;
import dev.nadeemsheikh.miniredis.resp.RespWriter;
import dev.nadeemsheikh.miniredis.server.RedisServer;
import dev.nadeemsheikh.miniredis.store.Database;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class ServerIntegrationTest {

    private RedisServer server;

    @Before
    public void start() throws Exception {
        server = new RedisServer(new CommandProcessor(new Database()), 0, InetAddress.getLoopbackAddress());
        server.start();
    }

    @After
    public void stop() throws Exception {
        server.close();
    }

    /** Send raw bytes and read until the expected number of bytes arrives. */
    private String roundTrip(Socket socket, byte[] request, int expectedBytes) throws Exception {
        OutputStream out = socket.getOutputStream();
        out.write(request);
        out.flush();
        InputStream in = socket.getInputStream();
        ByteArrayOutputStream got = new ByteArrayOutputStream();
        byte[] buf = new byte[4096];
        while (got.size() < expectedBytes) {
            int n = in.read(buf);
            if (n == -1) {
                break;
            }
            got.write(buf, 0, n);
        }
        return got.toString(StandardCharsets.ISO_8859_1);
    }

    @Test
    public void speaksRespOverTcp() throws Exception {
        try (Socket s = new Socket(InetAddress.getLoopbackAddress(), server.port())) {
            s.setSoTimeout(5000);
            assertEquals("+PONG\r\n", roundTrip(s, "PING\r\n".getBytes(), 7));
            assertEquals("+OK\r\n", roundTrip(s, RespWriter.encodeCommand(List.of("SET", "k", "v")), 5));
            assertEquals("$1\r\nv\r\n", roundTrip(s, RespWriter.encodeCommand(List.of("GET", "k")), 7));
        }
    }

    @Test
    public void pipelinedCommandsGetRepliesInOrder() throws Exception {
        ByteArrayOutputStream batch = new ByteArrayOutputStream();
        StringBuilder expected = new StringBuilder();
        for (int i = 1; i <= 1000; i++) {
            batch.write(RespWriter.encodeCommand(List.of("INCR", "counter")));
            expected.append(':').append(i).append("\r\n");
        }
        try (Socket s = new Socket(InetAddress.getLoopbackAddress(), server.port())) {
            s.setSoTimeout(5000);
            assertEquals(expected.toString(), roundTrip(s, batch.toByteArray(), expected.length()));
        }
    }

    @Test
    public void parallelClientsDoNotLoseIncrements() throws Exception {
        int clients = 50;
        int perClient = 200;
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        List<Future<?>> futures = new ArrayList<>();
        for (int c = 0; c < clients; c++) {
            futures.add(pool.submit(() -> {
                try (Socket s = new Socket(InetAddress.getLoopbackAddress(), server.port())) {
                    s.setSoTimeout(5000);
                    for (int i = 0; i < perClient; i++) {
                        String reply = roundTrip(s, RespWriter.encodeCommand(List.of("INCR", "shared")), 3);
                        if (!reply.startsWith(":")) {
                            throw new AssertionError(reply);
                        }
                        // Replies can be longer than 3 bytes (":10\r\n"); read the rest of the line.
                        while (!reply.endsWith("\r\n")) {
                            reply += (char) s.getInputStream().read();
                        }
                    }
                }
                return null;
            }));
        }
        for (Future<?> f : futures) {
            f.get();
        }
        pool.shutdown();
        try (Socket s = new Socket(InetAddress.getLoopbackAddress(), server.port())) {
            s.setSoTimeout(5000);
            String value = Integer.toString(clients * perClient);
            String expected = "$" + value.length() + "\r\n" + value + "\r\n";
            assertEquals(expected, roundTrip(s, RespWriter.encodeCommand(List.of("GET", "shared")), expected.length()));
        }
    }

    @Test
    public void protocolErrorClosesConnection() throws Exception {
        try (Socket s = new Socket(InetAddress.getLoopbackAddress(), server.port())) {
            s.setSoTimeout(5000);
            String reply = roundTrip(s, "*1\r\n+bad\r\n".getBytes(), 10);
            assertEquals(true, reply.startsWith("-ERR Protocol error"));
            assertEquals(-1, s.getInputStream().read());
        }
    }
}

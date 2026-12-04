package dev.nadeemsheikh.miniredis.persistence;

import dev.nadeemsheikh.miniredis.command.CommandProcessor;
import dev.nadeemsheikh.miniredis.resp.RespReader;
import dev.nadeemsheikh.miniredis.resp.RespWriter;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Append-only file in RESP format, the same format as Redis' AOF.
 *
 * <p>Durability follows Redis' "appendfsync everysec": writes go to the OS at once, and a
 * background thread forces them to disk once a second. A crash can lose up to 1 second of writes.
 */
public final class AppendOnlyFile implements CommandLog {

    private final FileChannel channel;
    private final OutputStream out;
    private final ScheduledExecutorService fsync;
    private boolean dirty;

    private AppendOnlyFile(Path path) throws IOException {
        this.channel = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
        this.out = new BufferedOutputStream(java.nio.channels.Channels.newOutputStream(channel), 64 * 1024);
        this.fsync = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "aof-fsync");
            t.setDaemon(true);
            return t;
        });
        fsync.scheduleAtFixedRate(this::sync, 1, 1, TimeUnit.SECONDS);
    }

    /**
     * Replay the file into the processor, then open it for appending.
     *
     * <p>A truncated last command (for example after a crash in the middle of a write) is
     * ignored and cut off, like Redis' aof-load-truncated.
     */
    public static AppendOnlyFile loadAndOpen(Path path, CommandProcessor processor) throws IOException {
        if (Files.exists(path)) {
            long validBytes = replay(path, processor);
            if (validBytes < Files.size(path)) {
                try (FileChannel ch = FileChannel.open(path, StandardOpenOption.WRITE)) {
                    ch.truncate(validBytes);
                }
            }
        }
        return new AppendOnlyFile(path);
    }

    /** Returns the number of bytes that held complete commands. */
    static long replay(Path path, CommandProcessor processor) throws IOException {
        try (CountingInputStream counting = new CountingInputStream(Files.newInputStream(path))) {
            RespReader reader = new RespReader(counting);
            long valid = 0;
            while (true) {
                List<String> command;
                try {
                    command = reader.readCommand();
                } catch (EOFException e) {
                    return valid; // Truncated tail.
                }
                if (command == null) {
                    return valid;
                }
                processor.replay(command);
                valid = counting.count;
            }
        }
    }

    @Override
    public synchronized void append(List<String> command) throws IOException {
        out.write(RespWriter.encodeCommand(command));
        out.flush(); // Hand the bytes to the OS now; fsync happens once a second.
        dirty = true;
    }

    private synchronized void sync() {
        if (!dirty) {
            return;
        }
        try {
            channel.force(false);
            dirty = false;
        } catch (IOException e) {
            System.err.println("AOF fsync failed: " + e.getMessage());
        }
    }

    @Override
    public synchronized void close() throws IOException {
        fsync.shutdownNow();
        out.flush();
        channel.force(false);
        out.close();
    }

    /**
     * Counts the bytes the reader has consumed.
     *
     * <p>It must BE the buffered stream. If it sat below a buffer, it would count bytes that were
     * only read ahead into the buffer, and the truncation point would be wrong.
     */
    private static final class CountingInputStream extends BufferedInputStream {
        long count;

        CountingInputStream(InputStream in) {
            super(in, 64 * 1024);
        }

        @Override
        public synchronized int read() throws IOException {
            int b = super.read();
            if (b != -1) {
                count++;
            }
            return b;
        }

        @Override
        public synchronized int read(byte[] buf, int off, int len) throws IOException {
            int n = super.read(buf, off, len);
            if (n > 0) {
                count += n;
            }
            return n;
        }
    }
}

package dev.nadeemsheikh.miniredis;

import static org.junit.Assert.assertEquals;

import dev.nadeemsheikh.miniredis.command.CommandProcessor;
import dev.nadeemsheikh.miniredis.persistence.AppendOnlyFile;
import dev.nadeemsheikh.miniredis.resp.Reply;
import dev.nadeemsheikh.miniredis.store.Database;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class AppendOnlyFileTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private final AtomicLong clock = new AtomicLong(1_000_000);

    private CommandProcessor open(Path file, AppendOnlyFile[] holder) throws Exception {
        CommandProcessor p = new CommandProcessor(new Database(clock::get));
        holder[0] = AppendOnlyFile.loadAndOpen(file, p);
        p.setLog(holder[0]);
        return p;
    }

    private static Reply run(CommandProcessor p, String... args) {
        return p.execute(Arrays.asList(args));
    }

    @Test
    public void restartRestoresStateAndTtlDeadline() throws Exception {
        Path file = tmp.getRoot().toPath().resolve("appendonly.aof");
        AppendOnlyFile[] aof = new AppendOnlyFile[1];

        CommandProcessor first = open(file, aof);
        run(first, "SET", "name", "Nadeem");
        run(first, "RPUSH", "queue", "a", "b", "c");
        run(first, "LPOP", "queue");
        run(first, "HSET", "user:1", "city", "Udaipur");
        run(first, "SET", "session", "x", "EX", "60");
        run(first, "INCRBY", "visits", "5");
        run(first, "DEL", "name");
        aof[0].close();

        clock.addAndGet(30_000); // Restart 30 s later.
        CommandProcessor second = open(file, aof);
        assertEquals(Reply.NULL, run(second, "GET", "name"));
        assertEquals(Reply.array(java.util.List.of("b", "c")), run(second, "LRANGE", "queue", "0", "-1"));
        assertEquals(Reply.bulk("Udaipur"), run(second, "HGET", "user:1", "city"));
        assertEquals(Reply.bulk("5"), run(second, "GET", "visits"));
        // The TTL continues from the original deadline. It is NOT reset to 60 s.
        assertEquals(Reply.integer(30), run(second, "TTL", "session"));
        aof[0].close();
    }

    @Test
    public void truncatedTailIsIgnoredAndCut() throws Exception {
        Path file = tmp.getRoot().toPath().resolve("appendonly.aof");
        AppendOnlyFile[] aof = new AppendOnlyFile[1];
        CommandProcessor first = open(file, aof);
        run(first, "SET", "a", "1");
        aof[0].close();
        long goodSize = Files.size(file);
        Files.writeString(file, "*3\r\n$3\r\nSET\r\n$1\r\nb", StandardOpenOption.APPEND); // Crash mid-write.

        CommandProcessor second = open(file, aof);
        assertEquals(Reply.bulk("1"), run(second, "GET", "a"));
        assertEquals(Reply.NULL, run(second, "GET", "b"));
        assertEquals(goodSize, Files.size(file));
        run(second, "SET", "c", "3");
        aof[0].close();

        CommandProcessor third = open(file, aof);
        assertEquals(Reply.bulk("3"), run(third, "GET", "c"));
        aof[0].close();
    }
}

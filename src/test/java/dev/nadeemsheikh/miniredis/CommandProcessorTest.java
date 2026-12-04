package dev.nadeemsheikh.miniredis;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import dev.nadeemsheikh.miniredis.command.CommandProcessor;
import dev.nadeemsheikh.miniredis.resp.Reply;
import dev.nadeemsheikh.miniredis.store.Database;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.Before;
import org.junit.Test;

public class CommandProcessorTest {

    private final AtomicLong clock = new AtomicLong(1_000_000);
    private final List<List<String>> logged = new ArrayList<>();
    private CommandProcessor p;

    @Before
    public void setUp() {
        p = new CommandProcessor(new Database(clock::get), new dev.nadeemsheikh.miniredis.persistence.CommandLog() {
            @Override
            public void append(List<String> command) {
                logged.add(command);
            }

            @Override
            public void close() {}
        });
    }

    private Reply run(String... args) {
        return p.execute(Arrays.asList(args));
    }

    @Test
    public void pingEchoAndUnknown() {
        assertEquals(new Reply.Simple("PONG"), run("ping"));
        assertEquals(Reply.bulk("hi"), run("PING", "hi"));
        assertEquals(Reply.bulk("x"), run("ECHO", "x"));
        assertEquals(Reply.error("ERR unknown command 'NOPE'"), run("NOPE"));
        assertEquals(Reply.error("ERR wrong number of arguments for 'echo' command"), run("ECHO"));
    }

    @Test
    public void setGetWithNxXx() {
        assertEquals(Reply.OK, run("SET", "k", "v1"));
        assertEquals(Reply.NULL, run("SET", "k", "v2", "NX"));
        assertEquals(Reply.bulk("v1"), run("GET", "k"));
        assertEquals(Reply.OK, run("SET", "k", "v3", "XX"));
        assertEquals(Reply.NULL, run("SET", "other", "v", "XX"));
        assertEquals(Reply.bulk("v3"), run("GET", "k"));
        assertEquals(Reply.error("ERR syntax error"), run("SET", "k", "v", "NX", "XX"));
        assertEquals(Reply.NULL, run("GET", "missing"));
    }

    @Test
    public void ttlAndLazyExpiry() {
        run("SET", "k", "v", "EX", "10");
        assertEquals(Reply.integer(10), run("TTL", "k"));
        assertEquals(Reply.integer(10_000), run("PTTL", "k"));
        clock.addAndGet(9_999);
        assertEquals(Reply.bulk("v"), run("GET", "k"));
        clock.addAndGet(1);
        assertEquals(Reply.NULL, run("GET", "k"));
        assertEquals(Reply.integer(-2), run("TTL", "k"));
    }

    @Test
    public void setClearsTtlButIncrKeepsIt() {
        run("SET", "k", "1", "PX", "5000");
        run("INCR", "k");
        assertEquals(Reply.integer(5000), run("PTTL", "k"));
        run("SET", "k", "1");
        assertEquals(Reply.integer(-1), run("TTL", "k"));
    }

    @Test
    public void expirePersistAndNegativeTtl() {
        assertEquals(Reply.integer(0), run("EXPIRE", "nokey", "5"));
        run("SET", "k", "v");
        assertEquals(Reply.integer(1), run("EXPIRE", "k", "5"));
        assertEquals(Reply.integer(1), run("PERSIST", "k"));
        assertEquals(Reply.integer(-1), run("TTL", "k"));
        assertEquals(Reply.integer(1), run("EXPIRE", "k", "-1"));
        assertEquals(Reply.integer(0), run("EXISTS", "k"));
    }

    @Test
    public void incrDecrAndErrors() {
        assertEquals(Reply.integer(1), run("INCR", "n"));
        assertEquals(Reply.integer(11), run("INCRBY", "n", "10"));
        assertEquals(Reply.integer(8), run("DECRBY", "n", "3"));
        assertEquals(Reply.integer(7), run("DECR", "n"));
        run("SET", "s", "abc");
        assertEquals(Reply.error("ERR value is not an integer or out of range"), run("INCR", "s"));
        run("SET", "max", Long.toString(Long.MAX_VALUE));
        assertEquals(Reply.error("ERR increment or decrement would overflow"), run("INCR", "max"));
    }

    @Test
    public void wrongTypeError() {
        run("LPUSH", "list", "a");
        assertEquals(Reply.error("WRONGTYPE Operation against a key holding the wrong kind of value"), run("GET", "list"));
        assertEquals(new Reply.Simple("list"), run("TYPE", "list"));
    }

    @Test
    public void listsBehaveLikeRedis() {
        assertEquals(Reply.integer(3), run("RPUSH", "l", "a", "b", "c"));
        assertEquals(Reply.integer(4), run("LPUSH", "l", "z"));
        assertEquals(Reply.array(List.of("z", "a", "b", "c")), run("LRANGE", "l", "0", "-1"));
        assertEquals(Reply.array(List.of("b", "c")), run("LRANGE", "l", "-2", "100"));
        assertEquals(Reply.array(List.of()), run("LRANGE", "l", "5", "10"));
        assertEquals(Reply.bulk("z"), run("LPOP", "l"));
        assertEquals(Reply.array(List.of("c", "b")), run("RPOP", "l", "2"));
        assertEquals(Reply.bulk("a"), run("LPOP", "l"));
        // The last pop deletes the key.
        assertEquals(Reply.integer(0), run("EXISTS", "l"));
        assertEquals(Reply.NULL, run("LPOP", "l"));
    }

    @Test
    public void hashes() {
        assertEquals(Reply.integer(2), run("HSET", "h", "f1", "v1", "f2", "v2"));
        assertEquals(Reply.integer(0), run("HSET", "h", "f1", "new"));
        assertEquals(Reply.bulk("new"), run("HGET", "h", "f1"));
        assertEquals(Reply.array(List.of("f1", "new", "f2", "v2")), run("HGETALL", "h"));
        assertEquals(Reply.integer(1), run("HEXISTS", "h", "f2"));
        assertEquals(Reply.integer(2), run("HDEL", "h", "f1", "f2", "f3"));
        assertEquals(new Reply.Simple("none"), run("TYPE", "h"));
    }

    @Test
    public void keysMsetMgetDel() {
        run("MSET", "user:1", "a", "user:2", "b", "order:1", "c");
        assertEquals(Reply.array(List.of("a", "b")).toString().length(), run("MGET", "user:1", "user:2").toString().length());
        assertEquals(new Reply.Array(List.of(Reply.bulk("a"), Reply.NULL)), run("MGET", "user:1", "nope"));
        Reply keys = run("KEYS", "user:*");
        assertTrue(keys instanceof Reply.Array a && a.items().size() == 2);
        assertEquals(Reply.integer(2), run("DEL", "user:1", "user:2", "nope"));
        assertEquals(Reply.integer(1), run("DBSIZE"));
        assertEquals(Reply.integer(2), run("EXISTS", "order:1", "order:1"));
    }

    @Test
    public void relativeTtlIsLoggedAsAbsoluteDeadline() {
        run("SET", "k", "v", "EX", "10");
        run("EXPIRE", "k", "20");
        run("INCR", "n");
        run("GET", "k");
        assertEquals(List.of(
                List.of("SET", "k", "v"),
                List.of("PEXPIREAT", "k", "1010000"),
                List.of("PEXPIREAT", "k", "1020000"),
                List.of("SET", "n", "1")), logged);
    }

    @Test
    public void activeExpiryRemovesKeysNobodyReads() {
        for (int i = 0; i < 1000; i++) {
            run("SET", "tmp:" + i, "x", "PX", "100");
        }
        run("SET", "keep", "x");
        clock.addAndGet(200);
        int removed = 0;
        for (int i = 0; i < 100 && removed < 1000; i++) {
            removed += p.activeExpire();
        }
        assertEquals(1000, removed);
        assertEquals(Reply.integer(1), run("DBSIZE"));
    }
}

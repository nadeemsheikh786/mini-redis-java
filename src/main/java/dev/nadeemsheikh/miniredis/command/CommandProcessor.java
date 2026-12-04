package dev.nadeemsheikh.miniredis.command;

import dev.nadeemsheikh.miniredis.persistence.CommandLog;
import dev.nadeemsheikh.miniredis.resp.Reply;
import dev.nadeemsheikh.miniredis.store.Database;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Runs commands against the {@link Database}.
 *
 * <p>Like Redis, commands run one at a time: {@link #execute(List)} is synchronized, so every
 * command is atomic and the data structures need no locks of their own. Connections are read
 * on many threads, but only the short in-memory work happens under the lock.
 *
 * <p>Write commands are passed to the {@link CommandLog} in a form that replays to the same
 * state. Relative TTLs (EX, EXPIRE) are logged as an absolute PEXPIREAT, so a replay after a
 * restart does not give keys a fresh TTL.
 */
public final class CommandProcessor {

    private final Database db;
    private CommandLog log;
    private boolean replaying;

    public CommandProcessor(Database db, CommandLog log) {
        this.db = db;
        this.log = log;
    }

    public CommandProcessor(Database db) {
        this(db, CommandLog.NONE);
    }

    public synchronized void setLog(CommandLog log) {
        this.log = log;
    }

    /** Run one command. Never throws for user errors: they become error replies. */
    public synchronized Reply execute(List<String> args) {
        if (args.isEmpty()) {
            return Reply.error("ERR empty command");
        }
        String name = args.get(0).toUpperCase(Locale.ROOT);
        try {
            return dispatch(name, args);
        } catch (Database.WrongTypeException e) {
            return Reply.error(e.getMessage());
        } catch (CommandException e) {
            return Reply.error(e.getMessage());
        }
    }

    /** Replay commands from the AOF without logging them again. */
    public synchronized void replay(List<String> args) {
        replaying = true;
        try {
            Reply reply = execute(args);
            if (reply instanceof Reply.Error e) {
                throw new IllegalStateException("AOF replay failed for " + args.get(0) + ": " + e.message());
            }
        } finally {
            replaying = false;
        }
    }

    /** Run one active expiry cycle under the command lock. */
    public synchronized int activeExpire() {
        return db.activeExpireCycle(20);
    }

    private Reply dispatch(String name, List<String> a) {
        return switch (name) {
            case "PING" -> a.size() > 1 ? Reply.bulk(arg(a, 1)) : new Reply.Simple("PONG");
            case "ECHO" -> Reply.bulk(arity(a, 2, 2).get(1));
            case "SELECT" -> selectZero(a);
            case "COMMAND" -> new Reply.Array(List.of()); // redis-cli asks for command docs at start.
            case "CONFIG" -> new Reply.Array(List.of());  // redis-benchmark asks CONFIG GET save/appendonly.
            case "INFO" -> Reply.bulk("# Server\r\nredis_version:7.0.0-mini\r\n# Keyspace\r\ndb0:keys=" + db.size() + "\r\n");

            case "SET" -> set(a);
            case "GET" -> Reply.bulk(db.getString(arity(a, 2, 2).get(1)));
            case "GETDEL" -> getdel(a);
            case "MSET" -> mset(a);
            case "MGET" -> mget(a);
            case "APPEND" -> append(a);
            case "STRLEN" -> strlen(a);
            case "INCR" -> incrBy(a, 2, 1);
            case "DECR" -> incrBy(a, 2, -1);
            case "INCRBY" -> incrBy(a, 3, parseLong(arg(a, 2)));
            case "DECRBY" -> incrBy(a, 3, negate(parseLong(arg(a, 2))));

            case "DEL" -> del(a);
            case "EXISTS" -> exists(a);
            case "TYPE" -> new Reply.Simple(db.typeOf(arity(a, 2, 2).get(1)));
            case "KEYS" -> Reply.array(db.keys(arity(a, 2, 2).get(1)));
            case "DBSIZE" -> Reply.integer(db.size());
            case "FLUSHALL", "FLUSHDB" -> flushall(a);

            case "EXPIRE" -> expire(a, 1000L, false);
            case "PEXPIRE" -> expire(a, 1L, false);
            case "EXPIREAT" -> expire(a, 1000L, true);
            case "PEXPIREAT" -> expire(a, 1L, true);
            case "TTL" -> ttl(a, true);
            case "PTTL" -> ttl(a, false);
            case "PERSIST" -> persist(a);

            case "LPUSH" -> push(a, true);
            case "RPUSH" -> push(a, false);
            case "LPOP" -> pop(a, true);
            case "RPOP" -> pop(a, false);
            case "LLEN" -> llen(a);
            case "LRANGE" -> lrange(a);

            case "HSET" -> hset(a);
            case "HGET" -> hget(a);
            case "HDEL" -> hdel(a);
            case "HGETALL" -> hgetall(a);
            case "HLEN" -> hlen(a);
            case "HEXISTS" -> hexists(a);

            default -> Reply.error("ERR unknown command '" + a.get(0) + "'");
        };
    }

    // ------------------------------------------------------------------ strings

    private Reply set(List<String> a) {
        arity(a, 3, 8);
        String key = a.get(1);
        long expireAt = Database.NO_EXPIRY;
        boolean nx = false;
        boolean xx = false;
        for (int i = 3; i < a.size(); i++) {
            String opt = a.get(i).toUpperCase(Locale.ROOT);
            switch (opt) {
                case "NX" -> nx = true;
                case "XX" -> xx = true;
                case "EX", "PX", "EXAT", "PXAT" -> {
                    if (expireAt != Database.NO_EXPIRY || i + 1 >= a.size()) {
                        throw syntax();
                    }
                    long n = parseLong(a.get(++i));
                    if (n <= 0) {
                        throw new CommandException("ERR invalid expire time in 'set' command");
                    }
                    expireAt = switch (opt) {
                        case "EX" -> db.now() + Math.multiplyExact(n, 1000L);
                        case "PX" -> db.now() + n;
                        case "EXAT" -> Math.multiplyExact(n, 1000L);
                        default -> n;
                    };
                }
                default -> throw syntax();
            }
        }
        if (nx && xx) {
            throw syntax();
        }
        boolean exists = db.exists(key);
        if ((nx && exists) || (xx && !exists)) {
            return Reply.NULL;
        }
        db.put(key, a.get(2));
        log(List.of("SET", key, a.get(2)));
        if (expireAt != Database.NO_EXPIRY) {
            db.expireAt(key, expireAt);
            log(List.of("PEXPIREAT", key, Long.toString(expireAt)));
        }
        return Reply.OK;
    }

    private Reply getdel(List<String> a) {
        String key = arity(a, 2, 2).get(1);
        String value = db.getString(key);
        if (value != null) {
            db.remove(key);
            log(List.of("DEL", key));
        }
        return Reply.bulk(value);
    }

    private Reply mset(List<String> a) {
        if (a.size() < 3 || a.size() % 2 == 0) {
            throw wrongArgs(a);
        }
        for (int i = 1; i < a.size(); i += 2) {
            db.put(a.get(i), a.get(i + 1));
        }
        log(a);
        return Reply.OK;
    }

    private Reply mget(List<String> a) {
        arity(a, 2, Integer.MAX_VALUE);
        List<Reply> values = new ArrayList<>();
        for (int i = 1; i < a.size(); i++) {
            Object v = db.get(a.get(i));
            values.add(v instanceof String s ? Reply.bulk(s) : Reply.NULL); // MGET returns nil for other types.
        }
        return new Reply.Array(values);
    }

    private Reply append(List<String> a) {
        String key = arity(a, 3, 3).get(1);
        String old = db.getString(key);
        String value = old == null ? a.get(2) : old + a.get(2);
        db.replaceKeepTtl(key, value);
        log(a);
        return Reply.integer(value.length());
    }

    private Reply strlen(List<String> a) {
        String value = db.getString(arity(a, 2, 2).get(1));
        return Reply.integer(value == null ? 0 : value.length());
    }

    private Reply incrBy(List<String> a, int size, long delta) {
        String key = arity(a, size, size).get(1);
        String old = db.getString(key);
        long current;
        try {
            current = old == null ? 0 : Long.parseLong(old);
        } catch (NumberFormatException e) {
            throw new CommandException("ERR value is not an integer or out of range");
        }
        long next;
        try {
            next = Math.addExact(current, delta);
        } catch (ArithmeticException e) {
            throw new CommandException("ERR increment or decrement would overflow");
        }
        db.replaceKeepTtl(key, Long.toString(next));
        log(List.of("SET", key, Long.toString(next)));
        long expireAt = db.expireAtOf(key);
        if (expireAt != Database.NO_EXPIRY) {
            // SET in the log clears the TTL on replay, so restore it.
            log(List.of("PEXPIREAT", key, Long.toString(expireAt)));
        }
        return Reply.integer(next);
    }

    // ------------------------------------------------------------------ keys

    private Reply del(List<String> a) {
        arity(a, 2, Integer.MAX_VALUE);
        int count = 0;
        for (int i = 1; i < a.size(); i++) {
            if (db.exists(a.get(i)) && db.remove(a.get(i))) {
                count++;
            }
        }
        if (count > 0) {
            log(a);
        }
        return Reply.integer(count);
    }

    private Reply exists(List<String> a) {
        arity(a, 2, Integer.MAX_VALUE);
        int count = 0;
        for (int i = 1; i < a.size(); i++) {
            if (db.exists(a.get(i))) {
                count++; // EXISTS k k counts twice, like Redis.
            }
        }
        return Reply.integer(count);
    }

    private Reply flushall(List<String> a) {
        db.clear();
        log(List.of("FLUSHALL"));
        return Reply.OK;
    }

    private Reply selectZero(List<String> a) {
        if (!"0".equals(arity(a, 2, 2).get(1))) {
            return Reply.error("ERR DB index is out of range");
        }
        return Reply.OK;
    }

    // ------------------------------------------------------------------ expiry

    private Reply expire(List<String> a, long unitMillis, boolean absolute) {
        String key = arity(a, 3, 3).get(1);
        long n = parseLong(a.get(2));
        long expireAt;
        try {
            expireAt = absolute ? Math.multiplyExact(n, unitMillis) : Math.addExact(db.now(), Math.multiplyExact(n, unitMillis));
        } catch (ArithmeticException e) {
            throw new CommandException("ERR invalid expire time in '" + a.get(0).toLowerCase(Locale.ROOT) + "' command");
        }
        if (!db.expireAt(key, expireAt)) {
            return Reply.integer(0);
        }
        log(db.exists(key) ? List.of("PEXPIREAT", key, Long.toString(expireAt)) : List.of("DEL", key));
        return Reply.integer(1);
    }

    private Reply ttl(List<String> a, boolean seconds) {
        long pttl = db.pttl(arity(a, 2, 2).get(1));
        if (pttl < 0 || !seconds) {
            return Reply.integer(pttl);
        }
        return Reply.integer((pttl + 500) / 1000); // Redis rounds to the nearest second.
    }

    private Reply persist(List<String> a) {
        String key = arity(a, 2, 2).get(1);
        boolean changed = db.persist(key);
        if (changed) {
            log(a);
        }
        return Reply.integer(changed ? 1 : 0);
    }

    // ------------------------------------------------------------------ lists

    private Reply push(List<String> a, boolean left) {
        String key = arity(a, 3, Integer.MAX_VALUE).get(1);
        ArrayDeque<String> list = db.getList(key, true);
        for (int i = 2; i < a.size(); i++) {
            if (left) {
                list.addFirst(a.get(i));
            } else {
                list.addLast(a.get(i));
            }
        }
        log(a);
        return Reply.integer(list.size());
    }

    private Reply pop(List<String> a, boolean left) {
        String key = arity(a, 2, 3).get(1);
        ArrayDeque<String> list = db.getList(key, false);
        if (a.size() == 2) {
            if (list == null) {
                return Reply.NULL;
            }
            String value = left ? list.pollFirst() : list.pollLast();
            db.deleteIfEmpty(key);
            log(a);
            return Reply.bulk(value);
        }
        long count = parseLong(a.get(2));
        if (count < 0) {
            throw new CommandException("ERR value is out of range, must be positive");
        }
        if (list == null) {
            return Reply.NULL;
        }
        List<String> values = new ArrayList<>();
        for (long i = 0; i < count && !list.isEmpty(); i++) {
            values.add(left ? list.pollFirst() : list.pollLast());
        }
        db.deleteIfEmpty(key);
        if (!values.isEmpty()) {
            log(a);
        }
        return Reply.array(values);
    }

    private Reply llen(List<String> a) {
        ArrayDeque<String> list = db.getList(arity(a, 2, 2).get(1), false);
        return Reply.integer(list == null ? 0 : list.size());
    }

    private Reply lrange(List<String> a) {
        ArrayDeque<String> list = db.getList(arity(a, 4, 4).get(1), false);
        if (list == null) {
            return Reply.array(List.of());
        }
        int size = list.size();
        long start = parseLong(a.get(2));
        long stop = parseLong(a.get(3));
        if (start < 0) {
            start = Math.max(0, size + start);
        }
        if (stop < 0) {
            stop = size + stop;
        }
        stop = Math.min(stop, size - 1L);
        if (start > stop) {
            return Reply.array(List.of());
        }
        List<String> result = new ArrayList<>((int) (stop - start + 1));
        Iterator<String> it = list.iterator();
        for (long i = 0; i <= stop; i++) {
            String v = it.next();
            if (i >= start) {
                result.add(v);
            }
        }
        return Reply.array(result);
    }

    // ------------------------------------------------------------------ hashes

    private Reply hset(List<String> a) {
        if (a.size() < 4 || a.size() % 2 != 0) {
            throw wrongArgs(a);
        }
        LinkedHashMap<String, String> hash = db.getHash(a.get(1), true);
        int added = 0;
        for (int i = 2; i < a.size(); i += 2) {
            if (hash.put(a.get(i), a.get(i + 1)) == null) {
                added++;
            }
        }
        log(a);
        return Reply.integer(added);
    }

    private Reply hget(List<String> a) {
        LinkedHashMap<String, String> hash = db.getHash(arity(a, 3, 3).get(1), false);
        return Reply.bulk(hash == null ? null : hash.get(a.get(2)));
    }

    private Reply hdel(List<String> a) {
        String key = arity(a, 3, Integer.MAX_VALUE).get(1);
        LinkedHashMap<String, String> hash = db.getHash(key, false);
        if (hash == null) {
            return Reply.integer(0);
        }
        int removed = 0;
        for (int i = 2; i < a.size(); i++) {
            if (hash.remove(a.get(i)) != null) {
                removed++;
            }
        }
        db.deleteIfEmpty(key);
        if (removed > 0) {
            log(a);
        }
        return Reply.integer(removed);
    }

    private Reply hgetall(List<String> a) {
        LinkedHashMap<String, String> hash = db.getHash(arity(a, 2, 2).get(1), false);
        List<String> flat = new ArrayList<>();
        if (hash != null) {
            for (Map.Entry<String, String> e : hash.entrySet()) {
                flat.add(e.getKey());
                flat.add(e.getValue());
            }
        }
        return Reply.array(flat);
    }

    private Reply hlen(List<String> a) {
        LinkedHashMap<String, String> hash = db.getHash(arity(a, 2, 2).get(1), false);
        return Reply.integer(hash == null ? 0 : hash.size());
    }

    private Reply hexists(List<String> a) {
        LinkedHashMap<String, String> hash = db.getHash(arity(a, 3, 3).get(1), false);
        return Reply.integer(hash != null && hash.containsKey(a.get(2)) ? 1 : 0);
    }

    // ------------------------------------------------------------------ helpers

    private void log(List<String> command) {
        if (replaying) {
            return;
        }
        try {
            log.append(command);
        } catch (IOException e) {
            throw new UncheckedIOException("AOF write failed", e);
        }
    }

    private static List<String> arity(List<String> a, int min, int max) {
        if (a.size() < min || a.size() > max) {
            throw wrongArgs(a);
        }
        return a;
    }

    private static String arg(List<String> a, int index) {
        if (index >= a.size()) {
            throw wrongArgs(a);
        }
        return a.get(index);
    }

    private static long parseLong(String text) {
        try {
            return Long.parseLong(text);
        } catch (NumberFormatException e) {
            throw new CommandException("ERR value is not an integer or out of range");
        }
    }

    private static long negate(long value) {
        if (value == Long.MIN_VALUE) {
            throw new CommandException("ERR decrement would overflow");
        }
        return -value;
    }

    private static CommandException wrongArgs(List<String> a) {
        return new CommandException("ERR wrong number of arguments for '" + a.get(0).toLowerCase(Locale.ROOT) + "' command");
    }

    private static CommandException syntax() {
        return new CommandException("ERR syntax error");
    }

    /** A user error that becomes an error reply. */
    static final class CommandException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        CommandException(String message) {
            super(message, null, false, false);
        }
    }
}

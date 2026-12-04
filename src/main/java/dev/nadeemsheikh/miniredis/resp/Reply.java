package dev.nadeemsheikh.miniredis.resp;

import java.util.List;

/** A RESP2 reply. Sealed so the writer can handle every case with an exhaustive switch. */
public sealed interface Reply {

    Reply OK = new Simple("OK");
    Reply NULL = new NullBulk();

    record Simple(String text) implements Reply {}

    record Error(String message) implements Reply {}

    record Int(long value) implements Reply {}

    record Bulk(String value) implements Reply {}

    record NullBulk() implements Reply {}

    record Array(List<Reply> items) implements Reply {}

    static Reply error(String message) {
        return new Error(message);
    }

    static Reply bulk(String value) {
        return value == null ? NULL : new Bulk(value);
    }

    static Reply integer(long value) {
        return new Int(value);
    }

    static Reply array(List<String> values) {
        return new Array(values.stream().map(Reply::bulk).toList());
    }
}

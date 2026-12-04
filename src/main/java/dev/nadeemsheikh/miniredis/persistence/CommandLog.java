package dev.nadeemsheikh.miniredis.persistence;

import java.io.IOException;
import java.util.List;

/** Receives every write command after it ran, in the form that replays to the same state. */
public interface CommandLog extends AutoCloseable {

    CommandLog NONE = new CommandLog() {
        @Override
        public void append(List<String> command) {}

        @Override
        public void close() {}
    };

    void append(List<String> command) throws IOException;

    @Override
    void close() throws IOException;
}

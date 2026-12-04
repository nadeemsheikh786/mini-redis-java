package dev.nadeemsheikh.miniredis;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;

import dev.nadeemsheikh.miniredis.resp.Reply;
import dev.nadeemsheikh.miniredis.resp.RespReader;
import dev.nadeemsheikh.miniredis.resp.RespWriter;
import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.Test;

public class RespTest {

    private static RespReader reader(String text) {
        return new RespReader(new ByteArrayInputStream(text.getBytes(StandardCharsets.ISO_8859_1)));
    }

    @Test
    public void readsArrayOfBulkStrings() throws IOException {
        assertEquals(List.of("SET", "key", "hello world"),
                reader("*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$11\r\nhello world\r\n").readCommand());
    }

    @Test
    public void readsInlineCommand() throws IOException {
        assertEquals(List.of("PING"), reader("PING\r\n").readCommand());
        assertEquals(List.of("SET", "a", "1"), reader("SET  a 1\r\n").readCommand());
    }

    @Test
    public void readsPipelinedCommandsAndEnd() throws IOException {
        RespReader r = reader("*1\r\n$4\r\nPING\r\n*2\r\n$4\r\nECHO\r\n$0\r\n\r\n");
        assertEquals(List.of("PING"), r.readCommand());
        assertEquals(List.of("ECHO", ""), r.readCommand());
        assertNull(r.readCommand());
    }

    @Test
    public void bulkStringsAreBinarySafe() throws IOException {
        byte[] payload = {0, (byte) 0xff, '\r', '\n', (byte) 0x80};
        byte[] encoded = RespWriter.encodeCommand(List.of("SET", "k", new String(payload, StandardCharsets.ISO_8859_1)));
        List<String> cmd = new RespReader(new ByteArrayInputStream(encoded)).readCommand();
        assertArrayEquals(payload, cmd.get(2).getBytes(StandardCharsets.ISO_8859_1));
    }

    @Test
    public void rejectsBadInput() {
        assertThrows(RespReader.ProtocolException.class, () -> reader("*1\r\n+PING\r\n").readCommand());
        assertThrows(RespReader.ProtocolException.class, () -> reader("*x\r\n").readCommand());
        assertThrows(RespReader.ProtocolException.class, () -> reader("*1\r\n$4\r\nPINGXX").readCommand());
        assertThrows(EOFException.class, () -> reader("*1\r\n$4\r\nPING").readCommand());
        assertThrows(EOFException.class, () -> reader("*2\r\n$4\r\nPING\r\n").readCommand());
    }

    @Test
    public void writesEveryReplyType() {
        assertEquals("+OK\r\n", text(Reply.OK));
        // CR and LF are not allowed inside an error line; each becomes a space.
        assertEquals("-ERR bad  thing\r\n", text(Reply.error("ERR bad\r\nthing")));
        assertEquals(":42\r\n", text(Reply.integer(42)));
        assertEquals("$5\r\nhello\r\n", text(Reply.bulk("hello")));
        assertEquals("$-1\r\n", text(Reply.NULL));
        assertEquals("*2\r\n$1\r\na\r\n$-1\r\n", text(new Reply.Array(List.of(Reply.bulk("a"), Reply.NULL))));
    }

    private static String text(Reply reply) {
        return new String(RespWriter.encode(reply), StandardCharsets.ISO_8859_1);
    }
}

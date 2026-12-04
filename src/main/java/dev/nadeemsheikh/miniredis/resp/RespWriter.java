package dev.nadeemsheikh.miniredis.resp;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

/** Encodes replies and commands in RESP2. */
public final class RespWriter {

    private static final byte[] CRLF = {'\r', '\n'};

    private RespWriter() {}

    public static void write(Reply reply, OutputStream out) throws IOException {
        switch (reply) {
            case Reply.Simple s -> line(out, '+', oneLine(s.text()));
            case Reply.Error e -> line(out, '-', oneLine(e.message()));
            case Reply.Int i -> line(out, ':', Long.toString(i.value()));
            case Reply.NullBulk n -> line(out, '$', "-1");
            case Reply.Bulk b -> bulk(out, b.value());
            case Reply.Array a -> {
                line(out, '*', Integer.toString(a.items().size()));
                for (Reply item : a.items()) {
                    write(item, out);
                }
            }
        }
    }

    public static byte[] encode(Reply reply) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            write(reply, out);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
        return out.toByteArray();
    }

    /** Encode a command as an array of bulk strings, the format clients send and the AOF stores. */
    public static byte[] encodeCommand(List<String> args) {
        return encode(new Reply.Array(args.stream().map(a -> (Reply) new Reply.Bulk(a)).toList()));
    }

    private static void bulk(OutputStream out, String value) throws IOException {
        byte[] data = value.getBytes(StandardCharsets.ISO_8859_1);
        line(out, '$', Integer.toString(data.length));
        out.write(data);
        out.write(CRLF);
    }

    /** Simple strings and errors cannot contain CR or LF. */
    private static String oneLine(String text) {
        return text.replace('\r', ' ').replace('\n', ' ');
    }

    private static void line(OutputStream out, char prefix, String text) throws IOException {
        out.write(prefix);
        out.write(text.getBytes(StandardCharsets.ISO_8859_1));
        out.write(CRLF);
    }
}

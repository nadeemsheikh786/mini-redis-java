package dev.nadeemsheikh.miniredis.resp;

import java.io.BufferedInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Reads client commands in RESP2: an array of bulk strings ("*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n"),
 * or an inline command ("PING\r\n") as sent by telnet.
 *
 * <p>Values are decoded as ISO-8859-1. That maps every byte to one char, so the server stays
 * binary safe even though it stores Java strings.
 */
public final class RespReader {

    /** Same limit as Redis' default proto-max-bulk-len. */
    static final int MAX_BULK = 512 * 1024 * 1024;
    static final int MAX_ARRAY = 1024 * 1024;

    private final InputStream in;

    public RespReader(InputStream in) {
        this.in = in instanceof BufferedInputStream ? in : new BufferedInputStream(in);
    }

    /**
     * Read the next command.
     *
     * @return the arguments, or null at a clean end of stream
     * @throws ProtocolException for malformed input
     */
    public List<String> readCommand() throws IOException {
        int first = in.read();
        if (first == -1) {
            return null;
        }
        if (first == '*') {
            long count = parseLong(readLine());
            if (count < 0 || count > MAX_ARRAY) {
                throw new ProtocolException("invalid multibulk length");
            }
            List<String> args = new ArrayList<>((int) count);
            for (int i = 0; i < count; i++) {
                args.add(readBulk());
            }
            return args;
        }
        // Inline command: the first byte is part of the line.
        String line = (char) first + readLine();
        List<String> args = new ArrayList<>();
        for (String part : line.trim().split("\\s+")) {
            if (!part.isEmpty()) {
                args.add(part);
            }
        }
        return args;
    }

    private String readBulk() throws IOException {
        int marker = in.read();
        if (marker == -1) {
            throw new EOFException("unexpected end of stream");
        }
        if (marker != '$') {
            throw new ProtocolException("expected '$', got '" + (char) marker + "'");
        }
        long length = parseLong(readLine());
        if (length < 0 || length > MAX_BULK) {
            throw new ProtocolException("invalid bulk length");
        }
        byte[] data = in.readNBytes((int) length);
        if (data.length != length) {
            throw new EOFException("unexpected end of stream");
        }
        int cr = in.read();
        int lf = in.read();
        if (cr == -1 || lf == -1) {
            throw new EOFException("unexpected end of stream");
        }
        if (cr != '\r' || lf != '\n') {
            throw new ProtocolException("bulk string not terminated by CRLF");
        }
        return new String(data, StandardCharsets.ISO_8859_1);
    }

    /** Read up to CRLF, without the CRLF. */
    private String readLine() throws IOException {
        StringBuilder sb = new StringBuilder();
        while (true) {
            int b = in.read();
            if (b == -1) {
                throw new EOFException("unexpected end of stream");
            }
            if (b == '\r') {
                if (in.read() != '\n') {
                    throw new ProtocolException("expected LF after CR");
                }
                return sb.toString();
            }
            if (sb.length() > 64 * 1024) {
                throw new ProtocolException("line too long");
            }
            sb.append((char) b);
        }
    }

    private static long parseLong(String text) throws ProtocolException {
        try {
            return Long.parseLong(text);
        } catch (NumberFormatException e) {
            throw new ProtocolException("invalid number '" + text + "'");
        }
    }

    /** Malformed RESP input. The server answers with an error and closes the connection, like Redis. */
    public static final class ProtocolException extends IOException {
        private static final long serialVersionUID = 1L;

        public ProtocolException(String message) {
            super("Protocol error: " + message);
        }
    }
}

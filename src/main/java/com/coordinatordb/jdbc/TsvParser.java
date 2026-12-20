package com.coordinatordb.jdbc;

import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Byte-accurate parser for CoordinatorDB's {@code tsv_with_column_names_and_types} format.
 *
 * <p>Mirrors {@code coordinator-output/src/tsv.rs}:
 * <ul>
 *   <li>Fields are separated by {@code 0x09} ({@code '\t'}) and rows strictly by {@code 0x0A} ({@code '\n'},
 *       stripping optional trailing {@code 0x0D}). Never splits on bare {@code '\r'} inside fields.</li>
 *   <li>{@code \N} denotes SQL {@code NULL}; literal {@code \N} is encoded as {@code \\N}.</li>
 *   <li>Escape sequences: {@code \0}, {@code \b}, {@code \t}, {@code \n}, {@code \f}, {@code \r},
 *       {@code \\}, and (for headers and {@code String}/{@code FixedString} columns) {@code \'}.</li>
 *   <li>Preserves arbitrary non-UTF-8 and NUL bytes losslessly in {@code byte[]} cells.</li>
 * </ul>
 */
final class TsvParser {

    private TsvParser() {
    }

    /**
     * Streaming byte-level line reader over an {@link InputStream}. Splits strictly on {@code 0x0A},
     * strips optional trailing {@code 0x0D}, and drains up to {@code maxDrainBytes} on close so
     * short responses return their HTTP/1.1 keep-alive socket cleanly to the pool.
     */
    static final class ByteLineReader implements Closeable {
        private final InputStream in;
        private final byte[] buf = new byte[64 * 1024];
        private int pos = 0;
        private int limit = 0;
        private boolean eof = false;
        private boolean closed = false;

        ByteLineReader(InputStream in) {
            this.in = in;
        }

        boolean isEof() {
            return eof;
        }

        byte[] readLine() throws IOException {
            if (eof || closed) {
                return null;
            }
            ByteArrayOutputStream out = null;
            while (true) {
                if (pos >= limit) {
                    int n = in.read(buf, 0, buf.length);
                    if (n < 0) {
                        eof = true;
                        if (out == null || out.size() == 0) {
                            return null;
                        }
                        return stripTrailingCR(out.toByteArray());
                    }
                    pos = 0;
                    limit = n;
                }
                for (int i = pos; i < limit; i++) {
                    if (buf[i] == '\n') {
                        int segLen = i - pos;
                        byte[] line;
                        if (out == null) {
                            int trimmedLen = (segLen > 0 && buf[pos + segLen - 1] == '\r') ? segLen - 1 : segLen;
                            line = Arrays.copyOfRange(buf, pos, pos + trimmedLen);
                        } else {
                            out.write(buf, pos, segLen);
                            line = stripTrailingCR(out.toByteArray());
                        }
                        pos = i + 1;
                        return line;
                    }
                }
                if (out == null) {
                    out = new ByteArrayOutputStream(Math.max(256, limit - pos));
                }
                out.write(buf, pos, limit - pos);
                pos = limit;
            }
        }

        void closeWithDrain(int maxDrainBytes) throws IOException {
            if (closed) {
                return;
            }
            closed = true;
            try {
                if (!eof && maxDrainBytes > 0) {
                    int drained = Math.max(0, limit - pos);
                    byte[] scratch = new byte[512];
                    while (drained <= maxDrainBytes) {
                        int n = in.read(scratch, 0, Math.min(scratch.length, maxDrainBytes - drained + 1));
                        if (n < 0) {
                            eof = true;
                            break;
                        }
                        drained += n;
                    }
                }
            } catch (IOException ignored) {
                // Best-effort keep-alive drain.
            } finally {
                in.close();
            }
        }

        @Override
        public void close() throws IOException {
            closeWithDrain(eof ? 0 : 512);
        }

        private static byte[] stripTrailingCR(byte[] line) {
            if (line.length > 0 && line[line.length - 1] == '\r') {
                return Arrays.copyOf(line, line.length - 1);
            }
            return line;
        }
    }

    /** Split a raw-byte header line (column names or SQL types) and unescape every cell. */
    static String[] parseHeaderLineBytes(byte[] line) {
        List<byte[]> rawFields = splitTabsBytes(line);
        String[] result = new String[rawFields.size()];
        for (int i = 0; i < rawFields.size(); i++) {
            result[i] = new String(unescapeBytes(rawFields.get(i), true), StandardCharsets.UTF_8);
        }
        return result;
    }

    /**
     * Split a raw-byte data row into unescaped byte-array cells ({@code null} for {@code \N}),
     * rejecting truncated lines instead of silently padding with {@code null}.
     */
    static byte[][] parseDataLineBytes(byte[] line, CoordinatorColumnType[] columnTypes) throws SQLException {
        List<byte[]> rawFields = splitTabsBytes(line);
        int expected = columnTypes.length;
        if (rawFields.size() < expected) {
            throw new SQLException(
                    "Truncated TSV row: expected " + expected + " columns, got " + rawFields.size(),
                    "08006"
            );
        }
        byte[][] result = new byte[expected][];
        for (int i = 0; i < expected; i++) {
            byte[] cell = rawFields.get(i);
            if (cell.length == 2 && cell[0] == '\\' && cell[1] == 'N') {
                result[i] = null;
            } else {
                result[i] = unescapeBytes(cell, columnTypes[i].isStringTsvValue());
            }
        }
        return result;
    }

    static List<byte[]> splitTabsBytes(byte[] line) {
        List<byte[]> fields = new ArrayList<>();
        int start = 0;
        for (int i = 0; i < line.length; i++) {
            if (line[i] == '\t') {
                fields.add(Arrays.copyOfRange(line, start, i));
                start = i + 1;
            }
        }
        fields.add(Arrays.copyOfRange(line, start, line.length));
        return fields;
    }

    static byte[] unescapeBytes(byte[] raw, boolean unescapeSingleQuote) {
        boolean hasBackslash = false;
        for (byte b : raw) {
            if (b == '\\') {
                hasBackslash = true;
                break;
            }
        }
        if (!hasBackslash) {
            return raw;
        }
        byte[] out = new byte[raw.length];
        int w = 0;
        for (int i = 0; i < raw.length; i++) {
            byte b = raw[i];
            if (b == '\\' && i + 1 < raw.length) {
                byte next = raw[i + 1];
                switch (next) {
                    case '0':
                        out[w++] = 0;
                        i++;
                        continue;
                    case 'b':
                        out[w++] = '\b';
                        i++;
                        continue;
                    case 't':
                        out[w++] = '\t';
                        i++;
                        continue;
                    case 'n':
                        out[w++] = '\n';
                        i++;
                        continue;
                    case 'f':
                        out[w++] = '\f';
                        i++;
                        continue;
                    case 'r':
                        out[w++] = '\r';
                        i++;
                        continue;
                    case '\\':
                        out[w++] = '\\';
                        i++;
                        continue;
                    case '\'':
                        if (unescapeSingleQuote) {
                            out[w++] = '\'';
                            i++;
                            continue;
                        }
                        break;
                    default:
                        break;
                }
            }
            out[w++] = b;
        }
        return w == out.length ? out : Arrays.copyOf(out, w);
    }

    /** Split a String header line (kept for unit & conformance tests). */
    static String[] parseHeaderLine(String line) {
        return parseHeaderLineBytes(line.getBytes(StandardCharsets.UTF_8));
    }

    /** Split a String data row (kept for unit tests). */
    static String[] parseDataLine(String line, CoordinatorColumnType[] columnTypes) {
        List<String> rawFields = splitTabs(line);
        int expected = columnTypes.length;
        String[] result = new String[expected];
        int limit = Math.min(rawFields.size(), expected);
        for (int i = 0; i < limit; i++) {
            String cell = rawFields.get(i);
            if ("\\N".equals(cell)) {
                result[i] = null;
            } else {
                result[i] = unescape(cell, columnTypes[i].isStringTsvValue());
            }
        }
        return result;
    }

    static List<String> splitTabs(String line) {
        List<String> fields = new ArrayList<>();
        int start = 0;
        int len = line.length();
        for (int i = 0; i < len; i++) {
            if (line.charAt(i) == '\t') {
                fields.add(line.substring(start, i));
                start = i + 1;
            }
        }
        fields.add(line.substring(start));
        return fields;
    }

    static String unescape(String text, boolean unescapeSingleQuote) {
        return new String(unescapeBytes(text.getBytes(StandardCharsets.UTF_8), unescapeSingleQuote), StandardCharsets.UTF_8);
    }
}

package com.coordinatordb.jdbc;

import java.util.ArrayList;
import java.util.List;

/**
 * Exact parser for CoordinatorDB's {@code tsv_with_column_names_and_types} format.
 *
 * <p>Mirrors {@code coordinator-output/src/tsv.rs}:
 * <ul>
 *   <li>Fields are separated by {@code '\t'} and rows by {@code '\n'}.</li>
 *   <li>{@code \N} denotes SQL {@code NULL}; literal {@code \N} is encoded as {@code \\N}.</li>
 *   <li>Escape sequences: {@code \0}, {@code \b}, {@code \t}, {@code \n}, {@code \f}, {@code \r},
 *       {@code \\}, and (for headers and {@code String}/{@code FixedString} columns) {@code \'}.</li>
 * </ul>
 */
final class TsvParser {

    private TsvParser() {
    }

    /**
     * Split a header line (column names or column types) and unescape every cell.
     */
    static String[] parseHeaderLine(String line) {
        List<String> rawFields = splitTabs(line);
        String[] result = new String[rawFields.size()];
        for (int i = 0; i < rawFields.size(); i++) {
            result[i] = unescape(rawFields.get(i), true);
        }
        return result;
    }

    /**
     * Split a data row into column values ({@code null} for {@code \N}), using each column's
     * type metadata to mirror {@code push_tsv_escaped(..., is_string_value(ty))}.
     */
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
        int backslash = text.indexOf('\\');
        if (backslash < 0) {
            return text;
        }
        StringBuilder sb = new StringBuilder(text.length());
        int len = text.length();
        int i = 0;
        while (i < len) {
            char c = text.charAt(i);
            if (c == '\\' && i + 1 < len) {
                char next = text.charAt(i + 1);
                switch (next) {
                    case '0':
                        sb.append('\0');
                        i += 2;
                        continue;
                    case 'b':
                        sb.append('\b');
                        i += 2;
                        continue;
                    case 't':
                        sb.append('\t');
                        i += 2;
                        continue;
                    case 'n':
                        sb.append('\n');
                        i += 2;
                        continue;
                    case 'f':
                        sb.append('\f');
                        i += 2;
                        continue;
                    case 'r':
                        sb.append('\r');
                        i += 2;
                        continue;
                    case '\\':
                        sb.append('\\');
                        i += 2;
                        continue;
                    case '\'':
                        if (unescapeSingleQuote) {
                            sb.append('\'');
                            i += 2;
                            continue;
                        }
                        break;
                    default:
                        break;
                }
            }
            sb.append(c);
            i++;
        }
        return sb.toString();
    }
}

package com.coordinatordb.jdbc;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * Build-time version metadata for the CoordinatorDB JDBC driver.
 */
final class CoordinatorVersion {

    static final String DRIVER_NAME = "CoordinatorDB JDBC Driver";
    static final String VERSION;
    static final int MAJOR;
    static final int MINOR;

    static {
        String ver = "0.1.0";
        try (InputStream in = CoordinatorVersion.class.getResourceAsStream("/coordinatordb-jdbc.properties")) {
            if (in != null) {
                Properties props = new Properties();
                props.load(in);
                String loaded = props.getProperty("version");
                if (loaded != null && !loaded.isBlank() && !loaded.startsWith("${")) {
                    ver = loaded.trim();
                }
            }
        } catch (IOException ignored) {
            // Fall back to default version string.
        }
        VERSION = ver;
        int[] parsed = parseMajorMinor(ver);
        MAJOR = parsed[0];
        MINOR = parsed[1];
    }

    private CoordinatorVersion() {
    }

    static int[] parseMajorMinor(String version) {
        if (version == null || version.isBlank()) {
            return new int[]{0, 0};
        }
        String clean = version.trim();
        if (clean.startsWith("v") || clean.startsWith("V")) {
            clean = clean.substring(1);
        }
        int dash = clean.indexOf('-');
        if (dash >= 0) {
            clean = clean.substring(0, dash);
        }
        String[] parts = clean.split("\\.");
        int major = parts.length > 0 ? parseIntSafe(parts[0]) : 0;
        int minor = parts.length > 1 ? parseIntSafe(parts[1]) : 0;
        return new int[]{major, minor};
    }

    private static int parseIntSafe(String text) {
        try {
            return Integer.parseInt(text.trim());
        } catch (NumberFormatException e) {
            return 0;
        }
    }
}

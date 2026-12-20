package com.coordinatordb.jdbc;

import java.time.Duration;
import java.util.Objects;

/**
 * Immutable result of a {@link CoordinatorConnection#ping()} or
 * {@link CoordinatorConnection#ping(int)} health check against CoordinatorDB.
 */
public final class PingResult {

    private final boolean ok;
    private final String message;
    private final Duration latency;
    private final String endpoint;

    public PingResult(boolean ok, String message, Duration latency, String endpoint) {
        this.ok = ok;
        this.message = Objects.requireNonNull(message, "message");
        this.latency = Objects.requireNonNull(latency, "latency");
        this.endpoint = Objects.requireNonNull(endpoint, "endpoint");
    }

    public boolean isOk() {
        return ok;
    }

    public String getMessage() {
        return message;
    }

    public Duration getLatency() {
        return latency;
    }

    public long getLatencyMillis() {
        return latency.toMillis();
    }

    public String getEndpoint() {
        return endpoint;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof PingResult)) {
            return false;
        }
        PingResult that = (PingResult) o;
        return ok == that.ok
                && message.equals(that.message)
                && latency.equals(that.latency)
                && endpoint.equals(that.endpoint);
    }

    @Override
    public int hashCode() {
        return Objects.hash(ok, message, latency, endpoint);
    }

    @Override
    public String toString() {
        return "PingResult{"
                + "ok=" + ok
                + ", message='" + message + '\''
                + ", latency=" + latency
                + ", endpoint='" + endpoint + '\''
                + '}';
    }
}

package com.sandp.lastvaluepriceservice.beans;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable price record.
 * 'payload' is intentionally opaque to the service.
 */
public final class PriceRecord {

    private final String id;
    private final Instant asOf;
    private final Map<String, Object> payload;

    public PriceRecord(String id, Instant asOf, Map<String, Object> payload) {
        this.id = Objects.requireNonNull(id);
        this.asOf = Objects.requireNonNull(asOf);
        this.payload = Map.copyOf(payload);
    }

    public String getId() {
        return id;
    }

    public Instant getAsOf() {
        return asOf;
    }

    public Map<String, Object> getPayload() {
        return payload;
    }
}

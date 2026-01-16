package com.sandp.lastvaluepriceservice.service.impl;

import com.sandp.lastvaluepriceservice.beans.PriceRecord;
import com.sandp.lastvaluepriceservice.service.PriceService;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * In-memory implementation of {@link PriceService}.
 *
 * <p>
 * This service supports batch-based publication of price records by producers
 * and concurrent retrieval of the latest price per instrument by consumers.
 * </p>
 *
 * <h2>Concurrency & Visibility Guarantees</h2>
 * <ul>
 *   <li>Consumers can safely query prices while batches are in progress.</li>
 *   <li>Prices from a batch become visible atomically upon successful completion.</li>
 *   <li>Cancelled batches never affect consumer-visible state.</li>
 * </ul>
 *
 * <h2>Storage Model</h2>
 * <ul>
 *   <li>Committed prices are stored in a single immutable map snapshot.</li>
 *   <li>Active batches are isolated in staging areas and never exposed.</li>
 * </ul>
 *
 * <p>
 * This implementation is intentionally in-memory and JVM-local, as required by
 * the assignment constraints.
 * </p>
 */
@Service
public class InMemoryPriceService implements PriceService {

    /**
     * Maximum number of records allowed per upload chunk.
     * Enforced defensively to protect memory and processing guarantees.
     */
    private static final int MAX_CHUNK_SIZE = 1000;

    /**
     * The only price store visible to consumers.
     *
     * <p>
     * This reference always points to an immutable snapshot of committed prices.
     * It is replaced atomically on batch completion to ensure all-or-nothing
     * visibility of batch results.
     * </p>
     */
    private final AtomicReference<Map<String, PriceRecord>> committedPrices =
            new AtomicReference<>(Map.of());

    /**
     * Staging area for active (in-flight) batch runs.
     *
     * <p>
     * Entries in this map represent batches that have been started but not yet
     * completed or cancelled. This data is never visible to consumers.
     * </p>
     */
    private final ConcurrentMap<UUID, BatchContext> activeBatches =
            new ConcurrentHashMap<>();

    // ---------- Producer API ----------

    /**
     * Starts a new batch run.
     *
     * <p>
     * The returned batch identifier must be used for all subsequent uploads,
     * completion, or cancellation of this batch.
     * </p>
     *
     * @return a unique identifier representing the started batch
     */
    @Override
    public UUID startBatch() {
        UUID batchId = UUID.randomUUID();
        activeBatches.put(batchId, new BatchContext());
        return batchId;
    }

    /**
     * Uploads a chunk of price records into an active batch.
     *
     * <p>
     * Records are staged internally and are not visible to consumers until
     * the batch is successfully completed.
     * </p>
     *
     * @param batchId the identifier of the active batch
     * @param records a list of price records (maximum {@value #MAX_CHUNK_SIZE})
     *
     * @throws IllegalArgumentException if the chunk exceeds the maximum size
     * @throws IllegalStateException if the batch does not exist or is inactive
     */
    @Override
    public void uploadChunk(UUID batchId, List<PriceRecord> records) {
        if (records.size() > 1000) {
            throw new IllegalArgumentException("Chunk size exceeds 1000");
        }

        BatchContext batch = getActiveBatch(batchId);

        if (!batch.isStarted()) {
            throw new IllegalStateException("Batch not started");
        }

        records.forEach(batch::stage); // ✅ staging only
    }

    /**
     * Completes a batch and publishes all staged prices atomically.
     *
     * <p>
     * On completion, all records in the batch become visible to consumers at once.
     * For each instrument, the record with the latest {@code asOf} timestamp wins.
     * </p>
     *
     * @param batchId the identifier of the batch to complete
     *
     * @throws IllegalStateException if the batch does not exist or is inactive
     */
    @Override
    public void completeBatch(UUID batchId) {
        BatchContext batch = getActiveBatch(batchId);

        if (!batch.isStarted()) {
            throw new IllegalStateException("Batch cannot be completed");
        }

        // Atomic publication: all-or-nothing visibility
        committedPrices.updateAndGet(existing -> {
            Map<String, PriceRecord> merged = new HashMap<>(existing);

            for (PriceRecord record : batch.getStagedRecords()) {
                merged.merge(
                        record.getId(),
                        record,
                        (oldVal, newVal) ->
                                newVal.getAsOf().isAfter(oldVal.getAsOf())
                                        ? newVal
                                        : oldVal
                );
            }

            return Map.copyOf(merged);
        });

        batch.markCompleted();
        activeBatches.remove(batchId);
    }
    /**
     * Cancels an active batch and discards all staged records.
     *
     * <p>
     * Cancellation guarantees that no data from the batch will ever become
     * visible to consumers.
     * </p>
     *
     * @param batchId the identifier of the batch to cancel
     *
     * @throws IllegalStateException if the batch does not exist or is inactive
     */
    @Override
    public void cancelBatch(UUID batchId) {
        BatchContext batch = getActiveBatch(batchId);

        if (!batch.isStarted()) {
            throw new IllegalStateException("Batch cannot be cancelled");
        }

        batch.markCancelled();
        activeBatches.remove(batchId);
    }

    // ---------- Consumer API ----------

    /**
     * Retrieves the latest committed price for a given instrument.
     *
     * <p>
     * The returned value reflects only completed batches. In-progress or cancelled
     * batches have no effect on this result.
     * </p>
     *
     * @param instrumentId the instrument identifier
     * @return an {@link Optional} containing the last price, if present
     */
    @Override
    public Optional<PriceRecord> getLastPrice(String instrumentId) {
        return Optional.ofNullable(committedPrices.get().get(instrumentId));
    }

    // ---------- Internal helpers ----------

    /**
     * Retrieves an active batch or fails fast if the batch is unknown.
     *
     * @param batchId the batch identifier
     * @return the associated {@link BatchContext}
     *
     * @throws IllegalStateException if the batch does not exist or is inactive
     */
    private BatchContext getActiveBatch(UUID batchId) {
        BatchContext batch = activeBatches.get(batchId);
        if (batch == null) {
            throw new IllegalStateException("Unknown or inactive batch: " + batchId);
        }
        return batch;
    }

    // ---------- BatchContext (internal) ----------

    /**
     * Internal representation of a batch run.
     *
     * <p>
     * Tracks batch state and maintains the latest price per instrument
     * within the scope of the batch.
     * </p>
     */
    private static final class BatchContext {
        /**
         * Lifecycle states of a batch.
         */
        private enum State {STARTED, COMPLETED, CANCELLED}

        private volatile State state = State.STARTED;

        /**
         * Latest price record per instrument within the batch.
         *
         * <p>
         * If multiple records for the same instrument are uploaded, the one with
         * the latest {@code asOf} timestamp is retained.
         * </p>
         */
        private final ConcurrentMap<String, PriceRecord> staged =
                new ConcurrentHashMap<>();

        /**
         * @return {@code true} if the batch is still active
         */
        boolean isStarted() {
            return state == State.STARTED;
        }
        /**
         * Stages a price record into the batch.
         *
         * @param record the price record to stage
         */
        void stage(PriceRecord record) {
            staged.merge(
                    record.getId(),
                    record,
                    (oldVal, newVal) ->
                            newVal.getAsOf().isAfter(oldVal.getAsOf())
                                    ? newVal
                                    : oldVal
            );
        }

        Collection<PriceRecord> getStagedRecords() {
            return staged.values();
        }

        void markCompleted() {
            state = State.COMPLETED;
        }

        void markCancelled() {
            state = State.CANCELLED;
        }
    }
    /**
     * Clears all committed prices and active batches.
     *
     * <p>
     * Intended for test support only.
     * </p>
     */
    @Override
    public void reset() {
        committedPrices.set(Map.of());
        activeBatches.clear();
    }
}

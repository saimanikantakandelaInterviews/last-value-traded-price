package com.sandp.lastvaluepriceservice.service.impl;

import com.sandp.lastvaluepriceservice.beans.PriceRecord;
import com.sandp.lastvaluepriceservice.service.PriceService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;


/**
 * Contract tests for {@link PriceService}.
 *
 * <p>
 * These tests define and verify the externally observable behavior of the
 * {@link PriceService} rather than its internal implementation details.
 * Any implementation of the service must satisfy these tests to be considered
 * correct.
 * </p>
 *
 * <h2>Key Areas Covered</h2>
 * <ul>
 *   <li>Batch lifecycle correctness</li>
 *   <li>Chunk size enforcement</li>
 *   <li>Atomic visibility of completed batches</li>
 *   <li>Cancellation semantics</li>
 *   <li>Last-price resolution based on {@code asOf} timestamp</li>
 *   <li>Resilience to incorrect call ordering</li>
 *   <li>Safe concurrent access</li>
 * </ul>
 */
@SpringBootTest
class PriceServiceContractTest {

    /**
     * The service under test.
     * Injected as an interface to ensure tests validate behavior,
     * not a specific implementation.
     */
    @Autowired
    private PriceService service;

    /**
     * Resets service state before each test to ensure isolation and
     * deterministic execution.
     */
    @BeforeEach
    void setUp() {
        service.reset();
    }

    // ---------------------------------------------------------
    // Batch lifecycle
    // ---------------------------------------------------------

    /**
     * Verifies that starting a batch returns a non-null unique identifier.
     */
    @Test
    void startBatch_createsNewBatchId() {
        UUID batchId = service.startBatch();
        assertNotNull(batchId);
    }

    /**
     * Verifies that uploading records without starting a batch
     * fails fast and does not corrupt service state.
     */
    @Test
    void uploadWithoutStartingBatch_fails() {
        assertThrows(
                IllegalStateException.class,
                () -> service.uploadChunk(UUID.randomUUID(), List.of())
        );
    }

    /**
     * Verifies that once a batch is completed, it becomes immutable
     * and can no longer accept uploads.
     */
    @Test
    void uploadAfterBatchCompletion_fails() {
        UUID batch = service.startBatch();
        service.completeBatch(batch);

        assertThrows(
                IllegalStateException.class,
                () -> service.uploadChunk(batch, List.of())
        );
    }

    /**
     * Verifies that cancelled batches are closed permanently
     * and cannot accept additional uploads.
     */
    @Test
    void uploadAfterBatchCancellation_fails() {
        UUID batch = service.startBatch();
        service.cancelBatch(batch);

        assertThrows(
                IllegalStateException.class,
                () -> service.uploadChunk(batch, List.of())
        );
    }

    // ---------------------------------------------------------
    // Chunk size rules
    // ---------------------------------------------------------

    /**
     * Verifies that a chunk containing exactly 1000 records
     * (the maximum allowed size) is accepted.
     */
    @Test
    void uploadChunkWithExactly1000Records_succeeds() {
        UUID batch = service.startBatch();

        List<PriceRecord> records = generateRecords(1000);

        assertDoesNotThrow(() -> service.uploadChunk(batch, records));
        service.completeBatch(batch);
    }

    /**
     * Verifies that a chunk exceeding the maximum allowed size
     * is rejected defensively.
     */
    @Test
    void uploadChunkWithMoreThan1000Records_fails() {
        UUID batch = service.startBatch();

        List<PriceRecord> records = generateRecords(1001);

        assertThrows(
                IllegalArgumentException.class,
                () -> service.uploadChunk(batch, records)
        );
    }

    // ---------------------------------------------------------
    // Atomic visibility
    // ---------------------------------------------------------

    /**
     * Verifies that records staged in an in-progress batch
     * are not visible to consumers.
     */
    @Test
    void recordsAreNotVisibleBeforeBatchCompletion() {
        UUID batch = service.startBatch();

        service.uploadChunk(batch, List.of(
                new PriceRecord("INSTR-1", Instant.now(), Map.of("price", 10))
        ));

        assertTrue(service.getLastPrice("INSTR-1").isEmpty());
    }

    /**
     * Verifies that records become visible to consumers
     * only after the batch is successfully completed.
     */
    @Test
    void recordsBecomeVisibleOnlyAfterBatchCompletion() {
        UUID batch = service.startBatch();

        service.uploadChunk(batch, List.of(
                new PriceRecord("INSTR-1", Instant.now(), Map.of("price", 10))
        ));

        service.completeBatch(batch);

        assertTrue(service.getLastPrice("INSTR-1").isPresent());
    }

    // ---------------------------------------------------------
    // Cancellation semantics
    // ---------------------------------------------------------

    /**
     * Verifies that cancelling a batch discards all staged data
     * and publishes nothing to consumers.
     */
    @Test
    void cancelledBatchDoesNotPublishData() {
        UUID batch = service.startBatch();

        service.uploadChunk(batch, List.of(
                new PriceRecord("INSTR-1", Instant.now(), Map.of("price", 10))
        ));

        service.cancelBatch(batch);

        assertTrue(service.getLastPrice("INSTR-1").isEmpty());
    }

    // ---------------------------------------------------------
    // Last-price resolution (asOf-based)
    // ---------------------------------------------------------

    /**
     * Verifies that a newer {@code asOf} timestamp replaces
     * an older price for the same instrument.
     */
    @Test
    void newerAsOfReplacesOlderAsOf() {
        UUID batch1 = service.startBatch();
        service.uploadChunk(batch1, List.of(
                new PriceRecord(
                        "INSTR-1",
                        Instant.parse("2024-01-01T10:00:00Z"),
                        Map.of("price", 100)
                )
        ));
        service.completeBatch(batch1);

        UUID batch2 = service.startBatch();
        service.uploadChunk(batch2, List.of(
                new PriceRecord(
                        "INSTR-1",
                        Instant.parse("2024-01-01T11:00:00Z"),
                        Map.of("price", 200)
                )
        ));
        service.completeBatch(batch2);

        assertEquals(
                200,
                service.getLastPrice("INSTR-1").get().getPayload().get("price")
        );
    }

    /**
     * Verifies that an older {@code asOf} timestamp does not
     * override a newer committed price.
     */
    @Test
    void olderAsOfDoesNotReplaceNewerAsOf() {
        UUID batch1 = service.startBatch();
        service.uploadChunk(batch1, List.of(
                new PriceRecord(
                        "INSTR-1",
                        Instant.parse("2024-01-01T11:00:00Z"),
                        Map.of("price", 200)
                )
        ));
        service.completeBatch(batch1);

        UUID batch2 = service.startBatch();
        service.uploadChunk(batch2, List.of(
                new PriceRecord(
                        "INSTR-1",
                        Instant.parse("2024-01-01T10:00:00Z"),
                        Map.of("price", 100)
                )
        ));
        service.completeBatch(batch2);

        assertEquals(
                200,
                service.getLastPrice("INSTR-1").get().getPayload().get("price")
        );
    }

    // ---------------------------------------------------------
    // Incorrect order resilience
    // ---------------------------------------------------------

    /**
     * Verifies that completing a non-existent batch fails safely.
     */
    @Test
    void completeWithoutStartingBatch_fails() {
        assertThrows(
                IllegalStateException.class,
                () -> service.completeBatch(UUID.randomUUID())
        );
    }

    /**
     * Verifies that cancelling a non-existent batch fails safely.
     */
    @Test
    void cancelWithoutStartingBatch_fails() {
        assertThrows(
                IllegalStateException.class,
                () -> service.cancelBatch(UUID.randomUUID())
        );
    }

    /**
     * Verifies that attempting to complete a batch more than once
     * fails without corrupting state.
     */
    @Test
    void completingBatchTwice_failsSafely() {
        UUID batch = service.startBatch();
        service.completeBatch(batch);

        assertThrows(
                IllegalStateException.class,
                () -> service.completeBatch(batch)
        );
    }

    // ---------------------------------------------------------
    // Concurrent access
    // ---------------------------------------------------------

    /**
     * Verifies that consumer reads during an active batch
     * return the last committed value, not in-flight data.
     */
    @Test
    void readDuringBatchUploadReturnsLastCommittedValue() throws Exception {
        UUID initial = service.startBatch();
        service.uploadChunk(initial, List.of(
                new PriceRecord("INSTR-1", Instant.now(), Map.of("price", 100))
        ));
        service.completeBatch(initial);

        UUID batch = service.startBatch();

        ExecutorService executor = Executors.newFixedThreadPool(2);

        Future<?> uploadTask = executor.submit(() ->
                service.uploadChunk(batch, List.of(
                        new PriceRecord(
                                "INSTR-1",
                                Instant.now().plusSeconds(60),
                                Map.of("price", 200)
                        )
                ))
        );

        Future<Optional<PriceRecord>> readTask =
                executor.submit(() -> service.getLastPrice("INSTR-1"));

        uploadTask.get();
        Optional<PriceRecord> readResult = readTask.get();

        assertEquals(
                100,
                readResult.get().getPayload().get("price")
        );

        executor.shutdown();
    }

    // ---------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------

    /**
     * Generates a list of synthetic {@link PriceRecord} instances
     * for testing chunk upload behavior.
     *
     * @param count number of records to generate
     * @return list of generated records
     */
    private List<PriceRecord> generateRecords(int count) {
        List<PriceRecord> records = new ArrayList<>();
        IntStream.range(0, count).forEach(i ->
                records.add(
                        new PriceRecord(
                                "INSTR-" + i,
                                Instant.now(),
                                Map.of("price", i)
                        )
                )
        );
        return records;
    }
}

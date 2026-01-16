# Last Value Price Service

**Version:** 2.0

An in-memory Java service for publishing and retrieving the latest price of financial instruments.  
The service supports batch-based price uploads by producers and concurrent price queries by consumers, with strong guarantees around atomic visibility and correctness.

---

## Overview

The **Last Value Price Service** allows producers to publish price data for financial instruments and consumers to retrieve the most recent price per instrument.

The service is designed around **batch runs**, ensuring that:

- Prices are visible to consumers only after a batch completes
- All records in a batch become available atomically
- Cancelled batches do not affect consumer-visible state
- The service is resilient to incorrect producer call sequences
- Consumers can safely query prices while batches are being processed

This implementation focuses on correctness, clean design, and testability rather than persistence or networking.

---

## Business Requirements

### Price Record

Each price record contains:

- `id` — Instrument identifier (`String`)
- `asOf` — Timestamp indicating when the price was determined (`Instant`)
- `payload` — Flexible price data structure

### Producer Workflow

Producers interact with the service using batch runs:

1. Start a batch run
2. Upload records in chunks of up to 1000 records
3. Complete or cancel the batch run

Rules:

- All prices from a batch become visible at the same time upon completion
- Cancelled batches are discarded
- Invalid call sequences must not corrupt system state

### Consumer Workflow

Consumers can request the last price for a given instrument `id`.

- The “last” price is determined by the `asOf` timestamp
- Consumer requests may occur while a batch is being processed

---

## Technical Requirements

- Java-based implementation
- Service exposed as a Java API (producers and consumers run in the same JVM)
- In-memory storage only (no database)
- Unit tests demonstrating functionality
- Maven project definition included
- Open-source libraries allowed

---

## Architecture & Design

### Key Design Principles

- **Atomic visibility** — Batch data is published only after successful completion
- **Isolation** — In-progress batches are invisible to consumers
- **Resilience** — Defensive handling of invalid producer operations
- **Thread safety** — Safe concurrent access by producers and consumers
- **Extensibility** — Payload is modeled as a flexible data structure

### In-Memory Model

- Active batches are stored separately from committed prices
- Committed prices are indexed by instrument `id`
- Conflict resolution is based on `asOf` timestamp

---

## Public API (Conceptual)

The service exposes a Java API similar to:

- `startBatch()`
- `uploadPrices(batchId, List<PriceRecord>)`
- `completeBatch(batchId)`
- `cancelBatch(batchId)`
- `getLastPrice(String instrumentId)`

Exact method signatures are defined in the source code.

---

## Requirements

### Runtime

- Java 21

### Build Tool

- Apache Maven 3.0+

### Dependencies

- JUnit 5 for unit testing
- Optional: Lombok, SLF4J, or other open-source utilities

---

## Build & Test

### Build Project

```bash
mvn clean compile

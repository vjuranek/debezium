/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.structured;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.connect.source.SourceRecord;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link VirtualThreadFanOut}.
 */
class VirtualThreadFanOutTest {

    private static List<SourceRecord> createRecords(int count) {
        final List<SourceRecord> records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            records.add(new SourceRecord(Collections.emptyMap(), Collections.singletonMap("pos", i), "topic", null, i));
        }
        return records;
    }

    @Test
    void shouldReturnResultsInSourceOrder() throws Exception {
        final int count = 20;
        final List<SourceRecord> records = createRecords(count);

        try (VirtualThreadFanOut fanOut = new VirtualThreadFanOut("test-order", 4)) {
            try (var batch = fanOut.fork(records, record -> {
                final int index = (Integer) record.value();
                return () -> {
                    Thread.sleep(ThreadLocalRandom.current().nextInt(1, 15));
                    return index;
                };
            })) {
                for (int i = 0; i < count; i++) {
                    assertThat(batch.get(i)).isEqualTo(i);
                }
            }
        }
    }

    @Test
    void shouldNotExceedTheConfiguredConcurrency() throws Exception {
        final int count = 64;
        final int concurrency = 4;
        final List<SourceRecord> records = createRecords(count);

        final AtomicInteger inFlight = new AtomicInteger();
        final AtomicInteger maxInFlight = new AtomicInteger();

        try (VirtualThreadFanOut fanOut = new VirtualThreadFanOut("test-concurrency", concurrency)) {
            try (var batch = fanOut.fork(records, record -> () -> {
                final int current = inFlight.incrementAndGet();
                maxInFlight.accumulateAndGet(current, Math::max);
                try {
                    Thread.sleep(5);
                    return null;
                }
                finally {
                    inFlight.decrementAndGet();
                }
            })) {
                for (int i = 0; i < count; i++) {
                    batch.get(i);
                }
            }
        }

        assertThat(maxInFlight.get()).isLessThanOrEqualTo(concurrency);
        assertThat(maxInFlight.get()).isGreaterThan(0);
    }

    @Test
    void shouldCancelUnfinishedTasksOnClose() throws Exception {
        final int count = 5;
        final List<SourceRecord> records = createRecords(count);

        final CountDownLatch startedLatch = new CountDownLatch(count);
        final CountDownLatch blockLatch = new CountDownLatch(1);
        final AtomicInteger interruptedCount = new AtomicInteger();

        try (VirtualThreadFanOut fanOut = new VirtualThreadFanOut("test-cancel", count)) {
            var batch = fanOut.fork(records, record -> () -> {
                startedLatch.countDown();
                try {
                    blockLatch.await();
                }
                catch (InterruptedException e) {
                    interruptedCount.incrementAndGet();
                    Thread.currentThread().interrupt();
                }
                return null;
            });

            assertThat(startedLatch.await(5, TimeUnit.SECONDS)).isTrue();

            batch.close();

            Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(interruptedCount.get()).isEqualTo(count);
            });

            blockLatch.countDown();
        }
    }
}

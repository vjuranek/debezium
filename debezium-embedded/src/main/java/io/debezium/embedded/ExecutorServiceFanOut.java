/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.function.Function;

import org.apache.kafka.connect.source.SourceRecord;

/**
 * {@link RecordFanOut} which submits the record tasks to an {@link ExecutorService}.
 */
public final class ExecutorServiceFanOut implements RecordFanOut {

    private final ExecutorService executor;

    public ExecutorServiceFanOut(ExecutorService executor) {
        this.executor = Objects.requireNonNull(executor, "An executor service must be specified.");
    }

    @Override
    public ExecutorService executorService() {
        return executor;
    }

    @Override
    public <T> Batch<T> fork(List<SourceRecord> records, Function<SourceRecord, Callable<T>> taskFactory) {
        final List<Future<T>> futures = new ArrayList<>(records.size());
        try {
            for (SourceRecord record : records) {
                futures.add(executor.submit(taskFactory.apply(record)));
            }
        }
        catch (RuntimeException | Error e) {
            cancelUnfinished(futures);
            throw e;
        }
        return new ExecutorServiceBatch<>(futures);
    }

    private static <T> void cancelUnfinished(List<Future<T>> futures) {
        for (Future<T> future : futures) {
            if (!future.isDone()) {
                future.cancel(true);
            }
        }
    }

    private static final class ExecutorServiceBatch<T> implements Batch<T> {

        private final List<Future<T>> futures;

        private ExecutorServiceBatch(List<Future<T>> futures) {
            this.futures = futures;
        }

        @Override
        public T get(int index) throws ExecutionException, InterruptedException {
            return futures.get(index).get();
        }

        @Override
        public void close() {
            cancelUnfinished(futures);
        }
    }
}

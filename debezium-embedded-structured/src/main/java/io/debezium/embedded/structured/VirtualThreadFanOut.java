/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.structured;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.UnaryOperator;

import org.apache.kafka.connect.source.SourceRecord;

import io.debezium.embedded.RecordFanOut;

/**
 * {@link RecordFanOut} which runs the record tasks on virtual threads, bounded by a {@link Semaphore}.
 */
public final class VirtualThreadFanOut implements RecordFanOut, AutoCloseable {

    private final ExecutorService executor;
    private final Semaphore permits;
    private final UnaryOperator<Callable<?>> taskDecorator;
    private final BooleanSupplier abandoned;

    public VirtualThreadFanOut(String engineName, int concurrency) {
        this(engineName, concurrency, UnaryOperator.identity());
    }

    public VirtualThreadFanOut(String engineName, int concurrency, UnaryOperator<Callable<?>> taskDecorator) {
        this(engineName, concurrency, taskDecorator, () -> false);
    }

    /**
     * @param taskDecorator wraps every submitted record task, e.g. to bind a {@link ScopedValue} around it
     * @param abandoned once it returns {@code true}, {@link Batch#get(int)} no longer hands out results and throws an {@link InterruptedException},
     *            so that the caller does not go on with the records which are not going to be delivered
     */
    public VirtualThreadFanOut(String engineName, int concurrency, UnaryOperator<Callable<?>> taskDecorator, BooleanSupplier abandoned) {
        if (concurrency <= 0) {
            throw new IllegalArgumentException("Concurrency must be positive, but was " + concurrency);
        }
        final ThreadFactory factory = Thread.ofVirtual().name("debezium-" + engineName + "-record-", 0).factory();
        this.executor = Executors.newThreadPerTaskExecutor(factory);
        this.permits = new Semaphore(concurrency);
        this.taskDecorator = taskDecorator;
        this.abandoned = abandoned;
    }

    @Override
    public ExecutorService executorService() {
        return executor;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> Batch<T> fork(List<SourceRecord> records, Function<SourceRecord, Callable<T>> taskFactory) {
        final List<Future<T>> futures = new ArrayList<>(records.size());
        try {
            for (SourceRecord record : records) {
                final Callable<T> task = taskFactory.apply(record);
                final Callable<T> permitted = () -> {
                    permits.acquire();
                    try {
                        return task.call();
                    }
                    finally {
                        permits.release();
                    }
                };
                futures.add(executor.submit((Callable<T>) taskDecorator.apply(permitted)));
            }
        }
        catch (RuntimeException | Error e) {
            cancelUnfinished(futures);
            throw e;
        }
        return new VirtualThreadBatch<>(futures, abandoned);
    }

    @Override
    public void close() {
        executor.shutdown();
    }

    private static <T> void cancelUnfinished(List<Future<T>> futures) {
        for (Future<T> future : futures) {
            if (!future.isDone()) {
                future.cancel(true);
            }
        }
    }

    private static final class VirtualThreadBatch<T> implements Batch<T> {

        private final List<Future<T>> futures;
        private final BooleanSupplier abandoned;

        private VirtualThreadBatch(List<Future<T>> futures, BooleanSupplier abandoned) {
            this.futures = futures;
            this.abandoned = abandoned;
        }

        @Override
        public T get(int index) throws ExecutionException, InterruptedException {
            if (abandoned.getAsBoolean()) {
                throw new InterruptedException("The batch has been abandoned.");
            }
            return futures.get(index).get();
        }

        @Override
        public void close() {
            cancelUnfinished(futures);
        }
    }
}

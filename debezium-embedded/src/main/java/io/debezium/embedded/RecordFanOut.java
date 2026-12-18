/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.function.Function;

import org.apache.kafka.connect.source.SourceRecord;

import io.debezium.common.annotation.Incubating;

/**
 * Strategy which runs the processing of the individual records of a batch concurrently.
 * Record processors use it to fan out the work for every record of a batch and then to collect the results in the order of the batch,
 * without depending on the concrete concurrency mechanism.
 */
@Incubating
public interface RecordFanOut {

    /**
     * Starts one task per record of the given list. The tasks run concurrently.
     * The caller must close the returned {@link Batch}, ideally in a try-with-resources block, so that the tasks which are not finished are cancelled
     * when the batch is abandoned, e.g. because of an error.
     *
     * @param records records of the batch, in source order
     * @param taskFactory creates the task which processes the given record
     * @param <T> type of the result of a single task
     * @return the started batch, which gives access to the results in the order of the input list
     */
    <T> Batch<T> fork(List<SourceRecord> records, Function<SourceRecord, Callable<T>> taskFactory);

    /**
     * Returns the executor which carries the record tasks.
     * It exists only so that the deprecated {@code RecordProcessor.initialize(ExecutorService, Transformations)} method keeps working
     * for processors written against the original SPI.
     *
     * @return the executor which runs the record tasks
     */
    ExecutorService executorService();

    /**
     * Handle to the tasks started by a single {@link RecordFanOut#fork(List, Function)} call.
     *
     * @param <T> type of the result of a single task
     */
    interface Batch<T> extends AutoCloseable {

        /**
         * Returns the result of the task of the record at the given position of the input list.
         * Blocks until the result is ready.
         *
         * @param index position of the record in the list passed to {@link RecordFanOut#fork(List, Function)}
         * @return the result of the task for the record at the given position
         * @throws ExecutionException if the task failed; the cause is the exception thrown by the task
         * @throws InterruptedException if the calling thread was interrupted while waiting for the result
         */
        T get(int index) throws ExecutionException, InterruptedException;

        /**
         * Cancels and discards every task of this batch which is not finished. It doesn't throw any checked exception.
         */
        @Override
        void close();
    }
}

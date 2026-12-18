/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.async;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.RandomAccess;

import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.embedded.RecordFanOut;
import io.debezium.embedded.async.AbstractRecordProcessor.BatchProcessor.ObservableProcessor;
import io.debezium.engine.DebeziumEngine;

/**
 * {@link RecordProcessor} which runs transformations of the records in parallel and then pass the whole batch to the user-provided handler.
 * This processor should be used when user provides its own {@link DebeziumEngine.ChangeConsumer} and records shouldn't be converted to different format.
 *
 * @author vjuranek
 */
public class ParallelSmtBatchProcessor extends AbstractRecordProcessor<SourceRecord> {
    private static final Logger LOGGER = LoggerFactory.getLogger(ParallelSmtBatchProcessor.class);

    private final DebeziumEngine.RecordCommitter<SourceRecord> committer;
    private final BatchProcessor<SourceRecord> processor;

    public ParallelSmtBatchProcessor(DebeziumEngine.RecordCommitter<SourceRecord> committer, BatchProcessor<SourceRecord> processor) {
        this.committer = committer;
        this.processor = processor;
    }

    @Override
    public void processRecords(final List<SourceRecord> records) throws Exception {
        LOGGER.debug("Thread {} is submitting {} records for processing.", Thread.currentThread().getName(), records.size());
        // SourceTask.poll() may return a list which is not RandomAccess, in which case indexing it per record would be quadratic.
        final List<SourceRecord> sourceRecords = records instanceof RandomAccess ? records : new ArrayList<>(records);
        try (RecordFanOut.Batch<SourceRecord> batch = fanOut.fork(sourceRecords, r -> new ProcessingCallables.TransformRecord(r, transformations))) {
            LOGGER.trace("Thread {} is getting source records.", Thread.currentThread().getName());
            final List<SourceRecord> transformedRecords = new ArrayList<>(sourceRecords.size());
            for (int i = 0; i < sourceRecords.size(); i++) {
                transformedRecords.add(batch.get(i)); // we need the whole batch, eventually wait forever
            }

            processBatch(processor, sourceRecords, transformedRecords, committer, committer);
        }
    }

    public static <R> ParallelSmtBatchProcessor create(DebeziumEngine.RecordCommitter<SourceRecord> committer,
                                                       final DebeziumEngine.ChangeConsumer<R> userHandler,
                                                       Watcher watcher,
                                                       DebeziumEngine.Shutdown<R> shutdown,
                                                       Runnable runner,
                                                       Map<String, String> configuration) {

        if (shutdown == null) {
            return new ParallelSmtBatchProcessor(committer, new BatchProcessor.DirectProcessor(userHandler));
        }

        return new ParallelSmtBatchProcessor(
                committer,
                new ObservableProcessor(
                        watcher,
                        new ShutdownChangeConsumer<>(
                                (ShutdownHandler<SourceRecord>) DefaultShutdownHandler.create(shutdown.before(), runner, committer, configuration),
                                (ShutdownHandler<SourceRecord>) DefaultShutdownHandler.create(shutdown.after(), runner, committer, configuration),
                                (DebeziumEngine.ChangeConsumer<SourceRecord>) userHandler, watcher)));
    }
}

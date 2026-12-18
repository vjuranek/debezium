/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.async;

import java.time.Clock;
import java.util.List;
import java.util.Properties;
import java.util.function.Consumer;
import java.util.function.Function;

import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.embedded.ConverterBuilder;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.DebeziumEngine.ChangeConsumer;
import io.debezium.engine.DebeziumEngine.CompletionCallback;
import io.debezium.engine.DebeziumEngine.ConnectorCallback;
import io.debezium.engine.DebeziumEngine.RecordCommitter;
import io.debezium.engine.DebeziumEngine.Shutdown;
import io.debezium.engine.StopEngineException;
import io.debezium.engine.converter.HeaderConverter;
import io.debezium.engine.format.ChangeEventFormat;
import io.debezium.engine.format.KeyValueChangeEventFormat;
import io.debezium.engine.format.KeyValueHeaderChangeEventFormat;
import io.debezium.engine.spi.OffsetCommitPolicy;

/**
 * Base implementation of {@link DebeziumEngine.Builder} shared by the embedded engine implementations.
 * It holds the engine configuration and leaves the creation of the actual engine to the subclasses.
 *
 * @param <R> the type of the records processed by the built engine
 */
public abstract class AbstractEngineBuilder<R> implements DebeziumEngine.Builder<R> {

    private static final Logger LOGGER = LoggerFactory.getLogger(AbstractEngineBuilder.class);

    protected Properties config;
    protected Consumer<R> consumer;
    protected ChangeConsumer<?> handler;
    protected ClassLoader classLoader;
    protected io.debezium.util.Clock clock;
    protected CompletionCallback completionCallback;
    protected ConnectorCallback connectorCallback;
    protected OffsetCommitPolicy offsetCommitPolicy = null;
    protected HeaderConverter headerConverter;
    protected Function<SourceRecord, R> recordConverter;
    protected ConverterBuilder converterBuilder;
    protected Shutdown<R> shutdown;

    protected AbstractEngineBuilder() {
        this((KeyValueHeaderChangeEventFormat<?, ?, ?>) null);
    }

    protected AbstractEngineBuilder(ChangeEventFormat<?> format) {
        this(KeyValueHeaderChangeEventFormat.of(null, format.getValueFormat(), null));
    }

    protected AbstractEngineBuilder(KeyValueChangeEventFormat<?, ?> format) {
        this(format instanceof KeyValueHeaderChangeEventFormat ? (KeyValueHeaderChangeEventFormat) format
                : KeyValueHeaderChangeEventFormat.of(format.getKeyFormat(), format.getValueFormat(), null));
    }

    protected AbstractEngineBuilder(KeyValueHeaderChangeEventFormat<?, ?, ?> format) {
        if (format != null) {
            this.converterBuilder = new ConverterBuilder();
            this.converterBuilder.using(format);
        }
    }

    @Override
    public DebeziumEngine.Builder<R> notifying(final Consumer<R> consumer) {
        this.consumer = consumer;
        if (config.contains(AsyncEngineConfig.RECORD_PROCESSING_WITH_SERIAL_CONSUMER.name())
                && config.getProperty(AsyncEngineConfig.RECORD_PROCESSING_WITH_SERIAL_CONSUMER.name()).equalsIgnoreCase("true")) {
            if (recordConverter == null) {
                this.handler = buildDefaultChangeConsumer((Consumer<SourceRecord>) consumer);
            }
            else {
                this.handler = buildConvertingChangeConsumer(consumer, recordConverter);
            }
        }
        return this;
    }

    @Override
    public DebeziumEngine.Builder<R> notifying(final ChangeConsumer<R> handler) {
        this.handler = handler;
        if (!config.contains(CommonConnectorConfig.TOMBSTONES_ON_DELETE.name()) && !handler.supportsTombstoneEvents()) {
            LOGGER.info("Consumer doesn't support tombstone events, setting '{}' to false.", CommonConnectorConfig.TOMBSTONES_ON_DELETE.name());
            config.put(CommonConnectorConfig.TOMBSTONES_ON_DELETE.name(), "false");
        }
        return this;
    }

    @Override
    public DebeziumEngine.Builder<R> shutdown(Shutdown<R> shutdown) {
        this.shutdown = shutdown;

        return this;
    }

    @Override
    public DebeziumEngine.Builder<R> using(final Properties config) {
        this.config = config;
        if (converterBuilder != null) {
            converterBuilder.using(config);
        }
        return this;
    }

    @Override
    public DebeziumEngine.Builder<R> using(final ClassLoader classLoader) {
        this.classLoader = classLoader;
        return this;
    }

    @Override
    public DebeziumEngine.Builder<R> using(final Clock clock) {
        this.clock = clock::millis;
        return this;
    }

    @Override
    public DebeziumEngine.Builder<R> using(final CompletionCallback completionCallback) {
        this.completionCallback = completionCallback;
        return this;
    }

    @Override
    public DebeziumEngine.Builder<R> using(final ConnectorCallback connectorCallback) {
        this.connectorCallback = connectorCallback;
        return this;
    }

    @Override
    public DebeziumEngine.Builder<R> using(final OffsetCommitPolicy policy) {
        this.offsetCommitPolicy = policy;
        return this;
    }

    @Override
    public abstract DebeziumEngine<R> build();

    /**
     * Build the default {@link ChangeConsumer} from provided custom {@link Consumer}.
     *
     * @param consumer {@link Consumer} provided by the user.
     * @return {@link ChangeConsumer} which use user-provided {@link Consumer} for processing the Debezium records.
     */
    protected static ChangeConsumer<SourceRecord> buildDefaultChangeConsumer(Consumer<SourceRecord> consumer) {
        return new ChangeConsumer<>() {

            /**
             * The default implementation of {@link ChangeConsumer}.
             * On every record, it calls the consumer, and then only marks the record
             * as processed when accept returns. Additionally, it handles StopEngineException
             * and ensures that we always try and mark a batch as finished, even with exceptions.
             *
             * @param records the records to be processed
             * @param committer the committer that indicates to the system that we are finished
             *
             * @throws Exception
             */
            @Override
            public void handleBatch(final List<SourceRecord> records, final RecordCommitter<SourceRecord> committer) throws InterruptedException {
                for (SourceRecord record : records) {
                    try {
                        consumer.accept(record);
                        committer.markProcessed(record);
                    }
                    catch (StopEngineException ex) {
                        // Ensure that we mark the record as finished in this case.
                        committer.markProcessed(record);
                        break;
                    }
                }
                committer.markBatchFinished();
            }
        };
    }

    /**
     * Build the {@link ChangeConsumer} from provided custom {@link Consumer} which convert records to requested format before passing them
     * to the custom {@link Consumer}.
     *
     * @param consumer {@link Consumer} provided by the user.
     * @return {@link ChangeConsumer} which use user-provided {@link Consumer} for processing the Debezium records.
     */
    protected static ChangeConsumer buildConvertingChangeConsumer(Consumer consumer, Function<SourceRecord, ?> recordConverter) {
        return new ChangeConsumer<SourceRecord>() {

            @Override
            public void handleBatch(final List<SourceRecord> records, final RecordCommitter<SourceRecord> committer) throws InterruptedException {
                for (SourceRecord record : records) {
                    try {
                        consumer.accept(recordConverter.apply(record));
                        committer.markProcessed(record);
                    }
                    catch (StopEngineException ex) {
                        // Ensure that we mark the record as finished in this case.
                        committer.markProcessed(record);
                        break;
                    }
                }
                committer.markBatchFinished();
            }
        };
    }
}

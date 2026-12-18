/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.structured;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.runtime.standalone.StandaloneConfig;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import io.debezium.connector.simple.SimpleSourceConnector;
import io.debezium.embedded.EmbeddedEngineConfig;
import io.debezium.embedded.async.AbstractEmbeddedEngineContractTest;
import io.debezium.embedded.async.AsyncEngineConfig;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.format.KeyValueHeaderChangeEventFormat;
import io.debezium.util.Testing;

/**
 * Runs the {@link DebeziumEngine} contract tests against {@link StructuredEmbeddedEngine} and tests what the structured engine is supposed to improve.
 */
public class StructuredEmbeddedEngineTest extends AbstractEmbeddedEngineContractTest {

    private static final long TASK_MANAGEMENT_TIMEOUT_MS = 10_000;
    private static final Duration PROMPT = Duration.ofSeconds(5);

    @Override
    @SuppressWarnings("unchecked")
    protected <T> DebeziumEngine.Builder<T> engineBuilder() {
        return new StructuredEmbeddedEngine.StructuredEngineBuilder<>();
    }

    @Override
    @SuppressWarnings("unchecked")
    protected <T> DebeziumEngine.Builder<T> engineBuilder(KeyValueHeaderChangeEventFormat<?, ?, ?> format) {
        return new StructuredEmbeddedEngine.StructuredEngineBuilder<>(format);
    }

    @Override
    protected String builderFactoryClassName() {
        return ConvertingStructuredEngineBuilderFactory.class.getName();
    }

    @Override
    protected Class<?> engineClass() {
        return StructuredEmbeddedEngine.class;
    }

    @Test
    void shouldReturnPromptlyWhenClosedFromARecordProcessingThread() throws Exception {
        final Properties props = engineProperties("close-from-record-thread", SimpleSourceConnector.class);
        props.setProperty(AsyncEngineConfig.RECORD_PROCESSING_ORDER.name(), "UNORDERED");
        props.setProperty(SimpleSourceConnector.BATCH_COUNT, "1");
        props.setProperty(SimpleSourceConnector.RECORD_COUNT_PER_BATCH, "1");

        final var completion = new CompletionRecorder();
        final var callbacks = new CallbackCounter();
        final var closeCalled = new AtomicBoolean();
        final var consumerThread = new AtomicReference<Thread>();
        final var closeFailure = new AtomicReference<Throwable>();
        final var closeNanos = new AtomicReference<Long>();

        engine = this.<SourceRecord> engineBuilder()
                .using(props)
                .using(completion)
                .using(callbacks)
                .notifying(record -> {
                    if (closeCalled.compareAndSet(false, true)) {
                        consumerThread.set(Thread.currentThread());
                        final long start = System.nanoTime();
                        try {
                            engine.close();
                        }
                        catch (Throwable t) {
                            closeFailure.set(t);
                        }
                        closeNanos.set(System.nanoTime() - start);
                    }
                })
                .build();

        final ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            executor.submit(engine::run);

            assertThat(completion.await(TASK_MANAGEMENT_TIMEOUT_MS)).as("the engine has stopped").isTrue();
        }
        finally {
            executor.shutdownNow();
        }

        assertThat(closeFailure.get()).isNull();
        assertThat(consumerThread.get().isVirtual()).as("the consumer runs on a virtual record thread").isTrue();
        assertThat(consumerThread.get().getName()).contains("-record-");
        assertThat(Duration.ofNanos(closeNanos.get())).as("duration of close() called from the record thread").isLessThan(PROMPT);
        assertThat(completion.success.get()).isTrue();
        assertThat(completion.error.get()).isNull();
        assertThat(callbacks.connectorStopped.get()).isEqualTo(1);
        assertThat(callbacks.taskStopped.get()).isEqualTo(callbacks.taskStarted.get());
    }

    @Test
    void shouldStopATaskWhichIsStuckInPoll() throws Exception {
        StuckInPollTask.pollEntered = new CountDownLatch(1);
        StuckInPollTask.stopInvoked.set(false);

        final Properties props = engineProperties("stuck-in-poll", StuckInPollConnector.class);

        final var completion = new CompletionRecorder();
        final var callbacks = new CallbackCounter();
        engine = this.<SourceRecord> engineBuilder()
                .using(props)
                .using(completion)
                .using(callbacks)
                .notifying(record -> {
                })
                .build();

        final ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            executor.submit(engine::run);
            assertThat(StuckInPollTask.pollEntered.await(10, TimeUnit.SECONDS)).as("the task is polling").isTrue();

            final long start = System.nanoTime();
            final Future<?> close = executor.submit(() -> {
                engine.close();
                return null;
            });

            assertThat(completion.await(TASK_MANAGEMENT_TIMEOUT_MS)).as("the engine has stopped within the task management timeout").isTrue();
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofMillis(TASK_MANAGEMENT_TIMEOUT_MS));
            close.get(TASK_MANAGEMENT_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        }
        finally {
            executor.shutdownNow();
        }

        assertThat(completion.success.get()).isTrue();
        assertThat(completion.error.get()).isNull();
        assertThat(StuckInPollTask.stopInvoked.get()).isTrue();
        assertThat(callbacks.taskStopped.get()).isEqualTo(1);
        assertThat(callbacks.connectorStopped.get()).isEqualTo(1);
    }

    @Test
    void shouldNotMarkRecordsProcessedAfterTheFinalOffsetCommit() throws Exception {
        CallRecordingTask.calls.clear();

        final Properties props = engineProperties("no-record-after-final-commit", CallRecordingConnector.class);
        props.setProperty(SimpleSourceConnector.BATCH_COUNT, "1");
        props.setProperty(SimpleSourceConnector.RECORD_COUNT_PER_BATCH, "500");

        final var completion = new CompletionRecorder();
        final var consumed = new AtomicInteger();
        final var enoughConsumed = new CountDownLatch(10);
        engine = this.<SourceRecord> engineBuilder()
                .using(props)
                .using(completion)
                .notifying(record -> {
                    try {
                        // Slow enough to be in the middle of the batch when the engine is closed.
                        Thread.sleep(5);
                    }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    consumed.incrementAndGet();
                    enoughConsumed.countDown();
                })
                .build();

        final ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            executor.submit(engine::run);
            assertThat(enoughConsumed.await(10, TimeUnit.SECONDS)).as("the engine is in the middle of the batch").isTrue();

            engine.close();
            assertThat(completion.await(TASK_MANAGEMENT_TIMEOUT_MS)).as("the engine has stopped").isTrue();
        }
        finally {
            executor.shutdownNow();
        }

        final List<String> calls;
        synchronized (CallRecordingTask.calls) {
            calls = new ArrayList<>(CallRecordingTask.calls);
        }
        final int lastCommit = calls.lastIndexOf("commit");
        final int lastCommitRecord = calls.lastIndexOf("commitRecord");
        assertThat(lastCommitRecord).as("some records were marked processed").isGreaterThanOrEqualTo(0);
        assertThat(lastCommit).as("the final offset commit was done").isGreaterThanOrEqualTo(0);
        assertThat(lastCommitRecord).as("no record is marked processed after the last commit, calls: %s", calls).isLessThan(lastCommit);
        // The batch is abandoned when the engine is closed, so only the records which the consumer has seen are marked processed.
        assertThat(calls.stream().filter("commitRecord"::equals).count()).isEqualTo(consumed.get());
        assertThat(consumed.get()).as("the batch was abandoned").isLessThan(500);
        assertThat(completion.success.get()).isTrue();
    }

    @Test
    void shouldUsePlatformThreadsWhenConfigured() throws Exception {
        final Properties platform = engineProperties("platform-threads", SimpleSourceConnector.class);
        platform.setProperty(StructuredEngineConfig.ENGINE_THREADS_TYPE.name(), "PLATFORM");
        assertThat(isPollingThreadVirtual(platform)).as("the polling thread of the engine configured with PLATFORM threads is not virtual").isFalse();

        final Properties defaults = engineProperties("default-threads", SimpleSourceConnector.class);
        assertThat(isPollingThreadVirtual(defaults)).as("the polling thread of the engine with the default configuration is virtual").isTrue();
    }

    /**
     * Runs a short engine lifecycle and returns whether the thread which polls the task, which also runs the ordered consumer, is virtual.
     */
    private boolean isPollingThreadVirtual(final Properties props) throws Exception {
        props.setProperty(SimpleSourceConnector.BATCH_COUNT, "1");
        props.setProperty(SimpleSourceConnector.RECORD_COUNT_PER_BATCH, "1");

        final var completion = new CompletionRecorder();
        final var consumerThread = new AtomicReference<Thread>();
        final var recordSeen = new CountDownLatch(1);
        engine = this.<SourceRecord> engineBuilder()
                .using(props)
                .using(completion)
                .notifying(record -> {
                    consumerThread.compareAndSet(null, Thread.currentThread());
                    recordSeen.countDown();
                })
                .build();

        final ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            executor.submit(engine::run);
            assertThat(recordSeen.await(10, TimeUnit.SECONDS)).as("the record has been consumed").isTrue();
            engine.close();
            assertThat(completion.await(TASK_MANAGEMENT_TIMEOUT_MS)).as("the engine has stopped").isTrue();
        }
        finally {
            executor.shutdownNow();
        }

        assertThat(completion.success.get()).isTrue();
        assertThat(consumerThread.get().getName()).startsWith("debezium-").doesNotContain("-record-");
        return consumerThread.get().isVirtual();
    }

    private Properties engineProperties(final String engineName, final Class<? extends SourceConnector> connectorClass) {
        final Path offsetStore = Testing.Files.createTestingPath(engineName + "-offsets.txt").toAbsolutePath();
        Testing.Files.delete(offsetStore);

        final Properties props = new Properties();
        props.setProperty(EmbeddedEngineConfig.ENGINE_NAME.name(), engineName);
        props.setProperty(EmbeddedEngineConfig.CONNECTOR_CLASS.name(), connectorClass.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, offsetStore.toString());
        // The key has the "internal." prefix, the contract tests set the key without it, which has no effect.
        props.setProperty(AsyncEngineConfig.TASK_MANAGEMENT_TIMEOUT_MS.name(), String.valueOf(TASK_MANAGEMENT_TIMEOUT_MS));
        return props;
    }

    private static final class CompletionRecorder implements DebeziumEngine.CompletionCallback {

        private final CountDownLatch completed = new CountDownLatch(1);
        private final AtomicBoolean success = new AtomicBoolean();
        private final AtomicReference<Throwable> error = new AtomicReference<>();

        @Override
        public void handle(final boolean success, final String message, final Throwable error) {
            this.success.set(success);
            this.error.set(error);
            completed.countDown();
        }

        private boolean await(final long timeoutMs) throws InterruptedException {
            return completed.await(timeoutMs, TimeUnit.MILLISECONDS);
        }
    }

    private static final class CallbackCounter implements DebeziumEngine.ConnectorCallback {

        private final AtomicInteger taskStarted = new AtomicInteger();
        private final AtomicInteger taskStopped = new AtomicInteger();
        private final AtomicInteger connectorStopped = new AtomicInteger();

        @Override
        public void taskStarted() {
            taskStarted.incrementAndGet();
        }

        @Override
        public void taskStopped() {
            taskStopped.incrementAndGet();
        }

        @Override
        public void connectorStopped() {
            connectorStopped.incrementAndGet();
        }
    }

    public static class StuckInPollConnector extends SimpleSourceConnector {

        @Override
        public Class<? extends Task> taskClass() {
            return StuckInPollTask.class;
        }
    }

    public static class StuckInPollTask extends SimpleSourceConnector.SimpleConnectorTask {

        public static volatile CountDownLatch pollEntered = new CountDownLatch(1);
        public static final AtomicBoolean stopInvoked = new AtomicBoolean();

        @Override
        public List<SourceRecord> poll() throws InterruptedException {
            pollEntered.countDown();
            // Blocks until the thread is interrupted.
            new CountDownLatch(1).await();
            return null;
        }

        @Override
        public void stop() {
            stopInvoked.set(true);
            super.stop();
        }
    }

    public static class CallRecordingConnector extends SimpleSourceConnector {

        @Override
        public Class<? extends Task> taskClass() {
            return CallRecordingTask.class;
        }
    }

    public static class CallRecordingTask extends SimpleSourceConnector.SimpleConnectorTask {

        public static final List<String> calls = Collections.synchronizedList(new ArrayList<>());

        @Override
        public void commitRecord(final SourceRecord record, final RecordMetadata metadata) {
            calls.add("commitRecord");
        }

        @Override
        public void commit() {
            calls.add("commit");
        }
    }
}

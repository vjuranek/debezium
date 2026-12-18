/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.async;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.connect.file.FileStreamSourceConnector;
import org.apache.kafka.connect.runtime.ConnectorConfig;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.apache.kafka.connect.runtime.standalone.StandaloneConfig;
import org.apache.kafka.connect.source.SourceRecord;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.connector.simple.SimpleSourceConnector;
import io.debezium.doc.FixFor;
import io.debezium.embedded.AbstractConnectorTest;
import io.debezium.embedded.Connect;
import io.debezium.embedded.EmbeddedEngineConfig;
import io.debezium.engine.ChangeEvent;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.format.KeyValueHeaderChangeEventFormat;
import io.debezium.util.LoggingContext;

/**
 * Tests for {@link AsyncEmbeddedEngine} implementation of {@link DebeziumEngine}.
 *
 * @author vjuranek
 */
public class AsyncEmbeddedEngineTest extends AbstractEmbeddedEngineContractTest {

    @Override
    @SuppressWarnings("unchecked")
    protected <T> DebeziumEngine.Builder<T> engineBuilder() {
        return new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
    }

    @Override
    @SuppressWarnings("unchecked")
    protected <T> DebeziumEngine.Builder<T> engineBuilder(KeyValueHeaderChangeEventFormat<?, ?, ?> format) {
        return new AsyncEmbeddedEngine.AsyncEngineBuilder<>(format);
    }

    @Override
    protected String builderFactoryClassName() {
        return ConvertingAsyncEngineBuilderFactory.class.getName();
    }

    @Override
    protected Class<?> engineClass() {
        return AsyncEmbeddedEngine.class;
    }

    @Test
    void testTasksAreStoppedIfSomeFailsToStart() {
        final int NUMBER_OF_TASKS = 10;
        final Properties props = new Properties();
        props.put(EmbeddedEngineConfig.ENGINE_NAME.name(), "testing-connector");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), String.valueOf(NUMBER_OF_TASKS));
        props.put(EmbeddedEngineConfig.CONNECTOR_CLASS.name(), DebeziumAsyncEngineTestUtils.AlmostRandomlyFailingDuringStartConnector.class.getName());
        props.put(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.put(SimpleSourceConnector.BATCH_COUNT, 1);
        props.put(AsyncEngineConfig.TASK_MANAGEMENT_TIMEOUT_MS, "10");

        final AtomicInteger recordsRead = new AtomicInteger(0);
        DebeziumEngine.Builder<SourceRecord> builder = new AsyncEmbeddedEngine.AsyncEngineBuilder<>();
        engine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .notifying((records, committer) -> {
                })
                .using(this.getClass().getClassLoader())
                .build();

        ExecutorService exec = Executors.newFixedThreadPool(1);
        exec.execute(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });

        // At least some tasks should start.
        Awaitility.await()
                .alias("At least some tasks haven't stared on time")
                .pollInterval(10, TimeUnit.MILLISECONDS)
                .atMost(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS)
                .until(() -> runningTasks.get() > 0);

        // Once some tasks failed to start, all started tasks should be stopped.
        Awaitility.await()
                .alias("Tasks haven't been stopped on time")
                .pollInterval(10, TimeUnit.MILLISECONDS)
                .atMost(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS)
                // if task fails to start, we don't call task callback, and we call stop for all tasks no matter if they started successfully or not
                // therefore it is possible that number of running tasks become negative
                .until(() -> runningTasks.get() <= 0);

        // As some of the tasks failed, engine should be stopped automatically.
        waitForEngineToStop();
    }

    @Test
    @FixFor("DBZ-8241")
    void testDefaultBuilderFactory() throws Exception {
        final Properties props = new Properties();
        props.setProperty(ConnectorConfig.NAME_CONFIG, "debezium-engine");
        props.setProperty(CommonConnectorConfig.TASKS_MAX.name(), "1");
        props.setProperty(ConnectorConfig.CONNECTOR_CLASS_CONFIG, FileStreamSourceConnector.class.getName());
        props.setProperty(StandaloneConfig.OFFSET_STORAGE_FILE_FILENAME_CONFIG, OFFSET_STORE_PATH.toAbsolutePath().toString());
        props.setProperty(WorkerConfig.OFFSET_COMMIT_INTERVAL_MS_CONFIG, "0");
        props.setProperty(FileStreamSourceConnector.FILE_CONFIG, TEST_FILE_PATH.toAbsolutePath().toString());
        props.setProperty(FileStreamSourceConnector.TOPIC_CONFIG, "testTopic");

        DebeziumEngine.Builder<ChangeEvent<SourceRecord, SourceRecord>> builder = DebeziumEngine.create(Connect.class);

        // Make sure we use async. engine.
        assertThat(builder).isInstanceOf(AsyncEmbeddedEngine.AsyncEngineBuilder.class);

        // Verify that engine created by default builder factory works.
        appendLinesToSource(NUMBER_OF_LINES);
        CountDownLatch recordsLatch = new CountDownLatch(NUMBER_OF_LINES);

        DebeziumEngine<ChangeEvent<SourceRecord, SourceRecord>> engine = builder
                .using(props)
                .using(new TestEngineConnectorCallback())
                .notifying((records, committer) -> {
                    assertThat(records.size()).isGreaterThanOrEqualTo(NUMBER_OF_LINES);
                    for (int i = 0; i < records.size(); i++) {
                        assertThat(records.get(i).value()).isInstanceOf(SourceRecord.class);
                        recordsLatch.countDown();
                    }
                    committer.markBatchFinished();
                }).build();

        engineExecSrv.submit(() -> {
            LoggingContext.forConnector(getClass().getSimpleName(), "", "engine");
            engine.run();
        });

        recordsLatch.await(AbstractConnectorTest.waitTimeForEngine(), TimeUnit.SECONDS);
        assertThat(recordsLatch.getCount()).isEqualTo(0);

        engine.close();
    }
}

/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.async;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;

import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.DebeziumException;
import io.debezium.annotation.VisibleForTesting;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.config.EmbeddedWorkerConfig;
import io.debezium.config.Instantiator;
import io.debezium.embedded.DebeziumEngineCommon;
import io.debezium.embedded.EmbeddedEngineChangeEvent;
import io.debezium.embedded.EmbeddedEngineConfig;
import io.debezium.embedded.EmbeddedEngineSignaler;
import io.debezium.embedded.EngineLoggingContext;
import io.debezium.embedded.RecordFanOut;
import io.debezium.embedded.Transformations;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.StopEngineException;
import io.debezium.engine.converter.HeaderConverter;
import io.debezium.engine.source.DebeziumSourceConnectorContext;
import io.debezium.engine.source.EngineSourceConnector;
import io.debezium.engine.source.EngineSourceConnectorContext;
import io.debezium.engine.source.EngineSourceTask;
import io.debezium.engine.source.EngineSourceTaskContext;
import io.debezium.engine.source.EngineTaskId;
import io.debezium.engine.spi.OffsetCommitPolicy;
import io.debezium.source.kafka.KafkaConnectSourceTaskContextAdapter;
import io.debezium.spi.storage.OffsetStorageReader;
import io.debezium.spi.storage.OffsetStorageWriter;
import io.debezium.spi.storage.OffsetStore;
import io.debezium.spi.storage.OffsetStoreProvider;
import io.debezium.storage.kafka.offset.KafkaConnectOffsetUtil;
import io.debezium.util.DelayStrategy;
import io.debezium.util.KafkaConnectUtil;

/**
 * Base class of the embedded engine implementations. It contains everything which doesn't depend on the way how the tasks are executed:
 * the connector lifecycle, the offset handling, the selection of the record processor and the engine state machine.
 * The subclasses provide the execution of the tasks and of the record processing.
 *
 * @param <R> the type of the records processed by the engine
 *
 * @author vjuranek
 */
public abstract class AbstractEmbeddedEngine<R> implements DebeziumEngine<R> {

    private static final Logger STATIC_LOGGER = LoggerFactory.getLogger(AbstractEmbeddedEngine.class);

    protected final Logger LOGGER = LoggerFactory.getLogger(getClass());

    protected final Configuration config;
    protected final io.debezium.util.Clock clock;
    protected final ClassLoader classLoader;
    protected final Consumer<R> consumer;
    protected final ChangeConsumer<R> handler;
    protected final CompletionCallback completionCallback;
    protected final Optional<ConnectorCallback> connectorCallback;
    protected final Configuration workerConfig;
    protected final OffsetCommitPolicy offsetCommitPolicy;
    protected final EngineSourceConnector connector;
    protected final Transformations transformations;
    protected final HeaderConverter headerConverter;
    protected final Function<SourceRecord, R> recordConverter;
    protected final Function<R, SourceRecord> sourceConverter;

    protected final AtomicReference<EngineState> state = new AtomicReference<>(EngineState.CREATING); // state must be changed only via setEngineState() method
    protected final List<EngineSourceTask> tasks = new ArrayList<>();
    protected final Lock offsetCommitLock = new ReentrantLock();
    // A latch to make sure close() method finishes before we call completion callback, see also DBZ-7496.
    protected final CountDownLatch shutDownLatch = new CountDownLatch(1);
    protected final AtomicReference<Throwable> offsetCommitFailure = new AtomicReference<>();
    protected Signaler signaler;
    protected final Shutdown<R> shutdown;
    protected final Watcher watcher;

    protected AbstractEmbeddedEngine(Properties config,
                                     Consumer<R> consumer,
                                     ChangeConsumer<R> handler,
                                     ClassLoader classLoader,
                                     io.debezium.util.Clock clock,
                                     CompletionCallback completionCallback,
                                     ConnectorCallback connectorCallback,
                                     OffsetCommitPolicy offsetCommitPolicy,
                                     HeaderConverter headerConverter,
                                     Function<SourceRecord, R> recordConverter,
                                     Shutdown<R> shutdown) {

        this.config = Configuration.from(Objects.requireNonNull(config, "A connector configuration must be specified."));
        this.consumer = consumer;
        this.handler = handler;
        this.classLoader = classLoader == null ? Instantiator.getClassLoader() : classLoader;
        this.clock = clock == null ? io.debezium.util.Clock.system() : clock;
        this.completionCallback = completionCallback != null ? completionCallback : new DefaultCompletionCallback();
        this.connectorCallback = Optional.ofNullable(connectorCallback);
        this.headerConverter = headerConverter;
        this.recordConverter = recordConverter;
        this.sourceConverter = (record) -> ((EmbeddedEngineChangeEvent<?, ?, ?>) record).sourceRecord();
        this.shutdown = shutdown;

        // Ensure either user ChangeConsumer or Consumer is provided and validate supported records ordering is provided when relevant.
        if (this.handler == null & this.consumer == null) {
            throw new DebeziumException("Either java.util.function.Consumer or DebeziumEngine.ChangeConsumer must be specified.");
        }
        if (this.handler == null && RecordProcessingOrder.parse(this.config.getString(AsyncEngineConfig.RECORD_PROCESSING_ORDER)) == null) {
            throw new DebeziumException(
                    String.format("'%s' is not a valid 'record.processing.order' options", this.config.getString(AsyncEngineConfig.RECORD_PROCESSING_ORDER)));
        }

        // Validate provided config and prepare Kafka worker config needed for Kafka stuff, like e.g. OffsetStore.
        if (!this.config.validateAndRecord(AsyncEngineConfig.CONNECTOR_FIELDS, LOGGER::error)) {
            DebeziumException e = new DebeziumException("Failed to start connector with invalid configuration (see logs for actual errors)", null);
            this.completionCallback.handle(false, "Failed to start connector with invalid configuration (see logs for actual errors)", e);
            throw e;
        }
        workerConfig = (new EmbeddedWorkerConfig(this.config.asMap(AsyncEngineConfig.ALL_FIELDS))).asDebeziumConfig();

        // Instantiate remaining required objects.
        try {
            this.offsetCommitPolicy = offsetCommitPolicy == null
                    ? Instantiator.getInstanceWithProperties(this.config.getString(AsyncEngineConfig.OFFSET_COMMIT_POLICY), config, this.classLoader)
                    : offsetCommitPolicy;
            transformations = new Transformations(Configuration.from(config));

            final Class<? extends SourceConnector> connectorClass = (Class<SourceConnector>) this.classLoader
                    .loadClass(this.config.getString(AsyncEngineConfig.CONNECTOR_CLASS));
            final SourceConnector connectConnector = connectorClass.getDeclaredConstructor().newInstance();
            this.connector = new EngineSourceConnector(connectConnector);
        }
        catch (Throwable t) {
            this.completionCallback.handle(false, "Failed to instantiate required class", t);
            throw new DebeziumException(t);
        }
        this.watcher = () -> () -> EngineState.POLLING_TASKS.equals(state.get());
    }

    protected List<EngineSourceTask> tasks() {
        return tasks;
    }

    @Override
    public void run() {
        Throwable exitError = null;
        try {
            LOGGER.debug("Initializing connector and starting it.");
            setEngineState(EngineState.CREATING, EngineState.INITIALIZING);
            connector.connectConnector().start(initializeConnector());
            LOGGER.debug("Calling connector callback after connector has started.");
            connectorCallback.ifPresent(ConnectorCallback::connectorStarted);

            LOGGER.debug("Creating source tasks.");
            setEngineState(EngineState.INITIALIZING, EngineState.CREATING_TASKS);
            createSourceTasks(connector, tasks);

            LOGGER.debug("Starting source tasks.");
            setEngineState(EngineState.CREATING_TASKS, EngineState.STARTING_TASKS);
            startSourceTasks(tasks);

            LOGGER.debug("Starting tasks polling.");
            setEngineState(EngineState.STARTING_TASKS, EngineState.POLLING_TASKS);
            runTasksPolling(tasks);

            // Check the state first - if the polling was stopped by calling close() method (not by throwing StopEngineException),
            // engine is already in STOPPING state.
            shutdownAfterPolling();
        }
        catch (Throwable t) {
            exitError = t;
            closeEngineWithException(exitError);
        }
        finally {
            finishShutDown(exitError);
        }
    }

    /**
     * Called on the engine thread when the polling has finished, to shut the engine down.
     * The default implementation does nothing when close() has already taken the shutdown over,
     * which is the case when close() performs the shutdown on the calling thread.
     * An engine whose close() only requests the shutdown must override this and always perform it.
     */
    protected void shutdownAfterPolling() {
        if (EngineState.canBeStopped(getEngineState())) {
            LOGGER.debug("Stopping " + getClass().getName());
            setEngineState(EngineState.POLLING_TASKS, EngineState.STOPPING);
            performShutdown(EngineState.POLLING_TASKS);
        }
    }

    /**
     * Starts the source tasks.
     * The implementation must guarantee that all the tasks are awaited to either start or fail before the method returns,
     * so that no resources are leaked, and that the failure of any task is propagated to the caller.
     *
     * @param tasks {@link List<EngineSourceTask>} of tasks to be started
     */
    protected abstract void startSourceTasks(List<EngineSourceTask> tasks) throws Exception;

    /**
     * Starts polling of the provided tasks and blocks until the polling of all the tasks eventually finishes.
     * The implementation must call the connector callbacks {@code pollingStarted} and {@code pollingStopped}
     * and must stop polling when the engine leaves the {@link EngineState#POLLING_TASKS} state.
     *
     * @param tasks {@link List<EngineSourceTask>} of source tasks which should poll for the records.
     */
    protected abstract void runTasksPolling(List<EngineSourceTask> tasks) throws Exception;

    /**
     * Stops all the connector's tasks. There are no checks if the tasks were fully started or already running, stop is always called.
     * The implementation must make sure that the offsets of the records which were already processed are committed
     * before the tasks are stopped and that it doesn't throw an exception, failures have to be recorded
     * (see {@link #recordFinalOffsetCommitFailure(Exception)}) or logged.
     *
     * @param tasks {@link List<EngineSourceTask>} of source tasks which should be stopped.
     */
    protected abstract void stopSourceTasks(List<EngineSourceTask> tasks);

    /**
     * Stops the machinery which runs the per-record tasks, i.e. the processing of the polled records.
     * The implementation must give the already submitted records a chance to finish and must guarantee
     * that no new record processing is started after the method returns.
     */
    protected abstract void stopRecordProcessing();

    /**
     * Stops the task polling if it hasn't stopped yet. Some tasks may be stuck in the polling, such tasks have to be interrupted.
     * The implementation must make the polling loops stop.
     */
    protected abstract void stopPolling();

    /**
     * Provides the {@link RecordFanOut} used by the record processors for running the per-record tasks.
     * The implementation must return the same instance for the whole life of the engine
     * and the instance must be usable until {@link #stopRecordProcessing()} is called.
     *
     * @return {@link RecordFanOut} used by the engine for the record processing.
     */
    protected abstract RecordFanOut recordFanOut();

    /**
     * Shuts down the engine.
     * The implementation must check that the engine can be stopped in its current state, move the engine into the
     * {@link EngineState#STOPPING} state via {@link #setEngineState(EngineState, EngineState)} and call {@link #performShutdown(EngineState)}.
     */
    @Override
    public abstract void close() throws IOException;

    /**
     * For backward compatibility with tests and for testing purposes ONLY. MUST NOT be used in user applications!
     * Exposes tasks to a use defined consumer, which allows to run the tasks in tests.
     *
     * @param consumer {@link Consumer} for running tasks.
     */
    @VisibleForTesting
    public void runWithTask(final Consumer<SourceTask> consumer) {
        for (EngineSourceTask task : tasks) {
            consumer.accept(task.connectTask());
        }
    }

    /**
     * Shuts down the engine. Currently, it's limited only to closing header converter and stopping the source connector.
     *
     * @param stateBeforeStop {@link EngineState} of the engine when the shutdown was requested.
     */
    protected void performShutdown(final EngineState stateBeforeStop) {
        try {
            stopConnector(tasks, stateBeforeStop);
        }
        catch (Exception e) {
            LOGGER.warn("Failed to stop connector properly: ", e);
        }
        if (headerConverter != null) {
            try {
                headerConverter.close();
            }
            catch (IOException e) {
                LOGGER.warn("Failed to close header converter: ", e);
            }
        }
        if (transformations != null) {
            try {
                transformations.close();
            }
            catch (IOException e) {
                LOGGER.warn("Failed to close transformations: ", e);
            }
        }
        shutDownLatch.countDown();
    }

    /**
     * Stops engine if needed upon the failure. The engine is stopped if it's not already stopped, or it's being stopped in right now.
     *
     * @param exitError {@link Throwable} which was thrown during the engine run and propagated to the main thread.
     */
    protected void closeEngineWithException(Throwable exitError) {
        LOGGER.error("Engine has failed with ", exitError);

        final EngineState stateBeforeStop = getEngineState();
        // Skip shutting down the engine if it's already being stopped.
        if (EngineState.canBeStopped(stateBeforeStop)) {
            LOGGER.debug("Stopping " + getClass().getName());
            setEngineState(stateBeforeStop, EngineState.STOPPING);
            try {
                performShutdown(stateBeforeStop);
            }
            catch (Throwable ct) {
                LOGGER.error("Failed to close the engine: ", ct);
            }
        }
    }

    /**
     * Finish engine shut down - move it into {@code STOPPED} state and call the completion callback.
     *
     * @param exitError {@link Throwable} which was thrown during engine run, {@code null} is engine finished without any issue.
     */
    protected void finishShutDown(Throwable exitError) {
        try {
            shutDownLatch.await(config.getLong(AsyncEngineConfig.TASK_MANAGEMENT_TIMEOUT_MS), TimeUnit.MILLISECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOGGER.warn("Interrupted while waiting for shutdown to finish.");
        }
        LOGGER.info("Engine is stopped.");
        setEngineState(EngineState.STOPPING, EngineState.STOPPED);
        final Throwable commitFailure = offsetCommitFailure.get();
        // The completion handler reports the cause of an ExecutionException, so the commit failure has to be attached to it.
        final Throwable reportedError = exitError instanceof ExecutionException && exitError.getCause() != null ? exitError.getCause() : exitError;
        if (reportedError != null && commitFailure != null && commitFailure != reportedError
                && !Arrays.asList(reportedError.getSuppressed()).contains(commitFailure)) {
            // The engine failed before the final commit; keep the commit failure visible as well.
            reportedError.addSuppressed(commitFailure);
        }
        LOGGER.debug("Calling completion handler.");
        callCompletionHandler(exitError != null ? exitError : commitFailure);
    }

    /**
     * Initialize all the required pieces for initialization of the connector and returns configuration of the connector.
     *
     * @return {@link Map<String, String>} with connector configuration.
     */
    protected Map<String, String> initializeConnector() throws Exception {
        LOGGER.debug("Preparing connector initialization");
        // Set the TCCL to the classloader used by engine. This is needed e.g. for Kafka classloaer which uses TCCL.
        final ClassLoader originalTccl = Thread.currentThread().getContextClassLoader();
        Thread.currentThread().setContextClassLoader(this.classLoader);
        try {
            final String engineName = config.getString(AsyncEngineConfig.ENGINE_NAME);
            final String connectorClassName = config.getString(AsyncEngineConfig.CONNECTOR_CLASS);
            final Map<String, String> connectorConfig = KafkaConnectUtil.validateAndGetConnectorConfig(workerConfig, connector.connectConnector(), connectorClassName);

            LOGGER.debug("Initializing offset store, offset reader and writer");
            final OffsetStore offsetStore = createAndStartOffsetStore(connectorConfig); // TODO pass only Debezium config instead of connectorConfig (Kafka config map)
            final OffsetStorageReader offsetReader = offsetStore.createReader(engineName);
            final OffsetStorageWriter offsetWriter = offsetStore.createWriter(engineName);

            LOGGER.debug("Initializing Connect connector itself");
            connector.initialize(new EngineSourceConnectorContext(this, offsetStore, offsetReader, offsetWriter));

            return connectorConfig;
        }
        finally {
            Thread.currentThread().setContextClassLoader(originalTccl);
        }
    }

    /**
     * Creates list of connector tasks to be started as the sources of records.
     *
     * @param connector {@link EngineSourceConnector} to which the source tasks belong to.
     * @param tasks {@link List<EngineSourceTask>} to be populated by the source tasks create in this method.
     */
    protected void createSourceTasks(final EngineSourceConnector connector, final List<EngineSourceTask> tasks)
            throws NoSuchMethodException, InvocationTargetException, InstantiationException, IllegalAccessException {
        final Class<? extends Task> taskClass = connector.connectConnector().taskClass();
        final List<Map<String, String>> taskConfigs = connector.connectConnector().taskConfigs(config.getInteger(CommonConnectorConfig.TASKS_MAX, 1));
        if (LOGGER.isDebugEnabled()) {
            LOGGER.debug("Following task configurations will be used for creating tasks:");
            for (int i = 0; i < taskConfigs.size(); i++) {
                LOGGER.debug("Config #{}: {}", i, Configuration.from(taskConfigs.get(i)).withMaskedPasswords());
            }
        }

        if (taskConfigs.size() < 1) {
            LOGGER.warn("No task configuration provided.");
        }
        else {
            LOGGER.debug("Creating {} instance(s) of source task(s)", taskConfigs.size());
        }
        // Set the TCCL while creating source tasks to properly load other service like e.g. Snapshot service.
        final ClassLoader originalTccl = Thread.currentThread().getContextClassLoader();
        Thread.currentThread().setContextClassLoader(this.classLoader);
        try {
            int taskId = 0;
            for (Map<String, String> taskConfig : taskConfigs) {
                final SourceTask task = (SourceTask) taskClass.getDeclaredConstructor().newInstance();
                final EngineTaskId connectorTaskId = new EngineTaskId(config.getString(EmbeddedEngineConfig.ENGINE_NAME.name()), ++taskId);
                final EngineSourceTaskContext taskContext = new EngineSourceTaskContext(
                        taskConfig,
                        connector.context().offsetStorageReader(),
                        connector.context().offsetStorageWriter(),
                        offsetCommitLock,
                        offsetCommitPolicy,
                        clock,
                        transformations,
                        connectorTaskId);
                // TODO: remove switching to Kafka
                task.initialize(
                        new KafkaConnectSourceTaskContextAdapter(taskContext.config(),
                                taskContext.offsetStorageReader()).getDelegate()); // Initialize Kafka Connect source task
                tasks.add(new EngineSourceTask(task, taskContext)); // Create new DebeziumSourceTask
            }
        }
        finally {
            Thread.currentThread().setContextClassLoader(originalTccl);
        }
    }

    /**
     * Select {@link RecordProcessor} class based on the user configuration.
     *
     * @return Name of the class which should be used for creating {@link RecordProcessor} instances.
     */
    protected String selectRecordProcessor() {
        // If the change consumer is provided, it has precedence over the consumer.
        if (handler != null && recordConverter == null) {
            LOGGER.info("Using {} processor", ParallelSmtBatchProcessor.class.getName());
            return ParallelSmtBatchProcessor.class.getName();
        }
        if (handler != null && recordConverter != null) {
            LOGGER.info("Using {} processor", ParallelSmtAndConvertBatchProcessor.class.getName());
            return ParallelSmtAndConvertBatchProcessor.class.getName();
        }

        // Only Consumer is used, records may be processed non-sequentially.
        final RecordProcessingOrder processingOrder = RecordProcessingOrder.parse(this.config.getString(AsyncEngineConfig.RECORD_PROCESSING_ORDER));
        if (processingOrder == RecordProcessingOrder.ORDERED && recordConverter == null) {
            LOGGER.info("Using {} processor", ParallelSmtConsumerProcessor.class.getName());
            return ParallelSmtConsumerProcessor.class.getName();
        }
        if (processingOrder == RecordProcessingOrder.ORDERED && recordConverter != null) {
            LOGGER.info("Using {} processor", ParallelSmtAndConvertConsumerProcessor.class.getName());
            return ParallelSmtAndConvertConsumerProcessor.class.getName();
        }
        if (processingOrder == RecordProcessingOrder.UNORDERED && recordConverter == null) {
            LOGGER.info("Using {} processor", ParallelSmtAsyncConsumerProcessor.class.getName());
            return ParallelSmtAsyncConsumerProcessor.class.getName();
        }
        if (processingOrder == RecordProcessingOrder.UNORDERED && recordConverter != null) {
            LOGGER.info("Using {} processor", ParallelSmtAndConvertAsyncConsumerProcessor.class.getName());
            return ParallelSmtAndConvertAsyncConsumerProcessor.class.getName();
        }

        throw new IllegalStateException("Unable to select RecordProcessor, this should never happen.");
    }

    /**
     * Instantiate {@link RecordProcessor} based on the class name deremined in {@link AbstractEmbeddedEngine#selectRecordProcessor()} method.
     *
     * @return {@link RecordProcessor} instance which will be used for processing the records.
     */
    protected RecordProcessor<?> createRecordProcessor(String processorClassName, EngineSourceTask task) {

        if (ParallelSmtBatchProcessor.class.getName().equals(processorClassName)) {
            return ParallelSmtBatchProcessor.create(new SourceRecordCommitter(task),
                    handler,
                    watcher,
                    shutdown,
                    shutdownWorkflow(),
                    config.asMap());
        }
        if (ParallelSmtAndConvertBatchProcessor.class.getName().equals(processorClassName)) {
            final SourceRecordCommitter sourceCommitter = new SourceRecordCommitter(task);
            return ParallelSmtAndConvertBatchProcessor.create(new ConvertingRecordCommitter(sourceCommitter),
                    sourceCommitter,
                    recordConverter,
                    handler,
                    watcher,
                    shutdown,
                    shutdownWorkflow(),
                    config.asMap());
        }
        if (ParallelSmtConsumerProcessor.class.getName().equals(processorClassName)) {
            return ParallelSmtConsumerProcessor.create(new SourceRecordCommitter(task),
                    consumer,
                    watcher,
                    shutdown,
                    shutdownWorkflow(),
                    config.asMap());
        }
        if (ParallelSmtAndConvertConsumerProcessor.class.getName().equals(processorClassName)) {
            return ParallelSmtAndConvertConsumerProcessor.create(new SourceRecordCommitter(task),
                    consumer,
                    recordConverter,
                    watcher,
                    shutdown,
                    shutdownWorkflow(),
                    config.asMap());
        }
        if (ParallelSmtAsyncConsumerProcessor.class.getName().equals(processorClassName)) {
            return ParallelSmtAsyncConsumerProcessor.create(new SourceRecordCommitter(task),
                    (Consumer<SourceRecord>) consumer,
                    shutdown,
                    shutdownWorkflow(),
                    transformations,
                    watcher,
                    config.asMap());
        }
        if (ParallelSmtAndConvertAsyncConsumerProcessor.class.getName().equals(processorClassName)) {
            return ParallelSmtAndConvertAsyncConsumerProcessor.create(new SourceRecordCommitter(task),
                    consumer,
                    recordConverter,
                    watcher,
                    shutdown,
                    shutdownWorkflow(),
                    transformations,
                    config.asMap());
        }

        throw new IllegalStateException("Unable to create RecordProcessor instance, this should never happen.");
    }

    protected Runnable shutdownWorkflow() {
        return () -> {
            try {
                close();
            }
            catch (IOException e) {
                throw new DebeziumException(e);
            }
        };
    }

    /**
     * Records the failure of the final offset commit done by {@link #stopSourceTasks(List)}, so the completion of the engine reports it.
     * The first failure is kept.
     *
     * @param e {@link Exception} which made the final offset commit fail.
     */
    protected void recordFinalOffsetCommitFailure(Exception e) {
        LOGGER.error("Failed to commit the offsets while stopping the task", e);
        final DebeziumException failure = e instanceof DebeziumException ? (DebeziumException) e
                : new DebeziumException("Failed to commit the offsets while stopping the task", e);
        offsetCommitFailure.compareAndSet(null, failure);
    }

    /**
     * Stops {@link OffsetStore} used by engine if there is any.
     * If engine fails during initialization phase before connector context is created, the reference may be {@code null} and in such this method does nothing.
     *
     * @param connectorContext {@link DebeziumSourceConnectorContext} used by the connector or {@code null} if the context hasn't been initialized yet.
     */
    protected void stopOffsetStore(final DebeziumSourceConnectorContext connectorContext) {
        if (connectorContext == null || connectorContext.offsetStore() == null) {
            LOGGER.debug("Offset store hasn't been initialized yet, closing of the offset store is skipped.");
            return;
        }

        LOGGER.debug("Stopping offset backing store.");
        try {
            connectorContext.offsetStore().stop();
        }
        catch (Exception e) {
            LOGGER.warn("Failed to stop offset backing store", e);
        }
    }

    /**
     * Stops connector's tasks if they are already running and then stops connector itself.
     *
     * @param tasks {@link List<EngineSourceTask>} of source task should be stopped now.
     */
    protected void stopConnector(final List<EngineSourceTask> tasks, final EngineState engineState) {
        if (EngineState.shouldStopTasks(engineState)) {
            LOGGER.debug("Tasks were already started, stopping record service and tasks.");
            stopRecordProcessing();
            stopPolling();
            stopSourceTasks(tasks);
        }
        stopOffsetStore(connector.context());
        LOGGER.debug("Stopping the connector.");
        connector.connectConnector().stop();
        LOGGER.debug("Calling connector callback after connector stop");
        connectorCallback.ifPresent(ConnectorCallback::connectorStopped);
    }

    /**
     * Calls provided implementation of {@link CompletionCallback}.
     *
     * @param error Error with which the engine has failed, {@code null} if the engine has finished successfully.
     */
    protected void callCompletionHandler(final Throwable error) {
        if (error == null) {
            completionCallback.handle(
                    true, String.format("Connector '%s' completed normally.", config.getString(AsyncEngineConfig.CONNECTOR_CLASS)), null);
        }
        else {
            final Throwable realError = error instanceof ExecutionException ? error.getCause() : error;
            completionCallback.handle(false, error.getMessage(), realError);
        }
    }

    /**
     * Gets the current state of the engine.
     *
     * @return current {@link EngineState} of the engine.
     */
    protected EngineState getEngineState() {
        return state.get();
    }

    /**
     * Sets the new state of the engine.
     * Initial state is always {@code EngineState.CREATING}.
     * State transition checks current engine state and if it doesn't correspond with expected state an exception is thrown as there is likely a bug in engine
     * implementation or usage.
     *
     * @param expectedState expected current {@link EngineState} of the engine.
     * @param requestedState new {@link EngineState} of the engine to be set.
     * @throws IllegalStateException The exception is thrown when expected engine state doesn't match the actual engine state.
     */
    protected void setEngineState(final EngineState expectedState, final EngineState requestedState) {
        if (!state.compareAndSet(expectedState, requestedState)) {
            throw new IllegalStateException(
                    String.format("Cannot change engine state to '%s' as the engine is not in expected state '%s', current engine state is '%s'",
                            requestedState, expectedState, state.get()));
        }
        LOGGER.info("Engine state has changed from '{}' to '{}'", expectedState, requestedState);
    }

    /**
     * Determines which offset backing store should be used, instantiate it and starts the offset store.
     * <p>
     * {@link OffsetStoreProvider} is loaded via ServiceLoader (SPI), either based on its name or fully qualified class name.
     * If it's not found, it falls back to loading Kafka-based store via direct instantiation.
     *
     * @param connectorConfig {@link Map<String, String>} with the connector configuration.
     * @return {@link OffsetStore} instance used by the engine.
     */
    protected OffsetStore createAndStartOffsetStore(final Map<String, String> connectorConfig) throws Exception {
        final String offsetStoreName = config.getString(AsyncEngineConfig.OFFSET_STORAGE);
        LOGGER.debug("Creating instance of offset store for '{}'", offsetStoreName);

        ServiceLoader<OffsetStoreProvider> providers = ServiceLoader.load(OffsetStoreProvider.class, classLoader);

        // Match by provider name first.
        Optional<OffsetStoreProvider> matchedProvider = providers.stream().map(ServiceLoader.Provider::get)
                .filter(p -> offsetStoreName.equals(p.getName())).findFirst();

        if (matchedProvider.isEmpty()) {
            // Match classname as a fallback.
            matchedProvider = providers.stream().map(ServiceLoader.Provider::get)
                    .filter(p -> p.getOffsetStoreClassName().isPresent())
                    .filter(p -> offsetStoreName.equals(p.getOffsetStoreClassName().get())).findFirst();
        }

        final OffsetStore offsetStore;
        if (matchedProvider.isPresent()) {
            LOGGER.info("Found offset store provider '{}' for '{}'", matchedProvider.get().getName(), offsetStoreName);
            offsetStore = matchedProvider.get().create(Configuration.from(connectorConfig));
        }
        else {
            // As the last resort, try legacy instantiation of Kafka OffsetBackingStore.
            LOGGER.debug("No ServiceLoader provider found for '{}', attempting direct instantiation of a Kafka OffsetBackingStore (legacy mode)", offsetStoreName);
            offsetStore = KafkaConnectOffsetUtil.createKafkaOffsetStoreWithAdapter(classLoader, offsetStoreName, connectorConfig);
        }

        // Configure and start the offset store
        try {
            LOGGER.debug("Configuring and starting offset store");
            offsetStore.configure(workerConfig);
            offsetStore.start();
        }
        catch (Throwable t) {
            LOGGER.debug("Failed to start offset store, stopping it now");
            try {
                offsetStore.stop();
            }
            catch (Exception stopException) {
                t.addSuppressed(stopException);
            }
            throw t;
        }

        LOGGER.info("Offset store '{}' successfully started", offsetStoreName);
        return offsetStore;
    }

    /**
     * Commits the offset to {@link OffsetStore} via {@link OffsetStorageWriter}.
     *
     * @param offsetWriter {@link OffsetStorageWriter} which performs the flushing the offset into {@link OffsetStore}.
     * @param offsetCommitLock {@link Lock} which serializes the offset commits on the {@code offsetWriter}.
     * @param commitTimeout amount of time to wait for offset flush to finish before it's aborted.
     * @param task {@link SourceTask} which performs the offset commit.
     * @param failOnError {@code true} to throw a {@link DebeziumException} when the flush fails, {@code false} to log the failure and
     *            return {@code false}. A flush with nothing to commit is not a failure and returns {@code false} in both cases.
     * @return {@code true} if the offset was successfully committed, {@code false} otherwise.
     * @throws DebeziumException if {@code failOnError} is {@code true} and the offsets could not be committed.
     */
    protected static boolean commitOffsets(final OffsetStorageWriter offsetWriter, final Lock offsetCommitLock, final io.debezium.util.Clock clock,
                                           final long commitTimeout, final SourceTask task, final boolean failOnError)
            throws InterruptedException, TimeoutException {
        if (!offsetCommitLock.tryLock(commitTimeout, TimeUnit.MILLISECONDS)) {
            if (failOnError) {
                throw new DebeziumException("Flush of the offsets skipped, concurrent flush didn't finish within " + commitTimeout + " ms.");
            }
            STATIC_LOGGER.warn("Flush of the offsets skipped, concurrent flush didn't finish within {} ms.", commitTimeout);
            return false;
        }
        try {
            final long timeout = clock.currentTimeInMillis() + commitTimeout;
            if (!offsetWriter.beginFlush(commitTimeout, TimeUnit.MILLISECONDS)) {
                STATIC_LOGGER.trace("No offset to be committed.");
                return false;
            }

            // A flush that could not start is handled after the try, so the catch below only sees the failures of the started flush.
            Future<Void> flush = null;
            try {
                flush = offsetWriter.doFlush((Throwable error, Void result) -> {
                });
                if (flush != null) {
                    flush.get(Math.max(timeout - clock.currentTimeInMillis(), 0), TimeUnit.MILLISECONDS);
                }
            }
            catch (InterruptedException e) {
                STATIC_LOGGER.debug("Flush of the offsets interrupted, canceling the flush.");
                offsetWriter.cancelFlush();
                throw e;
            }
            catch (Exception e) {
                offsetWriter.cancelFlush();
                if (failOnError) {
                    // Keep the exception if it's already a DebeziumException rather than wrapping it again.
                    throw e instanceof DebeziumException ? (DebeziumException) e
                            : new DebeziumException("Flush of the offsets failed, the offsets were not committed.", e);
                }
                STATIC_LOGGER.warn("Flush of the offsets failed, canceling the flush.", e);
                return false;
            }

            if (flush == null) {
                offsetWriter.cancelFlush();
                if (failOnError) {
                    throw new DebeziumException("Flushing process probably failed, the offsets were not committed.");
                }
                STATIC_LOGGER.warn("Flushing process probably failed, please check previous log for more details.");
                return false;
            }

            // The offsets are stored at this point, so a failure of the task commit is not a failure of the offset flush.
            try {
                task.commit();
            }
            catch (RuntimeException e) {
                STATIC_LOGGER.warn("The offsets were stored, but the task failed to commit them.", e);
            }
            return true;
        }
        finally {
            offsetCommitLock.unlock();
        }
    }

    @Override
    public Signaler getSignaler() {
        if (signaler == null) {
            var channels = tasks().stream()
                    .map(EngineSourceTask::signalChannelWriter)
                    .flatMap(Optional::stream)
                    .toList();

            signaler = new EmbeddedEngineSignaler(channels);
        }
        return signaler;
    }

    /**
     * Determines the size of the thread pool which will be used for processing records. The value can be either number (provided as a {@code String} value) or
     * a predefined placeholder from {@link ProcessingCores} enumeration.
     *
     * @param recordProcessingThreads Requested number of processing threads as a {@code String}. It can be a number or predefined placeholder.
     * @return Requested number of threads.
     */
    protected static int computeRecordThreads(final String recordProcessingThreads) {
        // First check if it's some our placeholder constant.
        final ProcessingCores pc = ProcessingCores.parse(recordProcessingThreads);
        if (pc != null) {
            return pc.getCores();
        }

        // If it's not a placeholder, assume it's a number and eventually throw an exception is it's not.
        final int cores = Integer.valueOf(recordProcessingThreads);
        if (cores <= 0) {
            throw new IllegalArgumentException("Number of cores cannot be negative or zero!");
        }
        return cores;
    }

    /**
     * Enum with possible placeholders for number of cores to be used record processing.
     * Currently only {@code AVAILABLE_CORES} for using all available cores is supported.
     */
    protected enum ProcessingCores {
        // Use all available cores of the machine.
        AVAILABLE_CORES("AVAILABLE_CORES", AsyncEngineConfig.AVAILABLE_CORES);

        private final String coresPlaceholder;
        private final int cores;

        ProcessingCores(final String coresPlaceholder, final int cores) {
            this.coresPlaceholder = coresPlaceholder;
            this.cores = cores;
        }

        public int getCores() {
            return cores;
        }

        public static ProcessingCores parse(final String value) {
            if (value == null) {
                return null;
            }
            final String trimmedValue = value.trim();
            for (ProcessingCores processingCores : ProcessingCores.values()) {
                if (processingCores.coresPlaceholder.equalsIgnoreCase(trimmedValue)) {
                    return processingCores;
                }
            }
            return null;
        }
    }

    /**
     * Determines how the records will be processed.
     * Currently only sequential processing ("ORDERED") and non-sequential processing ("UNORDERED") modes are supported.
     */
    protected enum RecordProcessingOrder {
        // All records will be processed in the same order in which were obtained from the database.
        ORDERED("ORDERED"),
        // Records will be processed in completely arbitrary order.
        UNORDERED("UNORDERED");
        // TODO
        // Records with the same key will be processed in the same order in which they were obtained from the database, but records with different keys may be processed
        // out of order.
        // ORDERED_PER_KEY

        private final String orderingPlaceholder;

        RecordProcessingOrder(final String orderingPlaceholder) {
            this.orderingPlaceholder = orderingPlaceholder;
        }

        public static RecordProcessingOrder parse(String value) {
            if (value == null) {
                return null;
            }
            final String trimmedValue = value.trim();
            for (RecordProcessingOrder processingOrder : RecordProcessingOrder.values()) {
                if (processingOrder.orderingPlaceholder.equalsIgnoreCase(trimmedValue)) {
                    return processingOrder;
                }
            }
            return null;
        }
    }

    /**
     * Default completion callback which just logs the error. If connector finishes successfully it does nothing.
     */
    private static class DefaultCompletionCallback implements CompletionCallback {
        @Override
        public void handle(final boolean success, final String message, final Throwable error) {
            if (!success) {
                STATIC_LOGGER.error(message, error);
            }
        }
    }

    /**
     * {@link Callable} which in the loop polls the connector for the records.
     * If there are any records, they are passed to the provided processor.
     * The {@link Callable} is {@link RetryingCallable} - if the {@link RetriableException}
     * is thrown, the {@link Callable} is executed again according to configured {@link DelayStrategy} and number of retries.
     *
     * The polling runs in an infinite polling loop until close() is called or exception is thrown.
     * The only exception is catching {@link StopEngineException}, which also leads to finishing the polling loop,
     * but in this case the shutdown is graceful.
     */
    public static class PollRecords extends RetryingCallable<Void> {
        final EngineSourceTask task;
        final RecordProcessor processor;
        final BooleanSupplier keepPolling;
        final Runnable onPollingThreadStart;
        final Runnable onPollingThreadEnd;
        private final SourceRecordCommitter committer;

        public PollRecords(final EngineSourceTask task, final RecordProcessor processor, final BooleanSupplier keepPolling,
                           final Runnable onPollingThreadStart, final Runnable onPollingThreadEnd) {
            super(Configuration.from(task.context().config()).getInteger(EmbeddedEngineConfig.ERRORS_MAX_RETRIES));
            this.task = task;
            this.processor = processor;
            this.keepPolling = keepPolling;
            this.onPollingThreadStart = onPollingThreadStart;
            this.onPollingThreadEnd = onPollingThreadEnd;
            this.committer = new SourceRecordCommitter(task);
        }

        @Override
        public Void doCall() throws Exception {
            // Mark the thread, so that the engine shutdown triggered from within the record processing (e.g. by a Shutdown
            // strategy, which calls close() synchronously on this thread) doesn't wait for the polling threads to terminate
            // and thus doesn't wait for itself.
            onPollingThreadStart.run();
            try {
                return pollRecords();
            }
            finally {
                onPollingThreadEnd.run();
            }
        }

        private Void pollRecords() throws Exception {
            while (keepPolling.getAsBoolean()) {
                STATIC_LOGGER.trace("Thread {} running task {} starts polling for records.", Thread.currentThread().getName(), task.connectTask());
                EngineLoggingContext.clear();
                final List<SourceRecord> changeRecords;
                try (EngineLoggingContext loggingContext = EngineLoggingContext.forTask(task.context().connectorTaskId())) {
                    changeRecords = task.connectTask().poll(); // blocks until there are values ...
                }
                STATIC_LOGGER.trace("Thread {} polled {} records.", Thread.currentThread().getName(), changeRecords == null ? "no" : changeRecords.size());
                if (changeRecords != null && !changeRecords.isEmpty()) {
                    try {
                        processor.processRecords(changeRecords);
                    }
                    catch (StopEngineException e) {
                        STATIC_LOGGER.debug("Interrupting polling loop due to receiving StopEngineException.");
                        break;
                    }
                }
                else {
                    STATIC_LOGGER.trace("No records.");
                    committer.markBatchFinished();
                }
            }
            return null;
        }

        @Override
        public DelayStrategy delayStrategy() {
            final Configuration config = Configuration.from(task.context().config());
            return DelayStrategy.exponential(Duration.ofMillis(config.getInteger(EmbeddedEngineConfig.ERRORS_RETRY_DELAY_INITIAL_MS)),
                    Duration.ofMillis(config.getInteger(EmbeddedEngineConfig.ERRORS_RETRY_DELAY_MAX_MS)));
        }
    }

    /**
     * The default implementation of {@link RecordCommitter}.
     * The implementation is not thread safe and the caller has to ensure it's used in thread safe manner.
     */
    private static class SourceRecordCommitter implements RecordCommitter<SourceRecord> {

        final SourceTask task;
        final OffsetStorageWriter offsetWriter;
        final Lock offsetCommitLock;
        final OffsetCommitPolicy offsetCommitPolicy;
        final io.debezium.util.Clock clock;
        final long commitTimeout;

        private long recordsSinceLastCommit = 0;
        private long timeOfLastCommitMillis = 0;

        SourceRecordCommitter(final EngineSourceTask task) {
            this.task = task.connectTask();
            this.offsetWriter = task.context().offsetStorageWriter();
            this.offsetCommitLock = task.context().offsetCommitLock();
            this.offsetCommitPolicy = task.context().offsetCommitPolicy();
            this.clock = task.context().clock();
            this.commitTimeout = Configuration.from(task.context().config()).getLong(EmbeddedEngineConfig.OFFSET_COMMIT_TIMEOUT_MS);
        }

        @Override
        public void markProcessed(SourceRecord record) throws InterruptedException {
            task.commitRecord(record, null);
            recordsSinceLastCommit += 1;
            offsetWriter.offset(record.sourcePartition(), record.sourceOffset());
        }

        @Override
        public void markBatchFinished() throws InterruptedException {
            final Duration durationSinceLastCommit = Duration.ofMillis(clock.currentTimeInMillis() - timeOfLastCommitMillis);
            if (offsetCommitPolicy.performCommit(recordsSinceLastCommit, durationSinceLastCommit)) {
                try {
                    if (commitOffsets(offsetWriter, offsetCommitLock, clock, commitTimeout, task, false)) {
                        recordsSinceLastCommit = 0;
                        timeOfLastCommitMillis = clock.currentTimeInMillis();
                    }
                }
                catch (TimeoutException e) {
                    throw new DebeziumException("Timed out while waiting for committing task offset", e);
                }
            }
        }

        @Override
        public void markProcessed(SourceRecord record, Offsets sourceOffsets) throws InterruptedException {
            DebeziumEngineCommon.SourceRecordOffsets offsets = (DebeziumEngineCommon.SourceRecordOffsets) sourceOffsets;
            SourceRecord recordWithUpdatedOffsets = new SourceRecord(record.sourcePartition(), offsets.getOffsets(), record.topic(),
                    record.kafkaPartition(), record.keySchema(), record.key(), record.valueSchema(), record.value(),
                    record.timestamp(), record.headers());
            markProcessed(recordWithUpdatedOffsets);
        }

        @Override
        public Offsets buildOffsets() {
            return new DebeziumEngineCommon.SourceRecordOffsets();
        }
    }

    /**
     * Implementation of {@link RecordCommitter} which convert records to {@link SourceRecord}s and pass them to {@link SourceRecordCommitter}.
     * The implementation is not thread safe and the caller has to ensure it's used in thread safe manner.
     */
    private class ConvertingRecordCommitter implements RecordCommitter<R> {

        private final SourceRecordCommitter delegate;

        ConvertingRecordCommitter(final SourceRecordCommitter delegate) {
            this.delegate = delegate;
        }

        @Override
        public void markProcessed(R record) throws InterruptedException {
            delegate.markProcessed(sourceConverter.apply(record));
        }

        @Override
        public void markBatchFinished() throws InterruptedException {
            delegate.markBatchFinished();
        }

        @Override
        public void markProcessed(R record, Offsets sourceOffsets) throws InterruptedException {
            delegate.markProcessed(sourceConverter.apply(record), sourceOffsets);
        }

        @Override
        public Offsets buildOffsets() {
            return delegate.buildOffsets();
        }
    }
}

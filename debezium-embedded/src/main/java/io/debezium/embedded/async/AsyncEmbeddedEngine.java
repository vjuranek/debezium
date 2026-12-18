/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.async;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;

import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.embedded.EmbeddedEngineConfig;
import io.debezium.embedded.EngineLoggingContext;
import io.debezium.embedded.ExecutorServiceFanOut;
import io.debezium.embedded.RecordFanOut;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.converter.HeaderConverter;
import io.debezium.engine.format.ChangeEventFormat;
import io.debezium.engine.format.KeyValueChangeEventFormat;
import io.debezium.engine.format.KeyValueHeaderChangeEventFormat;
import io.debezium.engine.source.EngineSourceTask;
import io.debezium.engine.source.EngineTaskId;
import io.debezium.engine.spi.OffsetCommitPolicy;
import io.debezium.spi.storage.OffsetStore;
import io.debezium.util.Threads;

/**
 * Implementation of {@link DebeziumEngine} which allows to run multiple tasks in parallel and also
 * allows to process part or whole record processing pipeline in parallel.
 *
 * @see <a href="https://github.com/debezium/debezium-design-documents/blob/main/DDD-7.md">DDD-7</a>
 *
 * @author vjuranek
 */
public final class AsyncEmbeddedEngine<R> extends AbstractEmbeddedEngine<R> implements AsyncEngineConfig {

    // Synchronized on itself, so that stopping the engine cannot miss a polling task that is just being submitted.
    private final List<Future<Void>> pollingFutures = new ArrayList<>();
    // Marks the threads which run the polling loop. The engine shutdown can be triggered from within the polling loop itself,
    // in which case it must not wait for the polling threads to terminate, as it would be waiting for itself.
    private final ThreadLocal<Boolean> pollingThread = ThreadLocal.withInitial(() -> false);
    private final ExecutorService taskService;
    private final ExecutorService recordService;
    private final RecordFanOut recordFanOut;

    private AsyncEmbeddedEngine(Properties config,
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
        super(config, consumer, handler, classLoader, clock, completionCallback, connectorCallback, offsetCommitPolicy, headerConverter, recordConverter, shutdown);

        // Create thread pools for executing tasks and record pipelines.
        taskService = Executors.newFixedThreadPool(this.config.getInteger(CommonConnectorConfig.TASKS_MAX, () -> 1));
        final String processingThreads = this.config.getString(AsyncEmbeddedEngine.RECORD_PROCESSING_THREADS);
        if (processingThreads == null || processingThreads.isBlank()) {
            // With an unbounded work queue a ThreadPoolExecutor never grows past its core size,
            // so the core must be the target parallelism; idle threads time out instead.
            final ThreadPoolExecutor defaultRecordService = new ThreadPoolExecutor(AsyncEngineConfig.AVAILABLE_CORES, AsyncEngineConfig.AVAILABLE_CORES,
                    60L, TimeUnit.SECONDS, new LinkedBlockingQueue<>());
            defaultRecordService.allowCoreThreadTimeOut(true);
            recordService = defaultRecordService;
        }
        else {
            recordService = Executors.newFixedThreadPool(computeRecordThreads(processingThreads));
        }
        this.recordFanOut = new ExecutorServiceFanOut(recordService);
    }

    @Override
    public void close() throws IOException {
        LOGGER.debug("Engine shutdown called.");
        // Actual engine state may change until we pass all the checks, but in such case we fail in setEngineState() method.
        final EngineState engineState = getEngineState();

        // Stopping the engine is not allowed from State.STARING_TASKS as we typically open connections during this phase and shutdown in another thread
        // may result in leaked connections and/or other unwanted side effects.
        // If the state in `engineState` is State.STARTING_CONNECTOR and the state has changed to State.STARING_TASKS now, we fail in setEngineState() right after
        // these checks, so we fail before calling actual engine shutdown.
        // Vice versa, if the state is State.STARTING_CONNECTOR, and we succeeded with setting the state to State.STOPPING, we eventually fail to set state before
        // calling startSourceTasks() as the state is not State.STARTING_CONNECTOR anymore.
        // See https://issues.redhat.com/browse/DBZ-2534 for more details.
        if (engineState == EngineState.STARTING_TASKS) {
            throw new IllegalStateException("Cannot stop engine while tasks are starting, this may lead to leaked resource. Wait for the tasks to be fully started.");
        }

        // Stopping the tasks should be idempotent, but who knows, better to avoid situation when stop is called multiple times.
        if (engineState == EngineState.STOPPING) {
            throw new IllegalStateException("Engine is already being shutting down.");
        }

        // Stopping already stopped engine very likely signals an error in the code using Debezium engine.
        // Moreover, doing any operations with already stopped engine is forbidden.
        if (engineState == EngineState.STOPPED) {
            throw new IllegalStateException("Engine has been already shut down.");
        }

        LOGGER.debug("Stopping " + AsyncEmbeddedEngine.class.getName());
        // Engine state must not change during the checks above and has to be the same as the one stored in the `engineState`.
        setEngineState(engineState, EngineState.STOPPING);
        performShutdown(engineState);
    }

    /**
     * Starts the source tasks.
     * The caller is responsible for handling possible error states.
     * However, all the tasks are awaited to either start of fail.
     *
     * @param tasks {@link List<EngineSourceTask>} of tasks to be started
     */
    @Override
    protected void startSourceTasks(final List<EngineSourceTask> tasks) throws Exception {
        LOGGER.debug("Starting source connector tasks.");
        final ExecutorCompletionService<Void> taskCompletionService = new ExecutorCompletionService(taskService);
        // Set the TCCL for the threads while starting the tasks.
        final ClassLoader originalTccl = Thread.currentThread().getContextClassLoader();
        for (EngineSourceTask task : tasks) {
            taskCompletionService.submit(() -> {
                EngineLoggingContext.clear();
                try (EngineLoggingContext loggingContext = EngineLoggingContext.forTask(task.context().connectorTaskId())) {
                    Thread.currentThread().setContextClassLoader(this.classLoader);
                    task.connectTask().start(task.context().config());
                }
                finally {
                    Thread.currentThread().setContextClassLoader(originalTccl);
                }
                return null;
            });
        }

        final long taskStartupTimeout = config.getLong(AsyncEngineConfig.TASK_MANAGEMENT_TIMEOUT_MS);
        LOGGER.info("Waiting max. for {} ms for individual source tasks to start.", taskStartupTimeout);
        final int nTasks = tasks.size();
        Exception error = null;
        int failedTasks = 0;
        // To avoid leaked resources, we have to ensure that all tasks that were scheduled to start are really started before we continue with the execution in
        // the main (engine) thread and change engine state. If any of the scheduled tasks has failed, catch the exception, wait for other tasks to start and then
        // re-throw the exception and let engine stop already running tasks gracefully during the engine shutdown.
        for (int i = 0; i < nTasks; i++) {
            try {
                final Future<Void> taskFuture = taskCompletionService.poll(taskStartupTimeout, TimeUnit.MILLISECONDS);
                if (taskFuture != null) {
                    taskFuture.get(); // we need to retrieve the results to propagate eventual exceptions
                }
                else {
                    throw new InterruptedException("Time out while waiting for source task to start.");
                }

                LOGGER.debug("Started task #{} out of {} tasks.", i + 1, nTasks);
            }
            catch (Exception e) {
                LOGGER.debug("Task #{} (out of {} tasks) failed to start. Failed with", i + 1, nTasks, e);
                failedTasks++;

                // Store only the first error.
                if (error == null) {
                    error = e;
                }
                continue;
            }
            LOGGER.debug("Calling connector callback after task is started.");
            // TODO improve Debezium API and provide more info to the callback like id and config
            connectorCallback.ifPresent(ConnectorCallback::taskStarted);
        }

        // If at least one task failed to start, re-throw exception and abort the start of the connector.
        if (error != null) {
            LOGGER.error("{} task(s) out of {} failed to start.", failedTasks, nTasks);
            throw error;
        }
        else {
            LOGGER.info("All tasks have started successfully.");
        }
    }

    /**
     * Schedules polling of provided tasks and wait until all polling tasks eventually finish.
     *
     * @param tasks {@link List<EngineSourceTask>} of source tasks which should poll for the records.
     */
    @Override
    protected void runTasksPolling(final List<EngineSourceTask> tasks)
            throws ExecutionException {
        LOGGER.debug("Calling connector callback before starting polling.");
        connectorCallback.ifPresent(ConnectorCallback::pollingStarted);

        LOGGER.debug("Starting tasks polling.");
        final ExecutorCompletionService<Void> taskCompletionService = new ExecutorCompletionService(taskService);
        final String processorClassName = selectRecordProcessor();
        try {
            for (EngineSourceTask task : tasks) {
                final RecordProcessor<?> processor = createRecordProcessor(processorClassName, task);
                processor.initialize(recordFanOut(), transformations);
                synchronized (pollingFutures) {
                    pollingFutures.add(taskCompletionService.submit(
                            new PollRecords(task, processor, () -> getEngineState() == EngineState.POLLING_TASKS, () -> pollingThread.set(true), pollingThread::remove)));
                }
            }
        }
        catch (RejectedExecutionException e) {
            if (getEngineState().compareTo(EngineState.POLLING_TASKS) > 0) {
                LOGGER.debug("Engine stopped while submitting polling tasks, ignoring RejectedExecutionException and exiting gracefully.");
                return;
            }
            else {
                throw e;
            }
        }

        for (int i = 0; i < tasks.size(); i++) {
            try {
                taskCompletionService.take().get();
            }
            catch (InterruptedException | CancellationException e) {
                // We may hit here also RejectedExecutionException when the is another batch submitted for processing,
                // but for now we don't catch it and let pass it to the user in CompletionCallback so the user can react to it.
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                LOGGER.info("Task interrupted while polling.");
            }
            LOGGER.debug("Task #{} out of {} tasks has stopped polling.", i, tasks.size());
        }

        LOGGER.debug("Calling connector callback after polling has stopped.");
        connectorCallback.ifPresent(ConnectorCallback::pollingStopped);
    }

    /**
     * Shuts down the {@link ExecutorService} which processes the change event records.
     * Waits {@code RECORD_PROCESSING_SHUTDOWN_TIMEOUT_MS} milliseconds for already submitted records to finish.
     * If the specified timeout is exceeded, the service is shut down immediately.
     */
    @Override
    protected void stopRecordProcessing() {
        LOGGER.debug("Stopping records service.");
        final long shutdownTimeout = config.getLong(AsyncEngineConfig.RECORD_PROCESSING_SHUTDOWN_TIMEOUT_MS);
        try {
            recordService.shutdown();
            recordService.awaitTermination(shutdownTimeout, TimeUnit.MILLISECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOGGER.info("Timed out while waiting for record service shutdown. Shutting it down immediately.");
        }
        finally {
            recordService.shutdownNow();
        }
    }

    /**
     * Stops task polling if they haven't stopped yet. Some tasks may be stuck in the polling, we should interrupt such tasks.
     */
    @Override
    protected void stopPolling() {
        synchronized (pollingFutures) {
            for (Future<Void> pollingFuture : pollingFutures) {
                if (!pollingFuture.isDone()) {
                    pollingFuture.cancel(true);
                }
            }
        }
    }

    /**
     * Waits up to {@code task.management.timeout.ms} for the polling threads to finish, so that the tasks are stopped only after
     * the in-flight batches are committed and never confirm offsets which aren't stored.
     * <p>
     * This wait is needed because the tasks are stopped on a dedicated executor (see {@link #stopSourceTasks(List)}) and therefore
     * the stop may run in parallel with a polling thread which is still processing a batch. {@code markProcessed()} advances the
     * in-memory offsets of the {@link SourceTask}, while only {@code commitOffsets()} stores them into the {@link OffsetStore}.
     * If the polling thread advanced the offsets after the final commit, {@code SourceTask.stop()} would confirm to the database
     * positions which were never stored (e.g. PostgreSQL would release the WAL for them) and the records in between would be lost
     * after the engine is restarted.
     */
    private void awaitPollingTermination() {
        if (pollingThread.get()) {
            return;
        }
        taskService.shutdown();
        try {
            if (!taskService.awaitTermination(config.getLong(AsyncEngineConfig.TASK_MANAGEMENT_TIMEOUT_MS), TimeUnit.MILLISECONDS)) {
                LOGGER.warn("Polling of the tasks hasn't finished within the task management timeout, stopping the tasks anyway.");
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Stops all the connector's tasks. There are no checks if the tasks were fully stated or already running, stop is always called.
     * Also tries to stop all the other tasks which may be still running or awaiting execution in the task's thread pool.
     *
     * @param tasks {@link List<EngineSourceTask>} of source tasks which should be stopped.
     */
    @Override
    protected void stopSourceTasks(final List<EngineSourceTask> tasks) {
        // Clear interrupt flag so the graceful stop of the tasks is always attempted.
        Thread.interrupted();
        awaitPollingTermination();
        // The stop of the tasks has to run on a dedicated executor. When it's submitted to taskService, it's never scheduled in case
        // the polling threads are starved, see dbz#2442.
        final ExecutorService stopTaskService = Threads.newFixedThreadPool(AsyncEmbeddedEngine.class,
                config.getString(EmbeddedEngineConfig.ENGINE_NAME), "task-stop", Math.max(tasks.size(), 1));
        final Set<EngineTaskId> tasksNotStopped = ConcurrentHashMap.newKeySet();
        tasks.forEach(task -> tasksNotStopped.add(task.context().connectorTaskId()));
        try {
            LOGGER.debug("Stopping source connector tasks.");
            final ExecutorCompletionService<Void> taskCompletionService = new ExecutorCompletionService(stopTaskService);
            final ClassLoader originalTccl = Thread.currentThread().getContextClassLoader();
            for (EngineSourceTask task : tasks) {
                final long commitTimeout = Configuration.from(task.context().config()).getLong(EmbeddedEngineConfig.OFFSET_COMMIT_TIMEOUT_MS);
                taskCompletionService.submit(() -> {
                    EngineLoggingContext.clear();
                    try (EngineLoggingContext loggingContext = EngineLoggingContext.forTask(task.context().connectorTaskId())) {
                        Thread.currentThread().setContextClassLoader(this.classLoader);
                        try {
                            LOGGER.debug("Committing task's offset.");
                            commitOffsets(task.context().offsetStorageWriter(), task.context().offsetCommitLock(), task.context().clock(), commitTimeout,
                                    task.connectTask(), true);
                        }
                        catch (InterruptedException e) {
                            // Keep the interrupt status for the rest of the stop; the failure is still recorded below.
                            Thread.currentThread().interrupt();
                            recordFinalOffsetCommitFailure(e);
                        }
                        catch (Exception e) {
                            // Any failure here (including the checked ones and runtime exceptions escaping the writer) would otherwise only reach
                            // the poll loop as an ExecutionException. The records were handed to the consumer, but their offsets are not stored.
                            recordFinalOffsetCommitFailure(e);
                        }
                        finally {
                            LOGGER.debug("Stopping Connect task.");
                            task.connectTask().stop();
                            tasksNotStopped.remove(task.context().connectorTaskId());
                        }
                    }
                    finally {
                        Thread.currentThread().setContextClassLoader(originalTccl);
                    }
                    return null;
                });
            }

            final long taskStopTimeout = config.getLong(AsyncEngineConfig.TASK_MANAGEMENT_TIMEOUT_MS);
            LOGGER.debug("Waiting max. for {} ms for individual source tasks to stop.", taskStopTimeout);
            final int nTasks = tasks.size();
            final long startTime = System.nanoTime();
            for (int i = 0; i < nTasks; i++) {
                final Future<Void> taskFuture = taskCompletionService.poll(taskStopTimeout, TimeUnit.MILLISECONDS);
                if (taskFuture != null) {
                    taskFuture.get(0, TimeUnit.MILLISECONDS); // we need to retrieve the results to propagate eventual exceptions
                }
                else {
                    throw new InterruptedException("Time out while waiting for source task to stop.");
                }
                // TODO move back to debug level once we stabilize the testsuite (or add similar log on info level for starting the tasks)
                LOGGER.info("Stopped task #{} out of {} tasks (it took {} ms to stop the task).", i + 1, nTasks, (System.nanoTime() - startTime) / 1_000_000);
                LOGGER.debug("Calling connector callback after task is stopped.");
                // TODO improve Debezium API and provide more info to the callback like id and config
                connectorCallback.ifPresent(ConnectorCallback::taskStopped);
            }

            // Some threads can still run start or poll tasks.
            LOGGER.debug("Stopping all remaining tasks if there are any.");
            taskService.shutdown();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOGGER.warn("Stopping of the tasks was interrupted, shutting down immediately.");
        }
        catch (Exception e) {
            LOGGER.warn("Failure during stopping tasks, stopping them immediately. Failed with ", e);
        }
        finally {
            // Make sure both executors are shut down and no other tasks can be run.
            taskService.shutdownNow();
            stopTaskService.shutdownNow();
            if (!tasksNotStopped.isEmpty()) {
                LOGGER.warn("Stopping of task(s) {} timed out or failed, the task(s) may still be running.", tasksNotStopped);
            }
        }
    }

    @Override
    protected RecordFanOut recordFanOut() {
        return recordFanOut;
    }

    /**
     * Implementation of {@link Builder} which creates {@link AsyncEmbeddedEngine}.
     */
    public static final class AsyncEngineBuilder<R> extends AbstractEngineBuilder<R> {

        AsyncEngineBuilder() {
            super();
        }

        AsyncEngineBuilder(ChangeEventFormat<?> format) {
            super(format);
        }

        AsyncEngineBuilder(KeyValueChangeEventFormat<?, ?> format) {
            super(format);
        }

        AsyncEngineBuilder(KeyValueHeaderChangeEventFormat<?, ?, ?> format) {
            super(format);
        }

        @Override
        public DebeziumEngine<R> build() {
            if (converterBuilder != null) {
                headerConverter = converterBuilder.headerConverter();
                recordConverter = converterBuilder.toFormat(headerConverter);
            }
            return new AsyncEmbeddedEngine(config,
                    consumer,
                    handler,
                    classLoader,
                    clock,
                    completionCallback,
                    connectorCallback,
                    offsetCommitPolicy,
                    headerConverter,
                    recordConverter,
                    shutdown);
        }
    }
}

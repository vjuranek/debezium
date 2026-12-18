/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.structured;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Function;

import org.apache.kafka.connect.source.SourceRecord;

import io.debezium.DebeziumException;
import io.debezium.config.Configuration;
import io.debezium.embedded.EmbeddedEngineConfig;
import io.debezium.embedded.EngineLoggingContext;
import io.debezium.embedded.RecordFanOut;
import io.debezium.embedded.async.AbstractEmbeddedEngine;
import io.debezium.embedded.async.AbstractEngineBuilder;
import io.debezium.embedded.async.AsyncEngineConfig;
import io.debezium.embedded.async.EngineState;
import io.debezium.embedded.async.RecordProcessor;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.converter.HeaderConverter;
import io.debezium.engine.format.ChangeEventFormat;
import io.debezium.engine.format.KeyValueChangeEventFormat;
import io.debezium.engine.format.KeyValueHeaderChangeEventFormat;
import io.debezium.engine.source.EngineSourceTask;
import io.debezium.engine.source.EngineTaskId;
import io.debezium.engine.spi.OffsetCommitPolicy;

/**
 * Implementation of {@link DebeziumEngine} which runs the tasks on virtual threads using {@link StructuredTaskScope}.
 * <p>
 * Three scopes run in strict sequence on the thread which called {@link #run()}: the first one starts the tasks, the second one
 * polls them and the third one stops them. {@link #close()} only requests the shutdown, the teardown is done by the thread which runs the engine.
 *
 * @param <R> the type of the records processed by the engine
 */
public final class StructuredEmbeddedEngine<R> extends AbstractEmbeddedEngine<R> implements StructuredEngineConfig {

    private static final Object SHUTDOWN_SENTINEL = new Object();
    /** Bound inside every thread the engine owns, so close() can tell an in-engine caller from an outside one. */
    private static final ScopedValue<Object> INSIDE_ENGINE = ScopedValue.newInstance();

    private final AtomicReference<Thread> ownerThread = new AtomicReference<>();
    private final AtomicBoolean shutdownPerformed = new AtomicBoolean();
    /** Counted down by close(), and by the last polling loop which exits on its own. */
    private final CountDownLatch pollingShouldEnd = new CountDownLatch(1);
    private final ThreadFactory threadFactory;
    private final VirtualThreadFanOut recordFanOut;
    private final ReentrantLock batchLock = new ReentrantLock();
    private final Condition noBatchInFlight = batchLock.newCondition();
    /** The number of the polled batches which are being processed right now, guarded by {@link #batchLock}. */
    private int batchesInFlight;
    /** Set by close() when it leaves the teardown to the engine thread, which therefore has to do it even if the polling fails. */
    private volatile boolean teardownLeftToEngineThread;

    private StructuredEmbeddedEngine(Properties config,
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

        final String engineName = this.config.getString(EmbeddedEngineConfig.ENGINE_NAME);
        final String prefix = "debezium-" + engineName + "-";
        final var threadsType = ThreadsType.parse(this.config.getString(StructuredEngineConfig.ENGINE_THREADS_TYPE));
        if (threadsType == null) {
            throw new DebeziumException(
                    String.format("'%s' is not a valid '%s' option", this.config.getString(StructuredEngineConfig.ENGINE_THREADS_TYPE),
                            StructuredEngineConfig.ENGINE_THREADS_TYPE.name()));
        }
        this.threadFactory = switch (threadsType) {
            case VIRTUAL -> Thread.ofVirtual().name(prefix, 0).factory();
            case PLATFORM -> Thread.ofPlatform().name(prefix, 0).factory();
        };

        final String processingThreads = this.config.getString(StructuredEngineConfig.RECORD_PROCESSING_THREADS);
        final int recordThreads = processingThreads == null || processingThreads.isBlank()
                ? AsyncEngineConfig.AVAILABLE_CORES
                : computeRecordThreads(processingThreads);
        this.recordFanOut = new VirtualThreadFanOut(engineName, recordThreads, StructuredEmbeddedEngine::insideEngine,
                () -> getEngineState() != EngineState.POLLING_TASKS);
    }

    @Override
    public void run() {
        ownerThread.set(Thread.currentThread());
        try {
            super.run();
        }
        finally {
            ownerThread.set(null);
        }
    }

    /**
     * The engine thread always performs the shutdown, as {@link #close()} only requests it while the engine is polling.
     */
    @Override
    protected void shutdownAfterPolling() {
        if (EngineState.canBeStopped(getEngineState())) {
            setEngineState(EngineState.POLLING_TASKS, EngineState.STOPPING);
        }
        performShutdown(EngineState.POLLING_TASKS);
    }

    /**
     * If {@link #close()} moved the engine to the {@code STOPPING} state and left the teardown to the engine thread, the parent
     * skips the shutdown of the failed engine, so it has to be performed here.
     */
    @Override
    protected void closeEngineWithException(final Throwable exitError) {
        super.closeEngineWithException(exitError);
        if (teardownLeftToEngineThread) {
            performShutdown(EngineState.POLLING_TASKS);
        }
    }

    /**
     * Makes it impossible to run the shutdown twice.
     */
    @Override
    protected void performShutdown(final EngineState stateBeforeStop) {
        if (shutdownPerformed.compareAndSet(false, true)) {
            super.performShutdown(stateBeforeStop);
        }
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

        // Engine state must not change during the checks above and has to be the same as the one stored in the `engineState`.
        setEngineState(engineState, EngineState.STOPPING);

        final boolean engineThreadDoesTeardown = ownerThread.get() != null && engineState == EngineState.POLLING_TASKS;
        teardownLeftToEngineThread = engineThreadDoesTeardown;

        // Wake the polling loops and the supervisor.
        pollingShouldEnd.countDown();

        if (!engineThreadDoesTeardown) {
            // The engine thread is not inside the polling scope, so it will never reach the teardown. Do it here.
            performShutdown(engineState);
            return;
        }
        if (INSIDE_ENGINE.isBound() || Thread.currentThread() == ownerThread.get()) {
            // Called from one of the engine's own threads, e.g. by a ShutdownStrategy evaluated while a record
            // is being processed, or by a connector callback. Returning at once lets that thread finish, which lets the polling
            // loop exit, which lets the engine thread run the teardown. Waiting here would wait for this very thread.
            return;
        }
        if (!awaitShutdown()) {
            // A thread which cannot be interrupted, e.g. a consumer blocked on a lock, keeps the polling scope open and so the engine
            // thread never reaches the teardown. Do it here, the same way the async engine stops the tasks after the timeout.
            LOGGER.warn("The engine has not shut down within the task management timeout, stopping the tasks anyway.");
            performShutdown(engineState);
        }
    }

    private boolean awaitShutdown() {
        try {
            return shutDownLatch.await(config.getLong(AsyncEngineConfig.TASK_MANAGEMENT_TIMEOUT_MS), TimeUnit.MILLISECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return true;
        }
    }

    /**
     * Starts the source tasks in the first scope. The scope never cancels early, so that all the tasks are awaited to either start or fail,
     * and no half-started task leaks a connection.
     *
     * @param tasks {@link List<EngineSourceTask>} of tasks to be started
     */
    @Override
    protected void startSourceTasks(final List<EngineSourceTask> tasks) throws Exception {
        LOGGER.debug("Starting source connector tasks.");
        final long timeout = config.getLong(AsyncEngineConfig.TASK_MANAGEMENT_TIMEOUT_MS);
        LOGGER.info("Waiting max. for {} ms for individual source tasks to start.", timeout);
        final List<StructuredTaskScope.Subtask<Void>> started;
        try (var scope = StructuredTaskScope.open(
                StructuredTaskScope.Joiner.<Void> allUntil(subtask -> false),
                cf -> cf.withName("task-start").withThreadFactory(threadFactory).withTimeout(Duration.ofMillis(timeout)))) {
            for (EngineSourceTask task : tasks) {
                scope.fork(insideEngine(() -> startTask(task)));
            }
            started = scope.join();
        }

        final int nTasks = tasks.size();
        Throwable error = null;
        int failedTasks = 0;
        for (int i = 0; i < started.size(); i++) {
            final var subtask = started.get(i);
            if (subtask.state() == StructuredTaskScope.Subtask.State.SUCCESS) {
                LOGGER.debug("Started task #{} out of {} tasks.", i + 1, nTasks);
                LOGGER.debug("Calling connector callback after task is started.");
                connectorCallback.ifPresent(ConnectorCallback::taskStarted);
                continue;
            }
            // A subtask which hasn't completed when the timeout expired is a failure as well.
            final Throwable failure = subtask.state() == StructuredTaskScope.Subtask.State.FAILED
                    ? subtask.exception()
                    : new InterruptedException("Time out while waiting for source task to start.");
            LOGGER.debug("Task #{} (out of {} tasks) failed to start. Failed with", i + 1, nTasks, failure);
            failedTasks++;

            // Store only the first error.
            if (error == null) {
                error = failure;
            }
        }

        // If at least one task failed to start, re-throw exception and abort the start of the connector.
        if (error != null) {
            LOGGER.error("{} task(s) out of {} failed to start.", failedTasks, nTasks);
            throw error instanceof Exception ? (Exception) error : new DebeziumException(error);
        }
        LOGGER.info("All tasks have started successfully.");
    }

    private Void startTask(final EngineSourceTask task) throws Exception {
        final ClassLoader originalTccl = Thread.currentThread().getContextClassLoader();
        EngineLoggingContext.clear();
        try (EngineLoggingContext loggingContext = EngineLoggingContext.forTask(task.context().connectorTaskId())) {
            Thread.currentThread().setContextClassLoader(this.classLoader);
            task.connectTask().start(task.context().config());
        }
        finally {
            Thread.currentThread().setContextClassLoader(originalTccl);
        }
        return null;
    }

    /**
     * Polls the tasks in the second scope and blocks until all the polling loops have finished.
     * When the scope is left, no polling work can still be running.
     *
     * @param tasks {@link List<EngineSourceTask>} of source tasks which should poll for the records.
     */
    @Override
    protected void runTasksPolling(final List<EngineSourceTask> tasks) throws Exception {
        LOGGER.debug("Calling connector callback before starting polling.");
        connectorCallback.ifPresent(ConnectorCallback::pollingStarted);
        if (getEngineState() != EngineState.POLLING_TASKS) {
            // The callback has closed the engine, so there is nothing to poll and the polling has never really started.
            LOGGER.debug("Engine stopped in the polling started callback, polling is skipped.");
            return;
        }

        LOGGER.debug("Starting tasks polling.");
        final String processorClassName = selectRecordProcessor();
        final CountDownLatch allPollingLoopsFinished = new CountDownLatch(tasks.size());
        final List<StructuredTaskScope.Subtask<Object>> polls = new ArrayList<>(tasks.size());

        try (var scope = StructuredTaskScope.open(
                StructuredTaskScope.Joiner.<Object> allUntil(
                        subtask -> subtask.state() == StructuredTaskScope.Subtask.State.SUCCESS && subtask.get() == SHUTDOWN_SENTINEL),
                cf -> cf.withName("task-poll").withThreadFactory(threadFactory))) {

            scope.fork(insideEngine(this::supervisePolling));

            for (EngineSourceTask task : tasks) {
                final RecordProcessor<?> processor = createRecordProcessor(processorClassName, task);
                processor.initialize(recordFanOut(), transformations);
                final RecordProcessor<?> trackedProcessor = records -> {
                    batchStarted();
                    try {
                        processor.processRecords(records);
                    }
                    finally {
                        batchFinished();
                    }
                };
                // The two thread hooks are empty: they run once per retry attempt, so they cannot count a batch.
                final Callable<Void> poll = new PollRecords(task, trackedProcessor, () -> getEngineState() == EngineState.POLLING_TASKS, () -> {
                }, () -> {
                });
                polls.add(scope.fork(insideEngine(() -> {
                    try {
                        return poll.call();
                    }
                    finally {
                        // Counted here and not in the PollRecords hooks, as these run once per retry attempt.
                        allPollingLoopsFinished.countDown();
                        if (allPollingLoopsFinished.getCount() == 0) {
                            pollingShouldEnd.countDown();
                        }
                    }
                })));
            }
            scope.join();
        }
        // When the try-with-resources block is left, no polling work can still be running.
        LOGGER.debug("Calling connector callback after polling has stopped.");
        connectorCallback.ifPresent(ConnectorCallback::pollingStopped);
        propagateFirstPollingFailure(polls);
    }

    /**
     * Waits until a shutdown is requested or every polling loop has finished on its own, and then gives the
     * batches which are being processed a grace period to finish and to commit their offsets.
     * A loop which is not processing a batch is idle, most likely blocked in SourceTask.poll(), so there is nothing to wait for.
     * Returning the sentinel cancels the scope, which interrupts any loop still blocked in SourceTask.poll()
     * and waits for it. That is what makes "polling has stopped" true at the end of the scope, which in turn
     * is what stops a task from being stopped while a polling thread is still advancing its offsets.
     */
    private Object supervisePolling() throws InterruptedException {
        pollingShouldEnd.await();
        awaitNoBatchInFlight(TimeUnit.MILLISECONDS.toNanos(config.getLong(AsyncEngineConfig.RECORD_PROCESSING_SHUTDOWN_TIMEOUT_MS)));
        return SHUTDOWN_SENTINEL;
    }

    private void batchStarted() {
        batchLock.lock();
        try {
            batchesInFlight++;
        }
        finally {
            batchLock.unlock();
        }
    }

    private void batchFinished() {
        batchLock.lock();
        try {
            if (--batchesInFlight == 0) {
                noBatchInFlight.signalAll();
            }
        }
        finally {
            batchLock.unlock();
        }
    }

    private void awaitNoBatchInFlight(long timeoutNanos) throws InterruptedException {
        batchLock.lock();
        try {
            long remaining = timeoutNanos;
            while (batchesInFlight > 0 && remaining > 0) {
                remaining = noBatchInFlight.awaitNanos(remaining);
            }
        }
        finally {
            batchLock.unlock();
        }
    }

    /**
     * Fails with the first failure of a polling loop. A loop which was interrupted after the shutdown had been requested is not a failure,
     * but a loop which ends with an {@link InterruptedException} of its own accord, e.g. thrown by the task, is.
     */
    private void propagateFirstPollingFailure(final List<StructuredTaskScope.Subtask<Object>> polls) throws ExecutionException {
        final boolean shutdownRequested = getEngineState() != EngineState.POLLING_TASKS;
        for (var poll : polls) {
            if (poll.state() != StructuredTaskScope.Subtask.State.FAILED) {
                continue;
            }
            final Throwable exception = poll.exception();
            if (exception instanceof CancellationException || (shutdownRequested && exception instanceof InterruptedException)) {
                LOGGER.info("Task interrupted while polling.");
                continue;
            }
            throw new ExecutionException(exception);
        }
    }

    /**
     * Stops the record processing. The polling scope has been already closed, so no new records are submitted.
     */
    @Override
    protected void stopRecordProcessing() {
        LOGGER.debug("Stopping records service.");
        recordFanOut.close();
    }

    @Override
    protected void stopPolling() {
        // Nothing to do. The polling scope is closed before the engine thread reaches the teardown,
        // so polling has already stopped by construction.
    }

    /**
     * Stops all the connector's tasks in the third scope. There are no checks if the tasks were fully stated or already running, stop is always called.
     * The polling scope has been already closed, so polling has provably stopped and the final offset commit cannot race with it.
     *
     * @param tasks {@link List<EngineSourceTask>} of source tasks which should be stopped.
     */
    @Override
    protected void stopSourceTasks(final List<EngineSourceTask> tasks) {
        // Clear interrupt flag so the graceful stop of the tasks is always attempted.
        Thread.interrupted();
        final Set<EngineTaskId> tasksNotStopped = ConcurrentHashMap.newKeySet();
        tasks.forEach(task -> tasksNotStopped.add(task.context().connectorTaskId()));
        try {
            LOGGER.debug("Stopping source connector tasks.");
            final long taskStopTimeout = config.getLong(AsyncEngineConfig.TASK_MANAGEMENT_TIMEOUT_MS);
            LOGGER.debug("Waiting max. for {} ms for individual source tasks to stop.", taskStopTimeout);
            final long startTime = System.nanoTime();
            final List<StructuredTaskScope.Subtask<Void>> stopped;
            try (var scope = StructuredTaskScope.open(
                    StructuredTaskScope.Joiner.<Void> allUntil(subtask -> false),
                    cf -> cf.withName("task-stop").withThreadFactory(threadFactory).withTimeout(Duration.ofMillis(taskStopTimeout)))) {
                for (EngineSourceTask task : tasks) {
                    scope.fork(insideEngine(() -> stopTask(task, tasksNotStopped)));
                }
                stopped = scope.join();
            }

            final int nTasks = tasks.size();
            for (int i = 0; i < stopped.size(); i++) {
                if (stopped.get(i).state() != StructuredTaskScope.Subtask.State.SUCCESS) {
                    continue;
                }
                LOGGER.info("Stopped task #{} out of {} tasks (it took {} ms to stop the task).", i + 1, nTasks, (System.nanoTime() - startTime) / 1_000_000);
                LOGGER.debug("Calling connector callback after task is stopped.");
                connectorCallback.ifPresent(ConnectorCallback::taskStopped);
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOGGER.warn("Stopping of the tasks was interrupted, shutting down immediately.");
        }
        catch (Exception e) {
            LOGGER.warn("Failure during stopping tasks, stopping them immediately. Failed with ", e);
        }
        finally {
            if (!tasksNotStopped.isEmpty()) {
                LOGGER.warn("Stopping of task(s) {} timed out or failed, the task(s) may still be running.", tasksNotStopped);
            }
        }
    }

    private Void stopTask(final EngineSourceTask task, final Set<EngineTaskId> tasksNotStopped) {
        final long commitTimeout = Configuration.from(task.context().config()).getLong(EmbeddedEngineConfig.OFFSET_COMMIT_TIMEOUT_MS);
        final ClassLoader originalTccl = Thread.currentThread().getContextClassLoader();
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
    }

    @Override
    protected RecordFanOut recordFanOut() {
        return recordFanOut;
    }

    /**
     * Binds {@link #INSIDE_ENGINE} around a task, so that a close() made from that thread is recognised as
     * coming from inside the engine. A ScopedValue is inherited by a structured subtask, and
     * VirtualThreadFanOut tasks are bound as well because they are submitted rather than forked.
     */
    private static <T> Callable<T> insideEngine(final Callable<T> task) {
        return () -> ScopedValue.where(INSIDE_ENGINE, Boolean.TRUE).call(task::call);
    }

    /**
     * Implementation of {@link Builder} which creates {@link StructuredEmbeddedEngine}.
     */
    public static final class StructuredEngineBuilder<R> extends AbstractEngineBuilder<R> {

        StructuredEngineBuilder() {
            super();
        }

        StructuredEngineBuilder(ChangeEventFormat<?> format) {
            super(format);
        }

        StructuredEngineBuilder(KeyValueChangeEventFormat<?, ?> format) {
            super(format);
        }

        StructuredEngineBuilder(KeyValueHeaderChangeEventFormat<?, ?, ?> format) {
            super(format);
        }

        @Override
        public DebeziumEngine<R> build() {
            if (converterBuilder != null) {
                headerConverter = converterBuilder.headerConverter();
                recordConverter = converterBuilder.toFormat(headerConverter);
            }
            return new StructuredEmbeddedEngine(config,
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

/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.async;

/**
 * Possible engine states.
 * Engine state must be changed only via {@link AbstractEmbeddedEngine#setEngineState(EngineState, EngineState)} method.
 */
public enum EngineState {
    // Order of the possible states is important, enum ordinal is used for state comparison.
    CREATING, // the engine is being started, which mostly means engine object is being created or was already created, but run() method wasn't called yet
    INITIALIZING, // initializing the connector
    CREATING_TASKS, // creating connector tasks
    STARTING_TASKS, // starting connector tasks
    POLLING_TASKS, // running tasks polling, this is the main phase when the data are produced
    STOPPING, // the engine is being stopped
    STOPPED; // engine has been stopped, final state, cannot move any further from this state and any call on engine in this state should fail

    /**
     * Given the engine state, determines if the connector tasks were already started and should be stopped.
     *
     * @param state Engine {@link EngineState} when the shutdown was called.
     * @return {@code true} if connector tasks were already started, {@code false otherwise}.
     */
    public static boolean shouldStopTasks(EngineState state) {
        return EngineState.STARTING_TASKS.compareTo(state) <= 0;
    }

    /**
     * Given engine state, determines if engine can be stopped when it's in this state.
     *
     * @param state Engine {@link EngineState} from which engine shutdown is intended to be called.
     * @return {@code true} if engine can be stopped, {@code false} otherwise.
     */
    public static boolean canBeStopped(EngineState state) {
        return EngineState.STOPPING.compareTo(state) > 0;
    }
}

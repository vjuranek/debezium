/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.structured;

import io.debezium.config.Field;
import io.debezium.embedded.async.AsyncEngineConfig;

/**
 * Configuration options specific to the structured embedded engine.
 */
public interface StructuredEngineConfig extends AsyncEngineConfig {

    /**
     * The kind of threads used for the polling scope. Virtual threads are the default.
     * Native frames still pin a carrier thread, so a connector which blocks in JNI
     * inside poll() can starve the virtual thread scheduler. PLATFORM is the escape hatch.
     */
    Field ENGINE_THREADS_TYPE = Field.create("engine.threads.type")
            .withDescription("The kind of threads used by the engine for polling the tasks: 'VIRTUAL' (the default) or 'PLATFORM'.")
            .withDefault("VIRTUAL");

    Field.Set ALL_FIELDS = AsyncEngineConfig.ALL_FIELDS.with(ENGINE_THREADS_TYPE);

    /**
     * The kind of threads used for the polling scope.
     */
    enum ThreadsType {
        VIRTUAL("VIRTUAL"),
        PLATFORM("PLATFORM");

        private final String threadTypePlaceholder;

        ThreadsType(final String threadTypePlaceholder) {
            this.threadTypePlaceholder = threadTypePlaceholder;
        }

        public static ThreadsType parse(String value) {
            if (value == null) {
                return null;
            }
            final String trimmedValue = value.trim();
            for (ThreadsType threadType : ThreadsType.values()) {
                if (threadType.threadTypePlaceholder.equalsIgnoreCase(trimmedValue)) {
                    return threadType;
                }
            }
            return null;
        }
    }
}

/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.async;

import io.debezium.embedded.TestingEmbeddedEngine;

/**
 * Implementation of {@link TestingEmbeddedEngine} for {@link AsyncEmbeddedEngine}.
 *
 * @author vjuranek
 */
public class TestingAsyncEmbeddedEngine<T> extends TestingEmbeddedEngine<T> {

    public TestingAsyncEmbeddedEngine(AsyncEmbeddedEngine<T> engine) {
        super(engine);
    }
}

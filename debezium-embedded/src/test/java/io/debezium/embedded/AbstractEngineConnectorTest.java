/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded;

import org.apache.kafka.connect.source.SourceRecord;

import io.debezium.embedded.async.AbstractEmbeddedEngine;
import io.debezium.engine.DebeziumEngine;

/**
 * Base class for testing connectors using {@link AbstractEmbeddedEngine}.
 *
 * @author vjuranek
 */
public abstract class AbstractEngineConnectorTest extends AbstractConnectorTest {

    @Override
    protected abstract DebeziumEngine.Builder<SourceRecord> createEngineBuilder();

    @Override
    protected TestingDebeziumEngine<SourceRecord> createEngine(DebeziumEngine.Builder<SourceRecord> builder) {
        return new TestingEmbeddedEngine<>((AbstractEmbeddedEngine<SourceRecord>) builder.build());
    }

    protected DebeziumEngine.Signaler getSignaler() {
        return engine.getSignaler();
    }
}

/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.structured;

import org.apache.kafka.connect.source.SourceRecord;

import io.debezium.embedded.AbstractConnectorShutdownContractTest;
import io.debezium.engine.DebeziumEngine;

class StructuredConnectorShutdownTest extends AbstractConnectorShutdownContractTest {

    @Override
    protected DebeziumEngine.Builder<SourceRecord> createEngineBuilder() {
        return new StructuredEmbeddedEngine.StructuredEngineBuilder<>();
    }
}

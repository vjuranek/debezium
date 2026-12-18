/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.embedded.structured;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.StructuredTaskScope;

import org.junit.jupiter.api.Test;

/**
 * Tests verifying that JDK 27 preview features (StructuredTaskScope, ScopedValue) work at compile and run time.
 */
class StructuredToolchainTest {

    private static final ScopedValue<String> CONTEXT = ScopedValue.newInstance();

    @Test
    void shouldRunSubtasksInAStructuredTaskScope() throws InterruptedException {
        try (var scope = StructuredTaskScope.open(StructuredTaskScope.Joiner.<String> allUntil(s -> false))) {
            var subtask1 = scope.fork(() -> "alpha");
            var subtask2 = scope.fork(() -> "beta");
            var subtask3 = scope.fork(() -> "gamma");

            scope.join();

            assertThat(subtask1.get()).isEqualTo("alpha");
            assertThat(subtask2.get()).isEqualTo("beta");
            assertThat(subtask3.get()).isEqualTo("gamma");
        }
    }

    @Test
    void shouldBindAScopedValueInsideASubtask() throws Exception {
        String result = ScopedValue.where(CONTEXT, "expected-value").call(() -> {
            try (var scope = StructuredTaskScope.open(StructuredTaskScope.Joiner.<String> allUntil(s -> false))) {
                var subtask = scope.fork(CONTEXT::get);
                scope.join();
                return subtask.get();
            }
        });

        assertThat(result).isEqualTo("expected-value");
    }
}

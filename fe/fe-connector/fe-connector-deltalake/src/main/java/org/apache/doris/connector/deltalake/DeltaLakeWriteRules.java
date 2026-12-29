// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScopes;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.write.ConnectorWriteRules;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.Snapshot;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Per-statement rules. A cached table schema is not proof that the required write projections were bound. */
final class DeltaLakeWriteRules {
    static final String GENERATION = "delta.generationExpression";
    static final String INVARIANT = "delta.invariants";
    static final String CHECK_PREFIX = "delta.constraints.";
    private static final ObjectMapper JSON = new ObjectMapper();
    static final String NAMESPACE = "deltalake.write-rules";

    private DeltaLakeWriteRules() {
    }

    static boolean required(Snapshot snapshot) {
        return snapshot.getTableProperties().keySet().stream().anyMatch(key -> key.startsWith(CHECK_PREFIX))
                || snapshot.getSchema().fields().stream().anyMatch(field -> field.getMetadata().contains(GENERATION)
                        || field.getMetadata().contains(INVARIANT) || DeltaLakeIdentity.present(field));
    }

    static Optional<ConnectorWriteRules> resolve(ConnectorSession session, DeltaLakeTableHandle table,
            Snapshot snapshot) {
        if (!required(snapshot)) {
            return Optional.empty();
        }
        return Optional.of(ConnectorStatementScopes.resolveInStatement(session, NAMESPACE, table.getDatabase(),
                key(table, snapshot), () -> build(snapshot)));
    }

    private static String key(DeltaLakeTableHandle table, Snapshot snapshot) {
        return table.getTable() + ":" + table.getTableId() + ":" + snapshot.getVersion();
    }

    private static ConnectorWriteRules build(Snapshot snapshot) {
        Map<String, String> generated = new LinkedHashMap<>();
        Map<String, String> checks = new LinkedHashMap<>();
        snapshot.getTableProperties().forEach((key, value) -> {
            if (key.startsWith(CHECK_PREFIX)) {
                String name = key.substring(CHECK_PREFIX.length()).toLowerCase(Locale.ROOT);
                if (name.isBlank() || value.isBlank() || checks.putIfAbsent(name, value) != null) {
                    throw new DorisConnectorException("Invalid or repeated Delta Lake checkConstraints key " + key);
                }
            }
        });
        for (StructField field : snapshot.getSchema().fields()) {
            if (field.getMetadata().contains(GENERATION)) {
                generated.put(field.getName(), field.getMetadata().getString(GENERATION));
            }
            if (field.getMetadata().contains(INVARIANT)) {
                String name = INVARIANT + " on column " + field.getName();
                if (checks.putIfAbsent(name, invariant(field)) != null) {
                    throw new DorisConnectorException("Duplicate Delta Lake " + name);
                }
            }
        }
        Set<String> emptyAsNull = new HashSet<>();
        for (StructField field : DeltaLakePartitionValues.fields(snapshot)) {
            if (field.getDataType() instanceof StringType || field.getDataType() instanceof BinaryType) {
                emptyAsNull.add(field.getName());
            }
        }
        return new ConnectorWriteRules(generated, checks, emptyAsNull, DeltaLakeIdentity.columns(snapshot.getSchema()));
    }

    static String invariant(StructField field) {
        Object raw = field.getMetadata().get(INVARIANT);
        if (raw instanceof String text) {
            try {
                var expression = JSON.readTree(text).path("expression").path("expression");
                if (expression.isTextual() && !expression.textValue().isBlank()) {
                    return expression.textValue();
                }
            } catch (JsonProcessingException e) {
                throw new DorisConnectorException("Invalid delta.invariants on column " + field.getName(), e);
            }
        }
        throw new DorisConnectorException("Invalid delta.invariants on column " + field.getName());
    }

    static Set<String> requireBound(ConnectorSession session, DeltaLakeTableHandle table, Snapshot snapshot) {
        if (required(snapshot)) {
            ConnectorWriteRules rules = ConnectorStatementScopes.getIfPresent(session, NAMESPACE,
                    table.getDatabase(), key(table, snapshot));
            if (rules == null || !rules.isBound()) {
                throw new DorisConnectorException("Delta Lake generatedColumns, identityColumns, checkConstraints "
                        + "or invariants require bound rules for " + table.getTable());
            }
            return rules.getGeneratedIdentities();
        }
        return Set.of();
    }
}

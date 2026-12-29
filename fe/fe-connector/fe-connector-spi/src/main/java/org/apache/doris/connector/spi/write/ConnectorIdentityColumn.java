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

package org.apache.doris.connector.spi.write;

import java.util.OptionalLong;

/** One BIGINT sequence on a pinned external table. The watermark is absent before its first generated row. */
public final class ConnectorIdentityColumn {
    private final long start;
    private final long step;
    private final boolean allowExplicit;
    private final OptionalLong highWaterMark;

    public ConnectorIdentityColumn(long start, long step, boolean allowExplicit, OptionalLong highWaterMark) {
        if (step == 0) {
            throw new IllegalArgumentException("Identity column increment cannot be zero");
        }
        this.start = start;
        this.step = step;
        this.allowExplicit = allowExplicit;
        this.highWaterMark = highWaterMark;
    }

    public long getStart() {
        return start;
    }

    public long getStep() {
        return step;
    }

    public boolean allowsExplicitInsert() {
        return allowExplicit;
    }

    public OptionalLong getHighWaterMark() {
        return highWaterMark;
    }
}

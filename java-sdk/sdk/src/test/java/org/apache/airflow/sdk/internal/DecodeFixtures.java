/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.airflow.sdk.internal;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonMerge;
import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.annotation.Nulls;
import java.util.Date;
import java.util.Map;

/** Fields a bundle configures with Jackson's own annotations, which the SDK's range checks must leave in force. */
public final class DecodeFixtures {
  private DecodeFixtures() {}

  /** Nulls in these arrays are skipped. */
  public static final class Skipping {
    @JsonSetter(contentNulls = Nulls.SKIP)
    public long[] longs;

    @JsonSetter(contentNulls = Nulls.SKIP)
    public byte[] bytes;

    @JsonSetter(contentNulls = Nulls.SKIP)
    public float[] floats;
  }

  /** A null in this array fails. */
  public static final class Failing {
    @JsonSetter(contentNulls = Nulls.FAIL)
    public long[] longs;
  }

  /** A single number reads as an array of one. */
  public static final class Single {
    @JsonFormat(with = JsonFormat.Feature.ACCEPT_SINGLE_VALUE_AS_ARRAY)
    public long[] longs;
  }

  /** An array a value is merged into, which keeps what the field held. */
  public static final class Merged {
    @JsonMerge public long[] longs = {1L};
  }

  /** A Long field, which a bundle's own module reads. */
  public static final class Timed {
    public Long millis;
  }

  /** An entry whose value is a date read in the time zone the field names. */
  public static final class Dated {
    @JsonFormat(timezone = "America/Los_Angeles")
    public Map.Entry<String, Date> at;
  }
}

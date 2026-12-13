/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.gluten.connector.write;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.SortOrder;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;

public class DataFileJson {
  private static final ObjectMapper MAPPER =
      new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

  @JsonProperty public String path;

  @JsonProperty public MetricsWrapper metrics;

  @JsonProperty public List<Long> splitOffsets;

  @JsonProperty public String content;

  @JsonProperty public String referencedDataFile;

  @JsonProperty public Integer partitionSpecJson;

  @JsonProperty public String partitionDataJson;

  @JsonProperty public String fileFormat;

  @JsonProperty public Integer sortOrderId;

  @JsonProperty public Long contentOffset;

  @JsonProperty public Long contentSizeInBytes;

  @JsonProperty public long fileSizeInBytes = -1L;

  public static DataFileJson fromJson(String message) {
    try {
      return MAPPER.readValue(message, DataFileJson.class);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to parse native Iceberg commit message", e);
    }
  }

  public DataFile toDataFile(PartitionSpec spec, FileFormat format, SortOrder sortOrder) {
    return DataFiles.builder(spec)
        .withPath(path)
        .withFormat(format)
        .withFileSizeInBytes(fileSizeInBytes)
        .withPartition(PartitionDataJson.fromJson(partitionDataJson, spec))
        .withMetrics(metrics.metrics())
        .withSplitOffsets(splitOffsets)
        .withSortOrder(sortOrder)
        .build();
  }
}

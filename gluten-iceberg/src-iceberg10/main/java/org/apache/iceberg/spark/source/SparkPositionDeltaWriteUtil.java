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
package org.apache.iceberg.spark.source;

import org.apache.gluten.ContentFileUtil;
import org.apache.gluten.connector.write.DataFileJson;

import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.io.WriteResult;
import org.apache.spark.sql.connector.write.DeltaWrite;
import org.apache.spark.sql.connector.write.RowLevelOperation;
import org.apache.spark.sql.connector.write.WriterCommitMessage;
import org.apache.spark.sql.types.StructType;

import java.io.Serializable;
import java.lang.reflect.Field;
import java.util.LinkedHashMap;
import java.util.Map;

import static java.lang.String.format;

/**
 * Compatibility accessors for Iceberg's package-private {@link SparkPositionDeltaWrite}.
 *
 * <p>Iceberg intentionally keeps the position-delta implementation internal. Gluten needs a small
 * package-local bridge so a native writer can preserve Iceberg's original {@code DeltaBatchWrite}
 * coordinator while producing Iceberg's expected {@code DeltaTaskCommit} messages.
 */
public final class SparkPositionDeltaWriteUtil {
  private SparkPositionDeltaWriteUtil() {}

  public static boolean supportsWrite(DeltaWrite write) {
    return write instanceof SparkPositionDeltaWrite;
  }

  /**
   * Returns {@code null} when the write has the V3/Puffin shape required by native mutation writes,
   * or a fallback reason otherwise.
   */
  public static String validate(WriteInfo info) {
    if (TableUtil.formatVersion(info.table()) != 3) {
      return "Native Iceberg mutation write requires table format version 3";
    }
    if (info.dataFileFormat() != FileFormat.PARQUET) {
      return "Native Iceberg mutation write requires Parquet data files";
    }
    if (info.deleteFileFormat() != FileFormat.PUFFIN) {
      return "Native Iceberg mutation write requires Puffin delete files";
    }
    return null;
  }

  public static WriteInfo writeInfo(DeltaWrite write) {
    return new WriteInfo((SparkPositionDeltaWrite) write);
  }

  /**
   * Converts Velox Iceberg commit JSON into the commit message expected by Iceberg's original
   * {@code DeltaBatchWrite}. The original coordinator remains responsible for validation, atomic
   * commit, abort cleanup, and removal of rewritten deletion vectors.
   */
  public static WriterCommitMessage toDeltaTaskCommit(
      PartitionSpec spec,
      String[] nativeCommitMessages,
      Map<String, ReferencedDataFile> referencedDataFiles) {
    WriteResult.Builder result = WriteResult.builder();

    for (String message : nativeCommitMessages) {
      DataFileJson file = DataFileJson.fromJson(message);
      if ("DATA".equals(file.content)) {
        result.addDataFiles(file.toDataFile(spec, FileFormat.PARQUET, SortOrder.unsorted()));
      } else if ("POSITION_DELETES".equals(file.content)) {
        ReferencedDataFile referenced = referencedDataFiles.get(file.referencedDataFile);
        if (referenced == null) {
          throw new IllegalArgumentException(
              "Deletion vector references an unplanned data file: " + file.referencedDataFile);
        }
        result.addDeleteFiles(toDeletionVector(file, spec, referenced.partition));
        result.addReferencedDataFiles(file.referencedDataFile);
        if (referenced.existingDeletionVector() != null) {
          result.addRewrittenDeleteFiles(referenced.existingDeletionVector());
        }
      } else {
        throw new IllegalArgumentException(
            "Unsupported native Iceberg file content: " + file.content);
      }
    }

    return new SparkPositionDeltaWrite.DeltaTaskCommit(result.build());
  }

  public static boolean supportsScan(WriteInfo info) {
    // Insert-only MERGE can replace the target scan with an empty relation.
    if (info.scan == null) {
      return true;
    }
    int specId = info.table.spec().specId();
    for (PartitionScanTask task : info.scan.tasks()) {
      FileScanTask file = task.asFileScanTask();
      if (file.spec().specId() != specId || file.deletes().size() > 1) {
        return false;
      }
      if (!file.deletes().isEmpty()
          && !ContentFileUtil.isValidDeletionVector(
              file.deletes().get(0), file.file().location())) {
        return false;
      }
    }
    return true;
  }

  public static Map<String, ReferencedDataFile> referencedDataFiles(WriteInfo info) {
    Map<String, ReferencedDataFile> referenced = new LinkedHashMap<>();
    if (info.scan != null) {
      for (PartitionScanTask task : info.scan.tasks()) {
        FileScanTask file = task.asFileScanTask();
        referenced.computeIfAbsent(
            file.file().location(),
            path ->
                new ReferencedDataFile(
                    file.file().partition(),
                    file.deletes().isEmpty() ? null : file.deletes().get(0)));
      }
    }
    return referenced;
  }

  private static DeleteFile toDeletionVector(
      DataFileJson file, PartitionSpec spec, StructLike partition) {
    return FileMetadata.deleteFileBuilder(spec)
        .ofPositionDeletes()
        .withPath(file.path)
        .withFormat(FileFormat.PUFFIN)
        .withPartition(partition)
        .withRecordCount(file.metrics.metrics().recordCount())
        .withFileSizeInBytes(file.fileSizeInBytes)
        .withReferencedDataFile(file.referencedDataFile)
        .withContentOffset(file.contentOffset)
        .withContentSizeInBytes(file.contentSizeInBytes)
        .build();
  }

  private static Object readField(Object target, String name) {
    try {
      Field field = target.getClass().getDeclaredField(name);
      field.setAccessible(true);
      return field.get(target);
    } catch (NoSuchFieldException | IllegalAccessException e) {
      throw new IllegalStateException(
          format("Cannot access %s.%s", target.getClass().getName(), name), e);
    }
  }

  public static final class WriteInfo {
    private final Table table;
    private final RowLevelOperation.Command command;
    private final SparkBatchQueryScan scan;
    private final Map<String, String> writeProperties;
    private final org.apache.iceberg.Schema dataSchema;
    private final StructType dataSparkType;
    private final StructType deleteSparkType;
    private final FileFormat dataFileFormat;
    private final FileFormat deleteFileFormat;
    private final String queryId;
    private final long targetDataFileSize;

    private WriteInfo(SparkPositionDeltaWrite write) {
      Object context = readField(write, "context");
      this.table = (Table) readField(write, "table");
      this.command = (RowLevelOperation.Command) readField(write, "command");
      this.scan = (SparkBatchQueryScan) readField(write, "scan");
      this.writeProperties = (Map<String, String>) readField(write, "writeProperties");
      this.dataSchema = (org.apache.iceberg.Schema) readField(context, "dataSchema");
      this.dataSparkType = (StructType) readField(context, "dataSparkType");
      this.deleteSparkType = (StructType) readField(context, "deleteSparkType");
      this.dataFileFormat = (FileFormat) readField(context, "dataFileFormat");
      this.deleteFileFormat = (FileFormat) readField(context, "deleteFileFormat");
      this.queryId = (String) readField(context, "queryId");
      this.targetDataFileSize = (Long) readField(context, "targetDataFileSize");
    }

    public long targetDataFileSize() {
      return targetDataFileSize;
    }

    public Table table() {
      return table;
    }

    public RowLevelOperation.Command command() {
      return command;
    }

    public Map<String, String> writeProperties() {
      return writeProperties;
    }

    public org.apache.iceberg.Schema dataSchema() {
      return dataSchema;
    }

    public StructType dataSparkType() {
      return dataSparkType;
    }

    public StructType deleteSparkType() {
      return deleteSparkType;
    }

    public FileFormat dataFileFormat() {
      return dataFileFormat;
    }

    public FileFormat deleteFileFormat() {
      return deleteFileFormat;
    }

    public String queryId() {
      return queryId;
    }
  }

  public static final class ReferencedDataFile implements Serializable {
    private final StructLike partition;
    private final DeleteFile existingDeletionVector;

    public ReferencedDataFile(StructLike partition, DeleteFile existingDeletionVector) {
      this.partition = partition;
      this.existingDeletionVector = existingDeletionVector;
    }

    public DeleteFile existingDeletionVector() {
      return existingDeletionVector;
    }
  }
}

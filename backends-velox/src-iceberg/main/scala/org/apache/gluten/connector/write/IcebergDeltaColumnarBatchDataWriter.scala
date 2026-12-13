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
package org.apache.gluten.connector.write

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.columnarbatch.ColumnarBatches
import org.apache.gluten.execution.IcebergWriteJniWrapper

import org.apache.spark.sql.connector.metric.CustomTaskMetric
import org.apache.spark.sql.connector.write.{DataWriter, WriterCommitMessage}
import org.apache.spark.sql.vectorized.ColumnarBatch

import org.apache.iceberg.PartitionSpec
import org.apache.iceberg.io.FileIO
import org.apache.iceberg.spark.source.SparkPositionDeltaWriteUtil
import org.apache.iceberg.util.Tasks

import java.util

case class IcebergDeltaColumnarBatchDataWriter(
    writer: Long,
    jniWrapper: IcebergWriteJniWrapper,
    spec: PartitionSpec,
    fileIO: FileIO,
    referencedDataFiles: util.Map[String, SparkPositionDeltaWriteUtil.ReferencedDataFile])
  extends DataWriter[ColumnarBatch] {

  private var nativeFiles: Array[String] = _

  override def write(batch: ColumnarBatch): Unit = {
    val batchHandle = ColumnarBatches.getNativeHandle(BackendsApiManager.getBackendName, batch)
    jniWrapper.write(writer, batchHandle)
  }

  override def commit(): WriterCommitMessage = {
    nativeFiles = jniWrapper.commit(writer)
    SparkPositionDeltaWriteUtil.toDeltaTaskCommit(spec, nativeFiles, referencedDataFiles)
  }

  override def abort(): Unit = {
    if (nativeFiles == null) {
      jniWrapper.abort(writer)
    } else {
      // The native sink has closed, but Spark has not received a task commit.
      Tasks.foreach(nativeFiles: _*).suppressFailureWhenFinished()
        .run(message => fileIO.deleteFile(DataFileJson.fromJson(message).path))
    }
  }

  override def close(): Unit = jniWrapper.close(writer)

  override def currentMetricsValues(): Array[CustomTaskMetric] = {
    jniWrapper.metrics(writer).toCustomTaskMetrics
  }

}

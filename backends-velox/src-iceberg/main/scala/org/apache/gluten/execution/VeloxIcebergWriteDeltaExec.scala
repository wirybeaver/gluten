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
package org.apache.gluten.execution

import org.apache.gluten.IcebergNestedFieldVisitor
import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.connector.write.{ColumnarBatchDataWriterFactory, ColumnarStreamingDataWriterFactory, IcebergDeltaDataWriteFactory, IcebergDeltaWriteInfo}
import org.apache.gluten.proto.{IcebergExistingDeletionVector, IcebergNativeWriteInfo, IcebergNativeWriteMode}

import org.apache.spark.broadcast.Broadcast
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.write.{DeltaWrite, RowLevelOperation}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.datasources.v2.WriteDeltaExec
import org.apache.spark.sql.types._

import org.apache.iceberg.{DeleteFile, Schema, TableProperties}
import org.apache.iceberg.spark.SparkSchemaUtil
import org.apache.iceberg.spark.source.{GlutenIcebergSourceUtil, IcebergWriteUtil, SparkPositionDeltaWriteUtil}
import org.apache.iceberg.types.TypeUtil

import java.util.Locale

import scala.collection.JavaConverters._

case class VeloxIcebergWriteDeltaExec(
    query: SparkPlan,
    refreshCache: () => Unit,
    write: DeltaWrite,
    @transient writeInfo: SparkPositionDeltaWriteUtil.WriteInfo,
    nativeDataSchema: StructType)
  extends ColumnarV2TableWriteExec {

  @transient private var broadcastInfo: Broadcast[IcebergDeltaWriteInfo] = _

  private lazy val table = writeInfo.table()
  private lazy val icebergWriteSchema: Schema =
    Option(writeInfo.dataSchema()).getOrElse(table.schema())

  override protected def createBatchWriterFactory(
      schema: StructType): ColumnarBatchDataWriterFactory = {
    createDataWriteFactory()
  }

  override protected def createStreamingWriterFactory(
      schema: StructType): ColumnarStreamingDataWriterFactory = {
    createDataWriteFactory()
  }

  private def createDataWriteFactory(): IcebergDeltaDataWriteFactory = {
    val nestedField = TypeUtil.visit(icebergWriteSchema, new IcebergNestedFieldVisitor)
    val properties = IcebergWriteOptions.parquetProperties(
      table.properties(),
      writeInfo.writeProperties(),
      writeInfo.targetDataFileSize(),
      parquetCodec)

    val referenced = SparkPositionDeltaWriteUtil.referencedDataFiles(writeInfo)
    val existing = referenced.values().asScala.iterator
      .map(_.existingDeletionVector()).filter(_ != null)
    val nativeInfo = VeloxIcebergWriteDeltaExec.buildNativeWriteInfo(
      writeInfo.command(),
      query.schema,
      nativeDataSchema,
      writeInfo.deleteSparkType(),
      existing)
    broadcastInfo =
      sparkContext.broadcast(IcebergDeltaWriteInfo(nativeInfo.toByteArray, referenced))

    IcebergDeltaDataWriteFactory(
      nativeDataSchema,
      table.locationProvider().newDataLocation("").stripSuffix("/"),
      parquetCodec,
      table.spec(),
      nestedField,
      properties,
      writeInfo.queryId(),
      table.io(),
      broadcastInfo
    )
  }

  private def tableProperty(key: String, defaultValue: String): String = {
    Option(writeInfo.writeProperties().get(key))
      .orElse(Option(table.properties().get(key)))
      .getOrElse(defaultValue)
  }

  private def parquetCodec: String = {
    val codec = tableProperty(
      TableProperties.PARQUET_COMPRESSION,
      TableProperties.PARQUET_COMPRESSION_DEFAULT)
    if (codec.equalsIgnoreCase("uncompressed")) "none" else codec.toLowerCase(Locale.ROOT)
  }

  override def doValidateInternal(): ValidationResult = {
    IcebergWriteUtil.validateDataWrite(
      icebergWriteSchema,
      parquetCodec,
      query.output.map(_.name)) match {
      case Some(reason) => return ValidationResult.failed(reason)
      case None =>
    }
    if (table.sortOrder().isSorted) {
      return ValidationResult.failed("Native Iceberg mutation write does not support sort order")
    }
    if (GlutenIcebergSourceUtil.hasVendedCredentials(table.io())) {
      return ValidationResult.failed(
        "Native Iceberg writes do not support catalog-vended credentials")
    }
    if (!SparkPositionDeltaWriteUtil.supportsScan(writeInfo)) {
      return ValidationResult.failed(
        "Native Iceberg mutations require the current partition spec and rewritable deletion vectors")
    }
    IcebergWriteUtil.validatePartitionSpec(table.spec()) match {
      case Some(reason) => return ValidationResult.failed(reason)
      case None =>
    }
    BackendsApiManager.getValidatorApiInstance.doSchemaValidate(query.schema) match {
      case Some(reason) => ValidationResult.failed(reason)
      case None => ValidationResult.succeeded
    }
  }

  override protected def run(): Seq[InternalRow] = {
    try {
      super.run()
    } finally {
      if (broadcastInfo != null) {
        broadcastInfo.destroy()
      }
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    copy(query = newChild)
}

object VeloxIcebergWriteDeltaExec {
  def apply(original: WriteDeltaExec): Option[VeloxIcebergWriteDeltaExec] = {
    if (!SparkPositionDeltaWriteUtil.supportsWrite(original.write)) {
      return None
    }
    val info = SparkPositionDeltaWriteUtil.writeInfo(original.write)
    if (SparkPositionDeltaWriteUtil.validate(info) != null) {
      return None
    }
    val dataSchema = nativeDataSchema(info, writeMode(info.command()))
    Some(VeloxIcebergWriteDeltaExec(
      original.query,
      original.refreshCache,
      original.write,
      info,
      dataSchema))
  }

  private[execution] def buildNativeWriteInfo(
      command: RowLevelOperation.Command,
      inputSchema: StructType,
      dataSchema: StructType,
      deleteSchema: StructType,
      existingDeletionVectors: Iterator[DeleteFile]): IcebergNativeWriteInfo = {
    val mode = writeMode(command)
    val dataChannels =
      if (mode == IcebergNativeWriteMode.ICEBERG_NATIVE_WRITE_MODE_DELETION_VECTOR) {
        Seq.empty
      } else {
        dataSchema.fields.map(field => inputSchema.fieldIndex(field.name)).toSeq
      }
    val nativeInfo = IcebergNativeWriteInfo
      .newBuilder()
      .setWriteMode(mode)
      .addAllDataColumnIndices(dataChannels.map(Int.box).asJava)
      .setOperationColumnIndex(0)
      .setFilePathColumnIndex(inputSchema.fieldIndex(deleteSchema.fields(0).name))
      .setRowPositionColumnIndex(inputSchema.fieldIndex(deleteSchema.fields(1).name))

    existingDeletionVectors.foreach {
      deletionVector =>
        nativeInfo.addExistingDeletionVectors(toExistingDeletionVector(deletionVector))
    }
    nativeInfo.build()
  }

  private def writeMode(command: RowLevelOperation.Command): IcebergNativeWriteMode = {
    command match {
      case RowLevelOperation.Command.DELETE =>
        IcebergNativeWriteMode.ICEBERG_NATIVE_WRITE_MODE_DELETION_VECTOR
      case RowLevelOperation.Command.UPDATE | RowLevelOperation.Command.MERGE =>
        IcebergNativeWriteMode.ICEBERG_NATIVE_WRITE_MODE_MERGE
      case other =>
        throw new IllegalArgumentException(s"Unsupported Iceberg row-level command: $other")
    }
  }

  private def toExistingDeletionVector(
      deletionVector: DeleteFile): IcebergExistingDeletionVector = {
    IcebergExistingDeletionVector
      .newBuilder()
      .setReferencedDataFile(deletionVector.referencedDataFile())
      .setPuffinPath(deletionVector.location())
      .setContentOffset(deletionVector.contentOffset())
      .setContentLength(deletionVector.contentSizeInBytes())
      .setRecordCount(deletionVector.recordCount())
      .setFileSizeInBytes(deletionVector.fileSizeInBytes())
      .build()
  }

  private def nativeDataSchema(
      info: SparkPositionDeltaWriteUtil.WriteInfo,
      mode: IcebergNativeWriteMode): StructType = {
    if (mode == IcebergNativeWriteMode.ICEBERG_NATIVE_WRITE_MODE_DELETION_VECTOR) {
      SparkSchemaUtil.convert(info.table().schema())
    } else {
      info.dataSparkType()
    }
  }
}

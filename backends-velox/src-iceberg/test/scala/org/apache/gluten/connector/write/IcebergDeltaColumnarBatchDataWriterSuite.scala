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

import org.apache.gluten.execution.IcebergWriteJniWrapper

import org.apache.iceberg.PartitionSpec
import org.apache.iceberg.io.FileIO
import org.mockito.Mockito.{mock, times, verify, when}
import org.scalatest.funsuite.AnyFunSuite

import java.util

class IcebergDeltaColumnarBatchDataWriterSuite extends AnyFunSuite {

  test("commit conversion failure deletes native output") {
    val jniWrapper = mock(classOf[IcebergWriteJniWrapper])
    val fileIO = mock(classOf[FileIO])
    val nativeResult =
      """{
        |  "path":"file:/table/orphan.puffin",
        |  "fileSizeInBytes":50,
        |  "metrics":{"recordCount":4},
        |  "partitionSpecJson":0,
        |  "fileFormat":"PUFFIN",
        |  "referencedDataFile":"file:/table/missing.parquet",
        |  "content":"POSITION_DELETES",
        |  "contentOffset":16,
        |  "contentSizeInBytes":20
        |}""".stripMargin
    when(jniWrapper.commit(7L)).thenReturn(Array(nativeResult))
    val writer = IcebergDeltaColumnarBatchDataWriter(
      7L,
      jniWrapper,
      PartitionSpec.unpartitioned(),
      fileIO,
      util.Collections.emptyMap())

    val error = intercept[IllegalArgumentException](writer.commit())

    assert(error.getMessage.contains("unplanned data file"))
    writer.abort()
    verify(fileIO).deleteFile("file:/table/orphan.puffin")
    verify(jniWrapper, times(0)).abort(7L)
  }
}

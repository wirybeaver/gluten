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

#include "IcebergWriter.h"

#include <numeric>

#include "IcebergNativeWriteInfo.pb.h"
#include "IcebergNestedField.pb.h"
#include "IcebergPartitionSpec.pb.h"
#include "compute/ProtobufUtils.h"
#include "compute/iceberg/IcebergFormat.h"
#include "config/VeloxConfig.h"
#include "utils/ConfigExtractor.h"
#include "velox/common/base/Exceptions.h"
#include "velox/connectors/hive/iceberg/IcebergDataSink.h"
#include "velox/connectors/hive/iceberg/IcebergDeletionVectorSink.h"
#include "velox/connectors/hive/iceberg/IcebergMergeSink.h"
#include "velox/vector/DecodedVector.h"

using namespace facebook::velox;
using namespace facebook::velox::connector::hive;
using namespace facebook::velox::connector::hive::iceberg;
namespace {

// Custom Iceberg file name generator for Gluten
class GlutenIcebergFileNameGenerator : public connector::hive::FileNameGenerator {
 public:
  GlutenIcebergFileNameGenerator(
      int32_t partitionId,
      int64_t taskId,
      const std::string& operationId,
      dwio::common::FileFormat fileFormat)
      : partitionId_(partitionId), taskId_(taskId), operationId_(operationId), fileFormat_(fileFormat), fileCount_(0) {}

  std::pair<std::string, std::string> gen(
      std::optional<uint32_t> bucketId,
      const connector::hive::HiveInsertTableHandlePtr& insertTableHandle,
      const connector::ConnectorQueryCtx& connectorQueryCtx,
      uint32_t maxNumBuckets,
      bool commitRequired) const override {
    auto targetFileName = insertTableHandle->locationHandle()->targetFileName();
    if (targetFileName.empty()) {
      // Generate file name following Iceberg format:
      // {partitionId:05d}-{taskId}-{operationId}-{fileCount:05d}{suffix}
      fileCount_++;

      std::string fileExtension;
      switch (fileFormat_) {
        case dwio::common::FileFormat::PARQUET:
          fileExtension = ".parquet";
          break;
        case dwio::common::FileFormat::ORC:
          fileExtension = ".orc";
          break;
        default:
          fileExtension = ".parquet";
      }

      char buffer[256];
      snprintf(
          buffer,
          sizeof(buffer),
          "%05d-%" PRId64 "-%s-%05d%s",
          partitionId_,
          taskId_,
          operationId_.c_str(),
          fileCount_,
          fileExtension.c_str());
      targetFileName = std::string(buffer);
    }

    return {targetFileName, targetFileName};
  }

  folly::dynamic serialize() const override {
    VELOX_UNREACHABLE("Unexpected code path, implement serialize() first.");
  }

  std::string toString() const override {
    return fmt::format(
        "GlutenIcebergFileNameGenerator(partitionId={}, taskId={}, operationId={})",
        partitionId_,
        taskId_,
        operationId_);
  }

 private:
  int32_t partitionId_;
  int64_t taskId_;
  std::string operationId_;
  dwio::common::FileFormat fileFormat_;
  mutable int32_t fileCount_;
};

parquet::ParquetFieldId convertToIcebergNestedField(const gluten::IcebergNestedField& protoField) {
  parquet::ParquetFieldId result;
  result.fieldId = protoField.id();

  // Recursively convert children
  result.children.reserve(protoField.children_size());
  for (const auto& protoChild : protoField.children()) {
    result.children.push_back(convertToIcebergNestedField(protoChild));
  }

  return result;
}

std::shared_ptr<IcebergInsertTableHandle> createIcebergInsertTableHandle(
    const RowTypePtr& outputRowType,
    const std::string& outputDirectoryPath,
    dwio::common::FileFormat fileFormat,
    facebook::velox::common::CompressionKind compressionKind,
    int32_t partitionId,
    int64_t taskId,
    const std::string& operationId,
    std::shared_ptr<const IcebergPartitionSpec> spec,
    const parquet::ParquetFieldId& nestedField,
    IcebergInsertTableHandle::WriteKind writeKind,
    std::unordered_map<std::string, IcebergInsertTableHandle::ExistingDeletionVector> existingDeletionVectors,
    facebook::velox::memory::MemoryPool* pool) {
  std::vector<std::shared_ptr<const iceberg::IcebergColumnHandle>> columnHandles;

  std::vector<std::string> columnNames = outputRowType->names();
  columnHandles.reserve(columnNames.size());
  std::vector<TypePtr> columnTypes = outputRowType->children();
  std::vector<std::string> partitionColumns;
  partitionColumns.reserve(spec->fields.size());
  for (const auto& field : spec->fields) {
    partitionColumns.push_back(field.name);
  }
  for (auto i = 0; i < columnNames.size(); ++i) {
    if (std::find(partitionColumns.begin(), partitionColumns.end(), columnNames[i]) != partitionColumns.end()) {
      columnHandles.push_back(std::make_shared<iceberg::IcebergColumnHandle>(
          columnNames.at(i),
          connector::hive::HiveColumnHandle::ColumnType::kPartitionKey,
          columnTypes.at(i),
          nestedField.children[i]));
    } else {
      columnHandles.push_back(std::make_shared<iceberg::IcebergColumnHandle>(
          columnNames.at(i),
          connector::hive::HiveColumnHandle::ColumnType::kRegular,
          columnTypes.at(i),
          nestedField.children[i]));
    }
  }

  auto fileNameGenerator =
      std::make_shared<const GlutenIcebergFileNameGenerator>(partitionId, taskId, operationId, fileFormat);

  std::shared_ptr<const connector::hive::LocationHandle> locationHandle =
      std::make_shared<connector::hive::LocationHandle>(
          outputDirectoryPath, outputDirectoryPath, connector::hive::LocationHandle::TableType::kExisting);
  const std::unordered_map<std::string, std::string> serdeParameters;
  return std::make_shared<connector::hive::iceberg::IcebergInsertTableHandle>(
      columnHandles,
      locationHandle,
      fileFormat,
      spec,
      compressionKind,
      serdeParameters,
      writeKind,
      std::move(existingDeletionVectors),
      fileNameGenerator);
}

// Spark's RowDeltaUtils operation codes. Iceberg requests UPDATE as DELETE + INSERT.
constexpr int32_t kSparkDeleteOperation = 1;
constexpr int32_t kSparkInsertOperation = 3;
constexpr int32_t kSparkReinsertOperation = 4;

RowTypePtr normalizedMergeType(const RowTypePtr& dataType) {
  auto outputNames = dataType->names();
  outputNames.emplace_back("operation");
  outputNames.emplace_back("row_id");
  outputNames.emplace_back("insert_from_update");
  auto outputTypes = dataType->children();
  outputTypes.emplace_back(TINYINT());
  outputTypes.emplace_back(
      ROW({"file_path", "pos", "spec_id", "partition_data"}, {VARCHAR(), BIGINT(), INTEGER(), VARCHAR()}));
  outputTypes.emplace_back(TINYINT());
  return ROW(std::move(outputNames), std::move(outputTypes));
}

void validateMutationInput(const RowTypePtr& inputType, const gluten::IcebergNativeWriteOptions& options) {
  VELOX_USER_CHECK(
      options.operationColumnIndex.has_value() && options.filePathColumnIndex.has_value() &&
          options.rowPositionColumnIndex.has_value(),
      "Iceberg mutation write requires operation, file-path, and row-position channels");
  VELOX_USER_CHECK(
      inputType->childAt(*options.operationColumnIndex)->isInteger(), "Spark row operation must be INTEGER");
  VELOX_USER_CHECK(inputType->childAt(*options.filePathColumnIndex)->isVarchar(), "File path must be VARCHAR");
  VELOX_USER_CHECK(inputType->childAt(*options.rowPositionColumnIndex)->isBigint(), "Row position must be BIGINT");
}

RowVectorPtr normalizeMergeInput(
    const RowVectorPtr& input,
    const RowTypePtr& sinkType,
    const gluten::IcebergNativeWriteOptions& options,
    int32_t partitionSpecId,
    memory::MemoryPool* pool) {
  const auto size = input->size();
  DecodedVector operations(*input->childAt(*options.operationColumnIndex));
  auto operation = BaseVector::create<FlatVector<int8_t>>(TINYINT(), size, pool);
  auto reinsert = BaseVector::create<FlatVector<int8_t>>(TINYINT(), size, pool);
  for (vector_size_t row = 0; row < size; ++row) {
    const auto op = operations.valueAt<int32_t>(row);
    switch (op) {
      case kSparkDeleteOperation:
        operation->set(row, IcebergMergeSink::kDeleteOperationNumber);
        break;
      case kSparkInsertOperation:
      case kSparkReinsertOperation:
        operation->set(row, IcebergMergeSink::kInsertOperationNumber);
        break;
      default:
        VELOX_USER_FAIL("Unsupported Spark row operation {} at row {}", op, row);
    }
    reinsert->set(row, op == kSparkReinsertOperation);
  }

  // IcebergMergeSink selects rows by operation. Share the original columns with both sub-sinks.
  std::vector<VectorPtr> children;
  children.reserve(sinkType->size());
  for (auto channel : options.dataColumnIndices) {
    children.push_back(input->childAt(channel));
  }
  children.push_back(std::move(operation));
  // Gluten restores the partition from scan metadata at commit time.
  children.push_back(std::make_shared<RowVector>(
      pool,
      sinkType->childAt(children.size()),
      nullptr,
      size,
      std::vector<VectorPtr>{
          input->childAt(*options.filePathColumnIndex),
          input->childAt(*options.rowPositionColumnIndex),
          BaseVector::createConstant(INTEGER(), partitionSpecId, size, pool),
          BaseVector::createConstant(VARCHAR(), std::string(""), size, pool)}));
  children.push_back(std::move(reinsert));
  return std::make_shared<RowVector>(pool, sinkType, nullptr, size, std::move(children));
}

} // namespace

namespace gluten {
IcebergWriter::IcebergWriter(
    const RowTypePtr& rowType,
    int32_t format,
    const std::string& outputDirectory,
    facebook::velox::common::CompressionKind compressionKind,
    int32_t partitionId,
    int64_t taskId,
    const std::string& operationId,
    std::shared_ptr<const iceberg::IcebergPartitionSpec> spec,
    const gluten::IcebergNestedField& field,
    const std::unordered_map<std::string, std::string>& sparkConfs,
    std::shared_ptr<facebook::velox::memory::MemoryPool> memoryPool,
    std::shared_ptr<facebook::velox::memory::MemoryPool> connectorPool,
    IcebergNativeWriteOptions writeOptions)
    : rowType_(rowType),
      field_(convertToIcebergNestedField(field)),
      partitionId_(partitionId),
      taskId_(taskId),
      operationId_(operationId),
      pool_(memoryPool),
      connectorPool_(connectorPool),
      writeOptions_(std::move(writeOptions)),
      partitionSpecId_(spec->specId),
      createTimeNs_(getCurrentTimeNano()) {
  if (writeOptions_.writeMode != IcebergWriteMode::kData) {
    VELOX_USER_CHECK_EQ(format, 1, "Iceberg deletion-vector writes require Parquet data files");
  }
  auto veloxCfg =
      std::make_shared<facebook::velox::config::ConfigBase>(std::unordered_map<std::string, std::string>(sparkConfs));
  connectorSessionProperties_ = createHiveConnectorSessionConfig(veloxCfg);
  connectorConfig_ =
      std::make_shared<facebook::velox::connector::hive::HiveConfig>(createHiveConnectorConfig(veloxCfg));
  std::unordered_map<std::string, std::shared_ptr<facebook::velox::config::ConfigBase>> connectorConfigs;
  connectorConfigs[kHiveConnectorId] = connectorSessionProperties_;
  auto queryConfigBase =
      std::make_shared<facebook::velox::config::ConfigBase>(std::unordered_map<std::string, std::string>(sparkConfs));
  queryCtx_ = facebook::velox::core::QueryCtx::create(
      nullptr,
      facebook::velox::core::QueryConfig{facebook::velox::core::QueryConfig::ConfigTag{}, queryConfigBase},
      connectorConfigs,
      nullptr, // cache
      pool_,
      nullptr, // spillExecutor
      "IcebergWriter");

  auto expressionEvaluator =
      std::make_unique<facebook::velox::exec::SimpleExpressionEvaluator>(queryCtx_.get(), pool_.get());

  connectorQueryCtx_ = std::make_unique<connector::ConnectorQueryCtx>(
      pool_.get(),
      connectorPool_.get(),
      connectorSessionProperties_.get(),
      nullptr,
      common::PrefixSortConfig(),
      std::move(expressionEvaluator),
      nullptr,
      "query.IcebergDataSink",
      "task.IcebergDataSink",
      "planNodeId.IcebergDataSink",
      0,
      "");
  auto icebergConfig = std::make_shared<facebook::velox::connector::hive::iceberg::IcebergConfig>(veloxCfg);
  auto insertTableHandle = createIcebergInsertTableHandle(
      rowType_,
      outputDirectory,
      icebergFormatToVelox(format),
      compressionKind,
      partitionId_,
      taskId_,
      operationId_,
      spec,
      field_,
      writeOptions_.writeMode,
      std::move(writeOptions_.existingDeletionVectors),
      pool_.get());
  switch (writeOptions_.writeMode) {
    case IcebergWriteMode::kData:
      dataSink_ = std::make_unique<IcebergDataSink>(
          rowType_,
          std::move(insertTableHandle),
          connectorQueryCtx_.get(),
          facebook::velox::connector::CommitStrategy::kNoCommit,
          connectorConfig_,
          icebergConfig);
      break;
    case IcebergWriteMode::kDeletionVector:
      sinkInputType_ = ROW({"file_path", "pos"}, {VARCHAR(), BIGINT()});
      dataSink_ = std::make_unique<IcebergDeletionVectorSink>(
          sinkInputType_,
          std::move(insertTableHandle),
          connectorQueryCtx_.get(),
          facebook::velox::connector::CommitStrategy::kNoCommit,
          connectorConfig_);
      break;
    case IcebergWriteMode::kPositionDelete:
      VELOX_UNSUPPORTED("Gluten writes position deletes as deletion vectors");
    case IcebergWriteMode::kMerge: {
      std::vector<column_index_t> targetColumnChannels(rowType_->size());
      std::iota(targetColumnChannels.begin(), targetColumnChannels.end(), 0);
      VELOX_USER_CHECK_EQ(writeOptions_.dataColumnIndices.size(), rowType_->size());
      sinkInputType_ = normalizedMergeType(rowType_);
      dataSink_ = std::make_unique<IcebergMergeSink>(
          sinkInputType_,
          std::move(insertTableHandle),
          connectorQueryCtx_.get(),
          facebook::velox::connector::CommitStrategy::kNoCommit,
          connectorConfig_,
          icebergConfig,
          std::move(targetColumnChannels),
          static_cast<column_index_t>(rowType_->size()),
          static_cast<column_index_t>(rowType_->size() + 1),
          static_cast<column_index_t>(rowType_->size() + 2));
      break;
    }
  }
}

void IcebergWriter::write(const VeloxColumnarBatch& batch) {
  const auto& input = batch.getRowVector();
  if (writeOptions_.writeMode == IcebergWriteMode::kData) {
    const auto& children = input->children();
    // Copy-on-write plans prefix the data columns with the row operation.
    const size_t offset = children.size() == rowType_->size() ? 0 : 1;
    VELOX_USER_CHECK_GE(children.size(), offset + rowType_->size());
    auto begin = children.begin() + offset;
    dataSink_->appendData(std::make_shared<RowVector>(
        pool_.get(), rowType_, input->nulls(), input->size(), std::vector<VectorPtr>(begin, begin + rowType_->size())));
    return;
  }

  if (!inputValidated_) {
    validateMutationInput(asRowType(input->type()), writeOptions_);
    inputValidated_ = true;
  }
  if (writeOptions_.writeMode == IcebergWriteMode::kDeletionVector) {
    dataSink_->appendData(std::make_shared<RowVector>(
        pool_.get(),
        sinkInputType_,
        input->nulls(),
        input->size(),
        std::vector<VectorPtr>{
            input->childAt(*writeOptions_.filePathColumnIndex),
            input->childAt(*writeOptions_.rowPositionColumnIndex)}));
  } else {
    dataSink_->appendData(normalizeMergeInput(input, sinkInputType_, writeOptions_, partitionSpecId_, pool_.get()));
  }
}

std::vector<std::string> IcebergWriter::commit() {
  while (!dataSink_->finish()) {
  }
  return dataSink_->close();
}

void IcebergWriter::abort() {
  dataSink_->abort();
}

WriteStats IcebergWriter::writeStats() const {
  const auto currentTimeNs = getCurrentTimeNano();
  VELOX_CHECK_GE(currentTimeNs, createTimeNs_);
  const auto sinkStats = dataSink_->stats();
  return WriteStats{
      sinkStats.numWrittenBytes,
      sinkStats.numWrittenFiles,
      sinkStats.writeIOTimeUs * 1000,
      currentTimeNs - createTimeNs_};
}

IcebergNativeWriteOptions parseIcebergNativeWriteInfo(const gluten::IcebergNativeWriteInfo& writeInfo) {
  IcebergNativeWriteOptions options;
  switch (writeInfo.write_mode()) {
    case gluten::ICEBERG_NATIVE_WRITE_MODE_DATA:
      options.writeMode = IcebergWriteMode::kData;
      break;
    case gluten::ICEBERG_NATIVE_WRITE_MODE_DELETION_VECTOR:
      options.writeMode = IcebergWriteMode::kDeletionVector;
      break;
    case gluten::ICEBERG_NATIVE_WRITE_MODE_MERGE:
      options.writeMode = IcebergWriteMode::kMerge;
      break;
    default:
      VELOX_USER_FAIL("Unknown Iceberg native write mode {}", static_cast<int32_t>(writeInfo.write_mode()));
  }

  options.dataColumnIndices.assign(writeInfo.data_column_indices().begin(), writeInfo.data_column_indices().end());
  if (writeInfo.has_operation_column_index()) {
    options.operationColumnIndex = writeInfo.operation_column_index();
  }
  if (writeInfo.has_file_path_column_index()) {
    options.filePathColumnIndex = writeInfo.file_path_column_index();
  }
  if (writeInfo.has_row_position_column_index()) {
    options.rowPositionColumnIndex = writeInfo.row_position_column_index();
  }
  options.existingDeletionVectors.reserve(writeInfo.existing_deletion_vectors_size());
  for (const auto& descriptor : writeInfo.existing_deletion_vectors()) {
    options.existingDeletionVectors.emplace(
        descriptor.referenced_data_file(),
        ExistingDeletionVector{
            descriptor.puffin_path(),
            descriptor.content_offset(),
            descriptor.content_length(),
            descriptor.record_count(),
            descriptor.file_size_in_bytes()});
  }
  return options;
}

std::shared_ptr<const iceberg::IcebergPartitionSpec>
parseIcebergPartitionSpec(const uint8_t* data, const int32_t length, RowTypePtr rowType) {
  gluten::IcebergPartitionSpec protoSpec;
  gluten::parseProtobuf(data, length, &protoSpec);
  std::vector<iceberg::IcebergPartitionSpec::Field> fields;
  fields.reserve(protoSpec.fields_size());

  for (const auto& protoField : protoSpec.fields()) {
    // Convert protobuf enum to C++ enum
    iceberg::TransformType transform;
    switch (protoField.transform()) {
      case gluten::IDENTITY:
        transform = iceberg::TransformType::kIdentity;
        break;
      case gluten::YEAR:
        transform = iceberg::TransformType::kYear;
        break;
      case gluten::MONTH:
        transform = iceberg::TransformType::kMonth;
        break;
      case gluten::DAY:
        transform = iceberg::TransformType::kDay;
        break;
      case gluten::HOUR:
        transform = iceberg::TransformType::kHour;
        break;
      case gluten::BUCKET:
        transform = iceberg::TransformType::kBucket;
        break;
      case gluten::TRUNCATE:
        transform = iceberg::TransformType::kTruncate;
        break;
      default:
        throw std::runtime_error("Unknown transform type");
    }

    // Handle optional parameter
    std::optional<int32_t> parameter;
    if (protoField.has_parameter()) {
      parameter = protoField.parameter();
    }

    fields.push_back({protoField.name(), rowType->findChild(protoField.name()), transform, parameter});
  }

  return std::make_shared<iceberg::IcebergPartitionSpec>(protoSpec.spec_id(), fields);
}

} // namespace gluten

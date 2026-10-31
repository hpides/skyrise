#pragma once

#include "compiler/abstract_compiler.hpp"

namespace Aws::S3 {
class S3Client;
}  // namespace Aws::S3

namespace skyrise {

class TpchPqpGenerator : public AbstractCompiler {
 public:
  TpchPqpGenerator(const QueryId& query_id, const ScaleFactor& scale_factor,
                   const ObjectReference& shuffle_storage_prefix,
                   const Aws::Utils::Json::JsonValue& query_configuration = Aws::Utils::Json::JsonValue(),
                   std::shared_ptr<const Aws::S3::S3Client> s3_client = nullptr);

  std::vector<std::shared_ptr<PqpPipeline>> GeneratePqp() const final;

  struct PipelineData {
    std::vector<ObjectReference> output_objects;
    std::optional<std::shared_ptr<PqpPipeline>> pqp_pipeline;
    std::vector<ColumnId> columns_to_read_in_successor;
  };

 private:
  const Aws::Utils::Json::JsonValue query_configuration_;
  const std::shared_ptr<const Aws::S3::S3Client> s3_client_;

  std::vector<ObjectReference> ListTableObjects(const std::string& table_name, const FileFormat& import_format) const;

  std::vector<ObjectReference> GenerateOutputObjectIds(size_t count, const std::string& prefix,
                                                       const FileFormat export_format) const;

  static std::shared_ptr<PqpPipeline> GeneratePipeline(const std::string& pipeline_id, const std::string& import_id,
                                                       const std::shared_ptr<AbstractOperatorProxy>& pqp,
                                                       const FileFormat& export_format,
                                                       std::vector<ObjectReference> input_objects,
                                                       std::vector<ObjectReference>& output_objects);

  size_t GetStage1PartitionsPerWorkerCount() const;

  size_t GetWorkerCount(const std::string& pipeline_id) const;

  JoinAlgorithm GetJoinAlgorithmForPipeline(const std::string& pipeline_id) const;

  // Optional top-level "plan_shape" of the query configuration: selects an alternative join order of the query for
  // plans that offer one (e.g. "left_deep", "bushy" for Q9). Empty: the default plan.
  std::string GetPlanShape() const;

  // Building blocks for plan-shape variants, so that an alternative join order is a few lines per pipeline.
  struct ScanSpec {
    std::string pipeline_id;
    std::string successor_pipeline_id;
    std::vector<ObjectReference> input_objects;
    std::vector<ColumnId> column_ids;
    std::shared_ptr<AbstractExpression> filter;                   // optional
    std::vector<std::shared_ptr<AbstractExpression>> projection;  // optional (default: imported columns)
    std::optional<ColumnId> partition_column;                     // partition for a partitioned-join successor
    std::vector<ColumnId> group_by;                               // optional partial aggregation
    std::vector<std::shared_ptr<AbstractExpression>> aggregates;  // over the projection output
  };
  // Final single-worker pipeline: imports -> [aggregation] -> [projection] -> [sort] -> [limit] -> CSV export.
  struct FinalSpec {
    std::string pipeline_id;
    std::vector<ObjectReference> input_objects;
    std::vector<ColumnId> column_ids;
    std::vector<ColumnId> group_by;
    std::vector<std::shared_ptr<AbstractExpression>> aggregates;
    std::vector<std::shared_ptr<AbstractExpression>> projection;  // optional, over the aggregate output
    std::vector<SortColumnDefinition> sort;                       // optional
    size_t limit = 0;                                             // 0: no limit
  };
  struct JoinSpec {
    std::string pipeline_id;
    std::string successor_pipeline_id;  // empty: no successor partitioning (final aggregation feeds one worker)
    std::vector<ObjectReference> left_objects;
    std::vector<ObjectReference> right_objects;
    std::vector<ColumnId> left_columns;
    std::vector<ColumnId> right_columns;
    ColumnId left_key = 0;
    ColumnId right_key = 0;
    std::shared_ptr<AbstractExpression> post_join_filter;         // optional (composite keys)
    std::vector<std::shared_ptr<AbstractExpression>> projection;  // over the concatenated join output
    std::optional<ColumnId> partition_column;                     // of the projection output
    std::vector<ColumnId> group_by;                               // optional partial aggregation
    std::vector<std::shared_ptr<AbstractExpression>> aggregates;  // over the projection output
    JoinMode join_mode = JoinMode::kInner;                        // kLeftOuter, kSemi, kAntiNullAsFalse, ...
    std::vector<ColumnId> right_group_by;                         // optional aggregation of the right input before
    std::vector<std::shared_ptr<AbstractExpression>> right_aggregates;  // the join (e.g., a count per key)
  };
  PipelineData GenerateScan(const ScanSpec& spec) const;
  PipelineData GenerateJoin(const JoinSpec& spec) const;
  PipelineData GenerateFinal(const FinalSpec& spec) const;
  // Aggregation over a partitioned intermediate: imports -> aggregation -> [projection] -> [partition] -> export.
  struct AggregateSpec {
    std::string pipeline_id;
    std::string successor_pipeline_id;
    std::vector<ObjectReference> input_objects;
    std::vector<ColumnId> column_ids;
    std::vector<ColumnId> group_by;
    std::vector<std::shared_ptr<AbstractExpression>> aggregates;
    std::vector<std::shared_ptr<AbstractExpression>> projection;  // optional, over the aggregate output
    std::optional<ColumnId> partition_column;                     // of the output
  };
  PipelineData GenerateAggregate(const AggregateSpec& spec) const;
  // One worker reading every object of each named import whole (small inputs, final stages).
  static std::shared_ptr<PqpPipeline> GenerateSingleWorkerPipeline(
      const std::string& pipeline_id, const std::shared_ptr<AbstractOperatorProxy>& pqp,
      const FileFormat& export_format, const std::vector<std::pair<std::string, std::vector<ObjectReference>>>& imports,
      std::vector<ObjectReference>& output_objects);

  // Validates query_configuration_ once at construction: rejects invalid worker counts, unknown keys and enum values
  // (fatal), while leaving absent keys to fall back to defaults. Prevents a typo (e.g. "worker_cnt",
  // "BroadcastHashJion") from silently producing a different plan than requested.
  void ValidateQueryConfiguration() const;

  static void SetAsPredecessorOf(std::optional<std::shared_ptr<PqpPipeline>> predecessor,
                                 std::optional<std::shared_ptr<PqpPipeline>> successor);

  static std::vector<std::shared_ptr<PqpPipeline>> FilterNonEmptyPipelines(
      const std::vector<std::optional<std::shared_ptr<PqpPipeline>>>& pipelines);

  // Query 1.
  std::pair<std::vector<ObjectReference>, std::shared_ptr<PqpPipeline>> GenerateQ1Pipeline1(
      const std::vector<ObjectReference>& input_objects) const;
  std::pair<std::vector<ObjectReference>, std::shared_ptr<PqpPipeline>> GenerateQ1Pipeline2(
      const std::vector<ObjectReference>& input_objects) const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ1() const;

  // Query 2: cheapest European supplier per selected part (per-part minimum joined back on a composite key).
  PipelineData GenerateQ2Pipeline2(const std::vector<ObjectReference>& region_input_objects,
                                   const std::vector<ObjectReference>& nation_input_objects,
                                   const std::vector<ObjectReference>& supplier_input_objects) const;
  PipelineData GenerateQ2Pipeline6(const std::vector<ObjectReference>& input_objects) const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ2() const;

  // Query 3.
  // Orders scan.
  std::pair<std::vector<ObjectReference>, std::shared_ptr<PqpPipeline>> GenerateQ3Pipeline1(
      const std::vector<ObjectReference>& input_objects) const;
  // Customers scan.
  std::pair<std::vector<ObjectReference>, std::shared_ptr<PqpPipeline>> GenerateQ3Pipeline2(
      const std::vector<ObjectReference>& input_objects) const;
  // Lineitem scan.
  std::pair<std::vector<ObjectReference>, std::shared_ptr<PqpPipeline>> GenerateQ3Pipeline3(
      const std::vector<ObjectReference>& input_objects) const;
  // Customers with orders join.
  std::pair<std::vector<ObjectReference>, std::shared_ptr<PqpPipeline>> GenerateQ3Pipeline4(
      const std::vector<ObjectReference>& input_objects_left,
      const std::vector<ObjectReference>& input_objects_right) const;
  // Join the above with lineitems.
  std::pair<std::vector<ObjectReference>, std::shared_ptr<PqpPipeline>> GenerateQ3Pipeline5(
      const std::vector<ObjectReference>& input_objects_left,
      const std::vector<ObjectReference>& input_objects_right) const;
  // Final aggregation.
  std::pair<std::vector<ObjectReference>, std::shared_ptr<PqpPipeline>> GenerateQ3Pipeline6(
      const std::vector<ObjectReference>& input_objects) const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ3() const;

  // Query 4.
  PipelineData GenerateQ4Pipeline1(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ4Pipeline2(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ4Pipeline3(const std::vector<ObjectReference>& input_objects_left,
                                   const std::vector<ObjectReference>& input_objects_right,
                                   const std::vector<ColumnId>& left_column_indices,
                                   const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ4Pipeline4(const std::vector<ObjectReference>& input_objects,
                                   const std::vector<ColumnId>& column_indices) const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ4() const;

  // Query 5.
  // Region scan + Nation Scan + Join + Supplier Scan + Join.
  PipelineData GenerateQ5Pipeline1(const std::vector<ObjectReference>& region_input_objects,
                                   const std::vector<ObjectReference>& nation_input_objects,
                                   const std::vector<ObjectReference>& supplier_input_objects,
                                   const std::string& pipeline_id, const std::string& successor_pipeline_id) const;
  // Partition lineitems.
  PipelineData GenerateQ5Pipeline2(const std::vector<ObjectReference>& input_objects) const;
  // Join suppliers with lineitems.
  PipelineData GenerateQ5Pipeline3(const std::vector<ObjectReference>& supplier_input_objects,
                                   const std::vector<ObjectReference>& lineitem_input_objects,
                                   const std::vector<ColumnId>& supplier_column_indices,
                                   const std::vector<ColumnId>& lineitem_column_indices) const;
  // Scan, filter and partition orders.
  PipelineData GenerateQ5Pipeline4(const std::vector<ObjectReference>& input_objects) const;
  // Join orders with lineitems.
  PipelineData GenerateQ5Pipeline5(const std::vector<ObjectReference>& orders_input_objects,
                                   const std::vector<ObjectReference>& lineitem_input_objects) const;
  // Scan and partition customers.
  PipelineData GenerateQ5Pipeline6(const std::vector<ObjectReference>& input_objects) const;
  // Join customers with lineitems.
  PipelineData GenerateQ5Pipeline7(const std::vector<ObjectReference>& customer_input_objects,
                                   const std::vector<ObjectReference>& lineitem_input_objects,
                                   const std::vector<ColumnId>& customer_column_indices,
                                   const std::vector<ColumnId>& lineitem_column_indices) const;
  // Final aggregation.
  PipelineData GenerateQ5Pipeline8(const std::vector<ObjectReference>& input_objects) const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ5() const;
  // Plan-shape variants of Q5 (query configuration "plan_shape"): a left-deep chain joining lineitem with orders,
  // customer, and the ASIA suppliers last (late reduction), and a bushy plan joining (lineitem x ASIA suppliers)
  // with (orders x customer).
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ5LeftDeep() const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ5Bushy() const;

  // Query 6.
  std::pair<std::vector<ObjectReference>, std::shared_ptr<PqpPipeline>> GenerateQ6Pipeline1(
      const std::vector<ObjectReference>& input_objects) const;
  std::pair<std::vector<ObjectReference>, std::shared_ptr<PqpPipeline>> GenerateQ6Pipeline2(
      const std::vector<ObjectReference>& input_objects) const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ6() const;

  // Query 7.
  PipelineData GenerateQ7Pipeline1(const std::vector<ObjectReference>& supplier_input_objects,
                                   const std::vector<ObjectReference>& nation_input_objects) const;
  PipelineData GenerateQ7Pipeline2(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ7Pipeline3(const std::vector<ObjectReference>& input_objects_left,
                                   const std::vector<ObjectReference>& input_objects_right,
                                   const std::vector<ColumnId>& left_column_indices,
                                   const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ7Pipeline4(const std::vector<ObjectReference>& customer_input_objects,
                                   const std::vector<ObjectReference>& nation_input_objects) const;
  PipelineData GenerateQ7Pipeline5(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ7Pipeline6(const std::vector<ObjectReference>& input_objects_left,
                                   const std::vector<ObjectReference>& input_objects_right,
                                   const std::vector<ColumnId>& left_column_indices,
                                   const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ7Pipeline7(const std::vector<ObjectReference>& input_objects_left,
                                   const std::vector<ObjectReference>& input_objects_right,
                                   const std::vector<ColumnId>& left_column_indices,
                                   const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ7Pipeline8(const std::vector<ObjectReference>& input_objects,
                                   const std::vector<ColumnId>& column_indices) const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ7() const;

  // Query 8.
  PipelineData GenerateQ8Pipeline1(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ8Pipeline2(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ8Pipeline3(const std::vector<ObjectReference>& input_objects_left,
                                   const std::vector<ObjectReference>& input_objects_right,
                                   const std::vector<ColumnId>& left_column_indices,
                                   const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ8Pipeline4(const std::vector<ObjectReference>& customer_input_objects,
                                   const std::vector<ObjectReference>& nation_input_objects,
                                   const std::vector<ObjectReference>& region_input_objects,
                                   const std::string& pipeline_id, const std::string& successor_pipeline_id) const;
  PipelineData GenerateQ8Pipeline5(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ8Pipeline6(const std::vector<ObjectReference>& input_objects_left,
                                   const std::vector<ObjectReference>& input_objects_right,
                                   const std::vector<ColumnId>& left_column_indices,
                                   const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ8Pipeline7(const std::vector<ObjectReference>& input_objects_left,
                                   const std::vector<ObjectReference>& input_objects_right,
                                   const std::vector<ColumnId>& left_column_indices,
                                   const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ8Pipeline8(const std::vector<ObjectReference>& supplier_input_objects,
                                   const std::vector<ObjectReference>& nation_input_objects) const;
  PipelineData GenerateQ8Pipeline9(const std::vector<ObjectReference>& input_objects_left,
                                   const std::vector<ObjectReference>& input_objects_right,
                                   const std::vector<ColumnId>& left_column_indices,
                                   const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ8Pipeline10(const std::vector<ObjectReference>& input_objects,
                                    const std::vector<ColumnId>& column_indices) const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ8() const;
  // Plan-shape variants of Q8 (query configuration "plan_shape"); the default plan is bushy. left_deep joins
  // lineitem with the selective part filter first, orders_first joins lineitem with orders and customer before part.
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ8LeftDeep() const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ8OrdersFirst() const;

  // Query 9.
  PipelineData GenerateQ9Pipeline1(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ9Pipeline2(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ9Pipeline3(const std::vector<ObjectReference>& input_objects_left,
                                   const std::vector<ObjectReference>& input_objects_right,
                                   const std::vector<ColumnId>& left_column_indices,
                                   const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ9Pipeline4(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ9Pipeline5(const std::vector<ObjectReference>& input_objects_left,
                                   const std::vector<ObjectReference>& input_objects_right,
                                   const std::vector<ColumnId>& left_column_indices,
                                   const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ9Pipeline6(const std::vector<ObjectReference>& supplier_input_objects,
                                   const std::vector<ObjectReference>& nation_input_objects,
                                   const std::string& pipeline_id = "pipeline-6",
                                   const std::string& successor_pipeline_id = "pipeline-7") const;
  PipelineData GenerateQ9Pipeline7(const std::vector<ObjectReference>& input_objects_left,
                                   const std::vector<ObjectReference>& input_objects_right,
                                   const std::vector<ColumnId>& left_column_indices,
                                   const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ9Pipeline8(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ9Pipeline9(const std::vector<ObjectReference>& input_objects_left,
                                   const std::vector<ObjectReference>& input_objects_right,
                                   const std::vector<ColumnId>& left_column_indices,
                                   const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ9Pipeline10(const std::vector<ObjectReference>& input_objects,
                                    const std::vector<ColumnId>& column_indices,
                                    const std::string& pipeline_id = "pipeline-10") const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ9() const;
  // Plan-shape variants of Q9 (query configuration "plan_shape"): a left-deep chain of five joins, and a bushy plan
  // joining (lineitem x orders) with (partsupp x part x supplier x nation).
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ9LeftDeep() const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ9Bushy() const;

  // Query 10.
  PipelineData GenerateQ10Pipeline1(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ10Pipeline2(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ10Pipeline3(const std::vector<ObjectReference>& input_objects_left,
                                    const std::vector<ObjectReference>& input_objects_right,
                                    const std::vector<ColumnId>& left_column_indices,
                                    const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ10Pipeline4(const std::vector<ObjectReference>& input_objects,
                                    const std::vector<ColumnId>& column_indices) const;
  PipelineData GenerateQ10Pipeline5(const std::vector<ObjectReference>& input_objects,
                                    const std::vector<ColumnId>& column_indices) const;
  PipelineData GenerateQ10Pipeline6(const std::vector<ObjectReference>& customer_input_objects,
                                    const std::vector<ObjectReference>& top_customers_input_objects,
                                    const std::vector<ColumnId>& top_customers_column_indices,
                                    const std::vector<ObjectReference>& nation_input_objects) const;
  PipelineData GenerateQ10Pipeline7(const std::vector<ObjectReference>& input_objects,
                                    const std::vector<ColumnId>& column_indices) const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ10() const;

  // Query 11: German suppliers' part values above a fraction of the total (scalar threshold joined in on a constant).
  PipelineData GenerateQ11Pipeline1(const std::vector<ObjectReference>& nation_input_objects,
                                    const std::vector<ObjectReference>& supplier_input_objects) const;
  PipelineData GenerateQ11Pipeline4(const std::vector<ObjectReference>& input_objects) const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ11() const;

  // Query 12.
  PipelineData GenerateQ12Pipeline1(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ12Pipeline2(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ12Pipeline3(const std::vector<ObjectReference>& input_objects_left,
                                    const std::vector<ObjectReference>& input_objects_right,
                                    const std::vector<ColumnId>& left_column_indices,
                                    const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ12Pipeline4(const std::vector<ObjectReference>& input_objects,
                                    const std::vector<ColumnId>& right_column_indices) const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ12() const;

  // Query 13: customers by order count (left outer join, two aggregation levels).
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ13() const;

  // Query 14.
  PipelineData GenerateQ14Pipeline1(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ14Pipeline2(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ14Pipeline3(const std::vector<ObjectReference>& input_objects_left,
                                    const std::vector<ObjectReference>& input_objects_right,
                                    const std::vector<ColumnId>& left_column_indices,
                                    const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ14Pipeline4(const std::vector<ObjectReference>& input_objects,
                                    const std::vector<ColumnId>& column_indices) const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ14() const;

  // Query 15: the supplier(s) with the maximum revenue in a quarter (scalar maximum joined in on a constant).
  PipelineData GenerateQ15Pipeline3(const std::vector<ObjectReference>& revenue_input_objects,
                                    const std::vector<ObjectReference>& supplier_input_objects) const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ15() const;

  // Query 16.
  PipelineData GenerateQ16Pipeline1(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ16Pipeline2(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ16Pipeline3(const std::vector<ObjectReference>& input_objects_left,
                                    const std::vector<ObjectReference>& input_objects_right,
                                    const std::vector<ColumnId>& left_column_indices,
                                    const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ16Pipeline4(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ16Pipeline5(const std::vector<ObjectReference>& input_objects_left,
                                    const std::vector<ObjectReference>& input_objects_right,
                                    const std::vector<ColumnId>& left_column_indices,
                                    const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ16Pipeline6(const std::vector<ObjectReference>& input_objects,
                                    const std::vector<ColumnId>& column_indices) const;
  PipelineData GenerateQ16Pipeline7(const std::vector<ObjectReference>& input_objects,
                                    const std::vector<ColumnId>& column_indices) const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ16() const;

  // Query 17.
  PipelineData GenerateQ17Pipeline1(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ17Pipeline2(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ17Pipeline3(const std::vector<ObjectReference>& input_objects_left,
                                    const std::vector<ObjectReference>& input_objects_right,
                                    const std::vector<ColumnId>& left_column_indices,
                                    const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ17Pipeline4(const std::vector<ObjectReference>& input_objects,
                                    const std::vector<ColumnId>& column_indices) const;
  PipelineData GenerateQ17Pipeline5(const std::vector<ObjectReference>& input_objects_left,
                                    const std::vector<ObjectReference>& input_objects_right,
                                    const std::vector<ColumnId>& left_column_indices,
                                    const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ17Pipeline6(const std::vector<ObjectReference>& input_objects,
                                    const std::vector<ColumnId>& column_indices) const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ17() const;

  // Query 18.
  PipelineData GenerateQ18Pipeline1(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ18Pipeline2(const std::vector<ObjectReference>& input_objects,
                                    const std::vector<ColumnId>& column_indices) const;
  PipelineData GenerateQ18Pipeline3(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ18Pipeline4(const std::vector<ObjectReference>& input_objects_left,
                                    const std::vector<ObjectReference>& input_objects_right,
                                    const std::vector<ColumnId>& left_column_indices,
                                    const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ18Pipeline5(const std::vector<ObjectReference>& input_objects,
                                    const std::vector<ColumnId>& column_indices) const;
  PipelineData GenerateQ18Pipeline6(const std::vector<ObjectReference>& customer_input_objects,
                                    const std::vector<ObjectReference>& top_orders_input_objects,
                                    const std::vector<ColumnId>& top_orders_column_indices) const;
  PipelineData GenerateQ18Pipeline7(const std::vector<ObjectReference>& input_objects,
                                    const std::vector<ColumnId>& column_indices) const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ18() const;

  // Query 19.
  PipelineData GenerateQ19Pipeline1(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ19Pipeline2(const std::vector<ObjectReference>& input_objects) const;
  PipelineData GenerateQ19Pipeline3(const std::vector<ObjectReference>& input_objects_left,
                                    const std::vector<ObjectReference>& input_objects_right,
                                    const std::vector<ColumnId>& left_column_indices,
                                    const std::vector<ColumnId>& right_column_indices) const;
  PipelineData GenerateQ19Pipeline4(const std::vector<ObjectReference>& input_objects,
                                    const std::vector<ColumnId>& column_indices) const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ19() const;

  // Query 20: Canadian suppliers with excess stock of forest parts (correlated quantity sums as a partitioned
  // aggregate, IN as a distinct aggregate).
  PipelineData GenerateQ20Pipeline6(const std::vector<ObjectReference>& nation_input_objects,
                                    const std::vector<ObjectReference>& supplier_input_objects) const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ20() const;

  // Query 21: suppliers who kept orders waiting (lineitem self-joins rewritten as per-order supplier counts).
  PipelineData GenerateQ21Pipeline9(const std::vector<ObjectReference>& nation_input_objects,
                                    const std::vector<ObjectReference>& supplier_input_objects) const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ21() const;

  // Query 22: customers without orders above the average balance of their country codes (anti join, scalar average
  // joined in on a constant).
  PipelineData GenerateQ22Pipeline4(const std::vector<ObjectReference>& customer_input_objects,
                                    const std::vector<ObjectReference>& no_orders_input_objects) const;
  std::vector<std::shared_ptr<PqpPipeline>> GenerateQ22() const;
};

class TpchPqpGeneratorConfig : public AbstractCompilerConfig {
 public:
  TpchPqpGeneratorConfig(const CompilerName& compiler_name, const QueryId& query_id, const ScaleFactor& scale_factor,
                         const ObjectReference& shuffle_storage_prefix,
                         const Aws::Utils::Json::JsonValue& query_configuration = Aws::Utils::Json::JsonValue()
                         /* Contains the join algorithm and resource allocation for each pipeline of the query. */);

  std::shared_ptr<AbstractCompiler> GenerateCompiler() const final;
  Aws::Utils::Json::JsonValue ToJson() const final;
  bool operator==(const TpchPqpGeneratorConfig& other) const;

 private:
  const Aws::Utils::Json::JsonValue query_configuration_;
};

}  // namespace skyrise

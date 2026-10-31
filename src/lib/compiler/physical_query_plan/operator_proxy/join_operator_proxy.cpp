#include "join_operator_proxy.hpp"

#include <sstream>

#include <boost/container_hash/hash.hpp>

#include "operator/hash_join_operator.hpp"
#include "operator/join_operator_predicate.hpp"
#include "operator/sorted_merge_join_operator.hpp"

namespace {

const std::string kJsonKeyJoinMode = "join_mode";
const std::string kJsonKeyPrimaryPredicate = "primary_predicate";
const std::string kJsonKeySecondaryPredicates = "secondary_predicates";
const std::string kJsonKeyColumnIdLeft = "column_id_left";
const std::string kJsonKeyColumnIdRight = "column_id_right";
const std::string kJsonKeyPredicateCondition = "predicate_condition";

const std::string kNameHash = "HashJoin";
const std::string kNameSortMerge = "SortMergeJoin";

bool JoinImplementationSupports(const skyrise::OperatorType operator_type, const skyrise::JoinMode join_mode) {
  switch (operator_type) {
    case skyrise::OperatorType::kHashJoin:
      return skyrise::HashJoinOperator::Supports(join_mode);
    case skyrise::OperatorType::kSortMergeJoin:
      return skyrise::SortedMergeJoinOperator::Supports(join_mode);
    default:
      return false;
  }
}

}  // namespace

namespace skyrise {

JoinOperatorProxy::JoinOperatorProxy(const JoinMode mode,
                                     const std::shared_ptr<const JoinOperatorPredicate>& primary_predicate,
                                     std::vector<std::shared_ptr<JoinOperatorPredicate>> secondary_predicates,
                                     OperatorType operator_type)
    : AbstractOperatorProxy(operator_type),
      mode_(mode),
      primary_predicate_(primary_predicate ? std::make_shared<const JoinOperatorPredicate>(*primary_predicate)
                                           : nullptr),
      secondary_predicates_(std::move(secondary_predicates)) {
  Assert(operator_type == OperatorType::kHashJoin || operator_type == OperatorType::kSortMergeJoin,
         "The given operator type is not a valid join implementation.");
  Assert(JoinImplementationSupports(operator_type, mode_),
         "The selected join implementation does not support this join mode.");
  Assert(primary_predicate_, "JoinOperatorProxy requires a primary predicate.");
  Assert(primary_predicate_->predicate_condition == PredicateCondition::kEquals,
         "JoinOperatorProxy only supports equality predicates.");
  Assert(secondary_predicates_.empty(), "JoinOperatorProxy does not support secondary predicates yet.");
}

const std::string& JoinOperatorProxy::Name() const {
  switch (type_) {
    case OperatorType::kHashJoin:
      return kNameHash;
    case OperatorType::kSortMergeJoin:
      return kNameSortMerge;
    default:
      Fail("Undefined join implementation name.");
  }
}

std::string JoinOperatorProxy::Description(const DescriptionMode mode) const {
  std::stringstream stream;
  const char separator = mode == DescriptionMode::kSingleLine ? ' ' : '\n';
  stream << AbstractOperatorProxy::Description(mode) << separator;

  stream << mode_;

  // TODO(tobodner): resolve table names to display where clause
  stream << separator << "where column #" << primary_predicate_->column_id_left << " ";
  stream << magic_enum::enum_name(primary_predicate_->predicate_condition) << " ";
  stream << "column #" << primary_predicate_->column_id_right;

  // Join predicates
  if (!secondary_predicates_.empty()) {
    stream << separator << "and ";

    for (size_t i = 0; i < secondary_predicates_.size(); ++i) {
      stream << "column #" << secondary_predicates_[i]->column_id_left << " ";
      stream << magic_enum::enum_name(secondary_predicates_[i]->predicate_condition) << " ";
      stream << "column #" << secondary_predicates_[i]->column_id_right;

      if (i < secondary_predicates_.size() - 1) {
        stream << separator << "and ";
      }
    }
  }

  return stream.str();
}

bool JoinOperatorProxy::RequiresRightInput() const { return true; }

JoinMode JoinOperatorProxy::GetJoinMode() const { return mode_; }

const std::shared_ptr<const JoinOperatorPredicate>& JoinOperatorProxy::PrimaryPredicate() const {
  return primary_predicate_;
}

const std::vector<std::shared_ptr<JoinOperatorPredicate>>& JoinOperatorProxy::SecondaryPredicates() const {
  return secondary_predicates_;
}

bool JoinOperatorProxy::IsPipelineBreaker() const { return true; }

size_t JoinOperatorProxy::OutputObjectsCount() const {
  // TODO(tobodner): Currently, we do not have a join implementation. But, since we aim for a distributed join, we
  // assume
  //               multiple output partitions. The following partition output count, however, is arbitrary and just for
  //               testing purposes.
  //               Replace with some proper logic, if possible.
  return std::max(LeftInput()->OutputObjectsCount(), RightInput()->OutputObjectsCount());
}

size_t JoinOperatorProxy::OutputColumnsCount() const {
  // Semi- and anti-joins project only the left input's columns.
  if (mode_ == JoinMode::kSemi || mode_ == JoinMode::kAntiNullAsFalse || mode_ == JoinMode::kAntiNullAsTrue) {
    return LeftInput()->OutputColumnsCount();
  }
  return LeftInput()->OutputColumnsCount() + RightInput()->OutputColumnsCount();
}

void JoinOperatorProxy::SetImplementation(OperatorType operator_type) {
  Assert(operator_type == OperatorType::kHashJoin || operator_type == OperatorType::kSortMergeJoin,
         "The given operator type is not a valid join implementation.");
  Assert(JoinImplementationSupports(operator_type, mode_),
         "The selected join implementation does not support this join mode.");
  if (operator_type == type_) {
    return;
  }
  Assert(operator_instance_ == nullptr,
         "The join implementation must be selected before a runtime operator is created and cached.");
  type_ = operator_type;
}

Aws::Utils::Json::JsonValue JoinOperatorProxy::ToJson() const {
  auto json = AbstractOperatorProxy::ToJson();
  json.WithString(kJsonKeyJoinMode, std::string(magic_enum::enum_name(mode_)));

  if (primary_predicate_) {
    json.WithObject(kJsonKeyPrimaryPredicate, SerializePredicate(primary_predicate_));
  }

  if (!secondary_predicates_.empty()) {
    Aws::Utils::Array<Aws::Utils::Json::JsonValue> json_secondary_predicates(secondary_predicates_.size());

    for (size_t i = 0; i < secondary_predicates_.size(); ++i) {
      json_secondary_predicates[i] = SerializePredicate(secondary_predicates_[i]);
    }

    json.WithArray(kJsonKeySecondaryPredicates, json_secondary_predicates);
  }

  return json;
}

std::shared_ptr<AbstractOperatorProxy> JoinOperatorProxy::FromJson(const Aws::Utils::Json::JsonView& json) {
  Assert(json.ValueExists(kJsonKeyJoinMode), "JoinOperatorProxy must have a join mode.");
  const auto join_mode_str = json.GetString(kJsonKeyJoinMode);
  const auto join_mode_opt = magic_enum::enum_cast<JoinMode>(join_mode_str);
  Assert(join_mode_opt.has_value(), "Invalid join_mode '" + std::string(join_mode_str) + "'.");
  const JoinMode join_mode = *join_mode_opt;
  std::shared_ptr<JoinOperatorPredicate> primary_predicate = nullptr;

  if (json.ValueExists(kJsonKeyPrimaryPredicate)) {
    primary_predicate = DeserializePredicate(json.GetObject(kJsonKeyPrimaryPredicate));
  }

  std::vector<std::shared_ptr<JoinOperatorPredicate>> secondary_predicates;

  if (json.ValueExists(kJsonKeySecondaryPredicates)) {
    const auto json_secondary_predicates = json.GetArray(kJsonKeySecondaryPredicates);
    secondary_predicates.reserve(json_secondary_predicates.GetLength());

    for (size_t i = 0; i < json_secondary_predicates.GetLength(); ++i) {
      secondary_predicates.push_back(DeserializePredicate(json_secondary_predicates[i]));
    }
  }

  const auto operator_type_str = json.GetString(kJsonKeyOperatorType);
  const auto operator_type_opt = magic_enum::enum_cast<OperatorType>(operator_type_str);
  Assert(operator_type_opt.has_value(), "Invalid operator_type '" + std::string(operator_type_str) + "'.");
  const auto operator_type = *operator_type_opt;
  auto join_proxy = JoinOperatorProxy::Make(join_mode, primary_predicate, secondary_predicates, operator_type);
  join_proxy->SetAttributesFromJson(json);
  return join_proxy;
}

std::shared_ptr<AbstractOperatorProxy> JoinOperatorProxy::OnDeepCopy(
    const std::shared_ptr<AbstractOperatorProxy>& copied_left_input,
    const std::shared_ptr<AbstractOperatorProxy>& copied_right_input) const {
  std::shared_ptr<JoinOperatorPredicate> primary_predicate_copy = nullptr;

  if (primary_predicate_) {
    primary_predicate_copy = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
        .column_id_left = primary_predicate_->column_id_left,
        .column_id_right = primary_predicate_->column_id_right,
        .predicate_condition = primary_predicate_->predicate_condition,
    });
  }

  std::vector<std::shared_ptr<JoinOperatorPredicate>> secondary_join_predicates_copy;

  if (!secondary_predicates_.empty()) {
    secondary_join_predicates_copy.reserve(secondary_predicates_.size());

    for (const auto& predicate : secondary_predicates_) {
      secondary_join_predicates_copy.push_back(std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
          .column_id_left = predicate->column_id_left,
          .column_id_right = predicate->column_id_right,
          .predicate_condition = predicate->predicate_condition,
      }));
    }
  }

  return JoinOperatorProxy::Make(mode_, primary_predicate_copy, secondary_join_predicates_copy, type_,
                                 copied_left_input, copied_right_input);
}

size_t JoinOperatorProxy::ShallowHash() const {
  size_t hash = boost::hash_value(mode_);
  boost::hash_combine(hash, type_);
  boost::hash_combine(hash, primary_predicate_->Hash());
  for (const auto& secondary_predicate : secondary_predicates_) {
    boost::hash_combine(hash, secondary_predicate->Hash());
  }

  return hash;
}

std::shared_ptr<AbstractOperator> JoinOperatorProxy::CreateOperatorInstanceRecursively() {
  Assert(secondary_predicates_.empty(), "Join does not support secondary predicates yet.");
  Assert(LeftInput(), "Join needs a left input.");
  Assert(RightInput(), "Join needs a right input.");
  Assert(JoinImplementationSupports(type_, mode_), "The selected join implementation does not support this join mode.");

  switch (type_) {
    case OperatorType::kHashJoin:
      return std::make_shared<HashJoinOperator>(LeftInput()->GetOrCreateOperatorInstance(),
                                                RightInput()->GetOrCreateOperatorInstance(), primary_predicate_, mode_);
    case OperatorType::kSortMergeJoin:
      return std::make_shared<SortedMergeJoinOperator>(LeftInput()->GetOrCreateOperatorInstance(),
                                                       RightInput()->GetOrCreateOperatorInstance(), primary_predicate_,
                                                       mode_);
    default:
      Fail("Unimplemented join operator.");
  }
}

Aws::Utils::Json::JsonValue JoinOperatorProxy::SerializePredicate(
    const std::shared_ptr<const JoinOperatorPredicate>& predicate) {
  return Aws::Utils::Json::JsonValue()
      .WithInteger(kJsonKeyColumnIdLeft, predicate->column_id_left)
      .WithInteger(kJsonKeyColumnIdRight, predicate->column_id_right)
      .WithString(kJsonKeyPredicateCondition, std::string(magic_enum::enum_name(predicate->predicate_condition)));
}

std::shared_ptr<JoinOperatorPredicate> JoinOperatorProxy::DeserializePredicate(
    const Aws::Utils::Json::JsonView& predicate) {
  Assert(predicate.ValueExists(kJsonKeyColumnIdLeft), "Predicate must contain a left column id.");
  Assert(predicate.ValueExists(kJsonKeyColumnIdRight), "Predicate must contain a right column id.");
  Assert(predicate.ValueExists(kJsonKeyPredicateCondition), "Predicate must contain a predicate condition.");

  const std::string predicate_condition_str = predicate.GetString(kJsonKeyPredicateCondition);
  const auto predicate_condition_opt = magic_enum::enum_cast<PredicateCondition>(predicate_condition_str);
  Assert(predicate_condition_opt.has_value(), "Invalid predicate_condition '" + predicate_condition_str + "'.");

  return std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = static_cast<ColumnId>(predicate.GetInteger(kJsonKeyColumnIdLeft)),
      .column_id_right = static_cast<ColumnId>(predicate.GetInteger(kJsonKeyColumnIdRight)),
      .predicate_condition = predicate_condition_opt.value(),
  });
}

std::shared_ptr<JoinOperatorPredicate> JoinOperatorPredicate_(
    const std::shared_ptr<BinaryPredicateExpression>& binary_predicate_expression) {
  Assert(binary_predicate_expression->LeftOperand()->GetExpressionType() == ExpressionType::kPqpColumn &&
             binary_predicate_expression->RightOperand()->GetExpressionType() == ExpressionType::kPqpColumn,
         "Binary predicate must have PQP columns as operands.");
  const auto left_pqp_column =
      std::static_pointer_cast<PqpColumnExpression>(binary_predicate_expression->LeftOperand());
  const auto right_pqp_column =
      std::static_pointer_cast<PqpColumnExpression>(binary_predicate_expression->RightOperand());

  auto join_operator_predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = left_pqp_column->GetColumnId(),
      .column_id_right = right_pqp_column->GetColumnId(),
      .predicate_condition = binary_predicate_expression->GetPredicateCondition(),
  });
  return join_operator_predicate;
}

}  // namespace skyrise

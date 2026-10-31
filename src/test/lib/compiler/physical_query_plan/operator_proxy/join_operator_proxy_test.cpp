#include "compiler/physical_query_plan/operator_proxy/join_operator_proxy.hpp"

#include <array>
#include <vector>

#include <gtest/gtest.h>

#include "compiler/physical_query_plan/operator_proxy/import_operator_proxy.hpp"
#include "operator/join_operator_predicate.hpp"
#include "types.hpp"

namespace skyrise {

class JoinOperatorProxyTest : public ::testing::Test {
 protected:
  void SetUp() override {
    primary_predicate_ = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
        .column_id_left = 0,
        .column_id_right = 0,
        .predicate_condition = PredicateCondition::kEquals,
    });
  }

  std::shared_ptr<JoinOperatorPredicate> primary_predicate_;
  std::vector<std::shared_ptr<JoinOperatorPredicate>> empty_secondary_predicates_;
  static inline const std::vector<ObjectReference> kObjectReferences = {
      ObjectReference("dummy_bucket", "key1.orc"),
      ObjectReference("dummy_bucket", "key2.orc"),
      ObjectReference("dummy_bucket", "key3.orc"),
  };
};

TEST_F(JoinOperatorProxyTest, BaseProperties) {
  const auto join_proxy = JoinOperatorProxy::Make(JoinMode::kInner, primary_predicate_, empty_secondary_predicates_,
                                                  OperatorType::kHashJoin);
  EXPECT_EQ(join_proxy->Type(), OperatorType::kHashJoin);
  EXPECT_TRUE(join_proxy->RequiresRightInput());
  EXPECT_TRUE(join_proxy->IsPipelineBreaker());
}

TEST_F(JoinOperatorProxyTest, BasePropertiesSortMerge) {
  const auto join_proxy = JoinOperatorProxy::Make(JoinMode::kInner, primary_predicate_, empty_secondary_predicates_,
                                                  OperatorType::kSortMergeJoin);
  EXPECT_EQ(join_proxy->Type(), OperatorType::kSortMergeJoin);
  EXPECT_TRUE(join_proxy->RequiresRightInput());
  EXPECT_TRUE(join_proxy->IsPipelineBreaker());
}

TEST_F(JoinOperatorProxyTest, Description) {
  const auto join_proxy = JoinOperatorProxy::Make(JoinMode::kInner, primary_predicate_, empty_secondary_predicates_,
                                                  OperatorType::kHashJoin);
  join_proxy->SetImplementation(OperatorType::kHashJoin);

  EXPECT_EQ(join_proxy->Description(DescriptionMode::kSingleLine),
            "[HashJoin] Inner where column #0 kEquals column #0");
  EXPECT_EQ(join_proxy->Description(DescriptionMode::kMultiLine),
            "[HashJoin]\nInner\nwhere column #0 kEquals column #0");
}

TEST_F(JoinOperatorProxyTest, DescriptionSortMerge) {
  const auto join_proxy = JoinOperatorProxy::Make(JoinMode::kInner, primary_predicate_, empty_secondary_predicates_,
                                                  OperatorType::kSortMergeJoin);
  join_proxy->SetImplementation(OperatorType::kSortMergeJoin);

  EXPECT_EQ(join_proxy->Description(DescriptionMode::kSingleLine),
            "[SortMergeJoin] Inner where column #0 kEquals column #0");
  EXPECT_EQ(join_proxy->Description(DescriptionMode::kMultiLine),
            "[SortMergeJoin]\nInner\nwhere column #0 kEquals column #0");
}

TEST_F(JoinOperatorProxyTest, RejectsUnsupportedPredicatesBeforePlanning) {
  const auto non_equality_predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kLessThan,
  });
  EXPECT_THROW(static_cast<void>(JoinOperatorProxy::Make(JoinMode::kInner, non_equality_predicate,
                                                         empty_secondary_predicates_, OperatorType::kHashJoin)),
               std::logic_error);

  const std::vector<std::shared_ptr<JoinOperatorPredicate>> secondary_predicates{
      std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
          .column_id_left = 0,
          .column_id_right = 1,
          .predicate_condition = PredicateCondition::kEquals,
      }),
  };
  EXPECT_THROW(static_cast<void>(JoinOperatorProxy::Make(JoinMode::kInner, primary_predicate_, secondary_predicates,
                                                         OperatorType::kHashJoin)),
               std::logic_error);
}

TEST_F(JoinOperatorProxyTest, OwnsAnImmutablePredicateCopy) {
  const auto join_proxy = JoinOperatorProxy::Make(JoinMode::kInner, primary_predicate_, empty_secondary_predicates_,
                                                  OperatorType::kHashJoin);

  EXPECT_NE(join_proxy->PrimaryPredicate(), primary_predicate_);
  primary_predicate_->column_id_left = 1;
  primary_predicate_->predicate_condition = PredicateCondition::kNotEquals;

  EXPECT_EQ(join_proxy->PrimaryPredicate()->column_id_left, 0);
  EXPECT_EQ(join_proxy->PrimaryPredicate()->predicate_condition, PredicateCondition::kEquals);

  const auto proxy_from_immutable_predicate = JoinOperatorProxy::Make(
      JoinMode::kInner, join_proxy->PrimaryPredicate(), empty_secondary_predicates_, OperatorType::kHashJoin);
  EXPECT_EQ(proxy_from_immutable_predicate->PrimaryPredicate()->predicate_condition, PredicateCondition::kEquals);
}

TEST_F(JoinOperatorProxyTest, RejectsUnsupportedJoinModeImplementationPairs) {
  const std::array unsupported_sorted_merge_modes = {
      JoinMode::kSemi,
      JoinMode::kAntiNullAsFalse,
      JoinMode::kAntiNullAsTrue,
      JoinMode::kCross,
  };

  for (const auto mode : unsupported_sorted_merge_modes) {
    EXPECT_THROW(static_cast<void>(JoinOperatorProxy::Make(mode, primary_predicate_, empty_secondary_predicates_,
                                                           OperatorType::kSortMergeJoin)),
                 std::logic_error)
        << "Failed for mode: " << static_cast<int>(mode);
  }

  EXPECT_THROW(static_cast<void>(JoinOperatorProxy::Make(JoinMode::kCross, nullptr, empty_secondary_predicates_,
                                                         OperatorType::kHashJoin)),
               std::logic_error);
  EXPECT_THROW(static_cast<void>(JoinOperatorProxy::Make(JoinMode::kInner, primary_predicate_,
                                                         empty_secondary_predicates_, OperatorType::kProjection)),
               std::logic_error);
}

TEST_F(JoinOperatorProxyTest, AcceptsSupportedJoinModeImplementationPairs) {
  const std::array supported_hash_modes = {
      JoinMode::kInner, JoinMode::kLeftOuter,       JoinMode::kRightOuter,     JoinMode::kFullOuter,
      JoinMode::kSemi,  JoinMode::kAntiNullAsFalse, JoinMode::kAntiNullAsTrue,
  };
  const std::array supported_sorted_merge_modes = {
      JoinMode::kInner,
      JoinMode::kLeftOuter,
      JoinMode::kRightOuter,
      JoinMode::kFullOuter,
  };

  for (const auto mode : supported_hash_modes) {
    EXPECT_NO_THROW(static_cast<void>(
        JoinOperatorProxy::Make(mode, primary_predicate_, empty_secondary_predicates_, OperatorType::kHashJoin)))
        << "Failed for mode: " << static_cast<int>(mode);
  }
  for (const auto mode : supported_sorted_merge_modes) {
    EXPECT_NO_THROW(static_cast<void>(
        JoinOperatorProxy::Make(mode, primary_predicate_, empty_secondary_predicates_, OperatorType::kSortMergeJoin)))
        << "Failed for mode: " << static_cast<int>(mode);
  }
}

TEST_F(JoinOperatorProxyTest, SetImplementationValidatesJoinModeAndPreservesCurrentImplementationOnFailure) {
  const auto semi_join = JoinOperatorProxy::Make(JoinMode::kSemi, primary_predicate_, empty_secondary_predicates_,
                                                 OperatorType::kHashJoin);

  EXPECT_THROW(semi_join->SetImplementation(OperatorType::kSortMergeJoin), std::logic_error);
  EXPECT_EQ(semi_join->Type(), OperatorType::kHashJoin);

  const auto inner_join = JoinOperatorProxy::Make(JoinMode::kInner, primary_predicate_, empty_secondary_predicates_,
                                                  OperatorType::kHashJoin);
  EXPECT_NO_THROW(inner_join->SetImplementation(OperatorType::kSortMergeJoin));
  EXPECT_EQ(inner_join->Type(), OperatorType::kSortMergeJoin);
}

TEST_F(JoinOperatorProxyTest, SetImplementationRejectsChangesAfterRuntimeOperatorCreation) {
  const auto join_proxy = JoinOperatorProxy::Make(
      JoinMode::kInner, primary_predicate_, empty_secondary_predicates_, OperatorType::kHashJoin,
      ImportOperatorProxy::Make(kObjectReferences, std::vector<ColumnId>{ColumnId{0}}),
      ImportOperatorProxy::Make(kObjectReferences, std::vector<ColumnId>{ColumnId{0}}));
  const auto runtime_operator = join_proxy->GetOrCreateOperatorInstance();

  ASSERT_EQ(runtime_operator->Type(), OperatorType::kHashJoin);
  EXPECT_THROW(join_proxy->SetImplementation(OperatorType::kSortMergeJoin), std::logic_error);
  EXPECT_EQ(join_proxy->Type(), OperatorType::kHashJoin);
  EXPECT_EQ(join_proxy->GetOrCreateOperatorInstance(), runtime_operator);
}

TEST_F(JoinOperatorProxyTest, OutputObjectsCount) {
  const std::vector<ColumnId> column_ids = {ColumnId{0}};
  const auto import_proxy_a = ImportOperatorProxy::Make(kObjectReferences, std::vector<ColumnId>{ColumnId{0}});
  import_proxy_a->SetOutputObjectsCount(1);
  const auto import_proxy_b = ImportOperatorProxy::Make(kObjectReferences, std::vector<ColumnId>{ColumnId{0}});
  import_proxy_b->SetOutputObjectsCount(2);
  // clang-format off

  const auto join_proxy =
  JoinOperatorProxy::Make(JoinMode::kInner, primary_predicate_, empty_secondary_predicates_, OperatorType::kHashJoin,
    import_proxy_a,
    import_proxy_b);

  // clang-format on
  EXPECT_EQ(join_proxy->OutputObjectsCount(), 2);
}

TEST_F(JoinOperatorProxyTest, OutputColumnsCount) {
  // clang-format off
  const auto join_proxy =
  JoinOperatorProxy::Make(JoinMode::kInner, primary_predicate_, empty_secondary_predicates_, OperatorType::kHashJoin,
    ImportOperatorProxy::Make(kObjectReferences, std::vector<ColumnId>{ColumnId{0}}),
    ImportOperatorProxy::Make(kObjectReferences, std::vector<ColumnId>{ColumnId{0}, ColumnId{1}}));
  // clang-format on
  EXPECT_EQ(join_proxy->OutputColumnsCount(), 3);
}

TEST_F(JoinOperatorProxyTest, OutputColumnsCountForSemiAndAntiJoins) {
  const std::array left_projecting_modes = {
      JoinMode::kSemi,
      JoinMode::kAntiNullAsFalse,
      JoinMode::kAntiNullAsTrue,
  };

  for (const auto mode : left_projecting_modes) {
    const auto join_proxy = JoinOperatorProxy::Make(
        mode, primary_predicate_, empty_secondary_predicates_, OperatorType::kHashJoin,
        ImportOperatorProxy::Make(kObjectReferences, std::vector<ColumnId>{ColumnId{0}}),
        ImportOperatorProxy::Make(kObjectReferences, std::vector<ColumnId>{ColumnId{0}, ColumnId{1}}));
    EXPECT_EQ(join_proxy->OutputColumnsCount(), 1) << "Failed for mode: " << static_cast<int>(mode);
  }
}

TEST_F(JoinOperatorProxyTest, SerializeAndDeserialize) {
  const auto join_proxy = JoinOperatorProxy::Make(JoinMode::kInner, primary_predicate_, empty_secondary_predicates_,
                                                  OperatorType::kHashJoin);

  join_proxy->SetImplementation(OperatorType::kHashJoin);

  const auto proxy_json = join_proxy->ToJson();

  const auto deserialized_proxy = JoinOperatorProxy::FromJson(proxy_json);
  const auto deserialized_join_proxy = std::dynamic_pointer_cast<JoinOperatorProxy>(deserialized_proxy);

  EXPECT_EQ(deserialized_join_proxy->PrimaryPredicate()->column_id_left, primary_predicate_->column_id_left);
  EXPECT_EQ(deserialized_join_proxy->PrimaryPredicate()->column_id_right, primary_predicate_->column_id_right);
  EXPECT_EQ(deserialized_join_proxy->PrimaryPredicate()->predicate_condition, primary_predicate_->predicate_condition);

  EXPECT_EQ(deserialized_join_proxy->SecondaryPredicates().size(), empty_secondary_predicates_.size());
  EXPECT_EQ(deserialized_join_proxy->GetJoinMode(), JoinMode::kInner);
  EXPECT_EQ(deserialized_join_proxy->Type(), OperatorType::kHashJoin);

  const auto reserialized_proxy_json = deserialized_proxy->ToJson();

  EXPECT_EQ(proxy_json.View().WriteCompact(), reserialized_proxy_json.View().WriteCompact());
}

TEST_F(JoinOperatorProxyTest, SerializeAndDeserializeSemiAndAntiJoins) {
  const std::array left_projecting_modes = {
      JoinMode::kSemi,
      JoinMode::kAntiNullAsFalse,
      JoinMode::kAntiNullAsTrue,
  };

  for (const auto mode : left_projecting_modes) {
    const auto join_proxy =
        JoinOperatorProxy::Make(mode, primary_predicate_, empty_secondary_predicates_, OperatorType::kHashJoin);
    const auto proxy_json = join_proxy->ToJson();
    const auto deserialized_proxy = JoinOperatorProxy::FromJson(proxy_json);
    const auto deserialized_join_proxy = std::dynamic_pointer_cast<JoinOperatorProxy>(deserialized_proxy);

    ASSERT_NE(deserialized_join_proxy, nullptr);
    EXPECT_EQ(deserialized_join_proxy->GetJoinMode(), mode);
    EXPECT_EQ(deserialized_join_proxy->Type(), OperatorType::kHashJoin);
    EXPECT_EQ(proxy_json.View().WriteCompact(), deserialized_proxy->ToJson().View().WriteCompact());
  }
}

TEST_F(JoinOperatorProxyTest, DeserializationRejectsUnsupportedJoinModeImplementationPair) {
  const auto join_proxy = JoinOperatorProxy::Make(JoinMode::kSemi, primary_predicate_, empty_secondary_predicates_,
                                                  OperatorType::kHashJoin);
  auto proxy_json = join_proxy->ToJson();
  proxy_json.WithString(kJsonKeyOperatorType, "kSortMergeJoin");

  EXPECT_THROW(static_cast<void>(JoinOperatorProxy::FromJson(proxy_json)), std::logic_error);
}

TEST_F(JoinOperatorProxyTest, DeepCopy) {
  // clang-format off
  const auto join_proxy =
  JoinOperatorProxy::Make(JoinMode::kLeftOuter, primary_predicate_, empty_secondary_predicates_, OperatorType::kHashJoin,
    ImportOperatorProxy::Make(kObjectReferences, std::vector<ColumnId>{ColumnId{0}}),
    ImportOperatorProxy::Make(kObjectReferences, std::vector<ColumnId>{ColumnId{0}, ColumnId{1}}));

  // clang-format on
  const auto join_proxy_copy = std::dynamic_pointer_cast<JoinOperatorProxy>(join_proxy->DeepCopy());
  EXPECT_EQ(join_proxy_copy->GetJoinMode(), JoinMode::kLeftOuter);
  EXPECT_NE(join_proxy_copy->PrimaryPredicate(), join_proxy->PrimaryPredicate());
  EXPECT_TRUE(join_proxy_copy->SecondaryPredicates().empty());
  EXPECT_EQ(join_proxy_copy->InputNodeCount(), 2);
  // Without input
  join_proxy->SetLeftInput(nullptr);
  join_proxy->SetRightInput(nullptr);
  EXPECT_EQ(join_proxy->DeepCopy()->InputNodeCount(), 0);
}

TEST_F(JoinOperatorProxyTest, DeepCopyPreservesSemiAndAntiJoinModes) {
  const std::array left_projecting_modes = {
      JoinMode::kSemi,
      JoinMode::kAntiNullAsFalse,
      JoinMode::kAntiNullAsTrue,
  };

  for (const auto mode : left_projecting_modes) {
    const auto join_proxy =
        JoinOperatorProxy::Make(mode, primary_predicate_, empty_secondary_predicates_, OperatorType::kHashJoin);
    const auto join_proxy_copy = std::dynamic_pointer_cast<JoinOperatorProxy>(join_proxy->DeepCopy());

    ASSERT_NE(join_proxy_copy, nullptr);
    EXPECT_EQ(join_proxy_copy->GetJoinMode(), mode);
    EXPECT_EQ(join_proxy_copy->Type(), OperatorType::kHashJoin);
  }
}

TEST_F(JoinOperatorProxyTest, CreateOperatorInstance) {
  // clang-format off
  const auto join_proxy =
  JoinOperatorProxy::Make(JoinMode::kInner, primary_predicate_, empty_secondary_predicates_, OperatorType::kHashJoin,
    ImportOperatorProxy::Make(kObjectReferences, std::vector<ColumnId>{ColumnId{0}}),
    ImportOperatorProxy::Make(kObjectReferences, std::vector<ColumnId>{ColumnId{0}, ColumnId{1}}));

  // clang-format on
  join_proxy->SetImplementation(OperatorType::kHashJoin);
  EXPECT_TRUE(join_proxy->GetOrCreateOperatorInstance());
}

TEST_F(JoinOperatorProxyTest, DeserializationRejectsUnsupportedPredicates) {
  const auto join_proxy = JoinOperatorProxy::Make(JoinMode::kInner, primary_predicate_, empty_secondary_predicates_,
                                                  OperatorType::kHashJoin);
  auto non_equality_json = join_proxy->ToJson();
  non_equality_json.WithObject("primary_predicate", Aws::Utils::Json::JsonValue()
                                                        .WithInteger("column_id_left", 0)
                                                        .WithInteger("column_id_right", 0)
                                                        .WithString("predicate_condition", "kLessThan"));
  EXPECT_THROW(static_cast<void>(JoinOperatorProxy::FromJson(non_equality_json)), std::logic_error);

  const std::vector<std::shared_ptr<JoinOperatorPredicate>> secondary_predicates{
      std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
          .column_id_left = 0,
          .column_id_right = 1,
          .predicate_condition = PredicateCondition::kEquals,
      }),
  };
  Aws::Utils::Array<Aws::Utils::Json::JsonValue> serialized_secondary_predicates(secondary_predicates.size());
  serialized_secondary_predicates[0]
      .WithInteger("column_id_left", secondary_predicates[0]->column_id_left)
      .WithInteger("column_id_right", secondary_predicates[0]->column_id_right)
      .WithString("predicate_condition", "kEquals");
  auto secondary_predicate_json = join_proxy->ToJson();
  secondary_predicate_json.WithArray("secondary_predicates", serialized_secondary_predicates);
  EXPECT_THROW(static_cast<void>(JoinOperatorProxy::FromJson(secondary_predicate_json)), std::logic_error);
}

TEST_F(JoinOperatorProxyTest, ShallowHashDiffersByJoinMode) {
  // Two proxies with identical configuration must hash equal.
  // Hash() is the public accessor that delegates through ShallowHash().
  const auto proxy1 = JoinOperatorProxy::Make(JoinMode::kInner, primary_predicate_, empty_secondary_predicates_,
                                              OperatorType::kHashJoin);
  const auto proxy2 = JoinOperatorProxy::Make(JoinMode::kInner, primary_predicate_, empty_secondary_predicates_,
                                              OperatorType::kHashJoin);
  EXPECT_EQ(proxy1->Hash(), proxy2->Hash());

  // Different JoinMode must produce a different hash.
  const auto proxy3 = JoinOperatorProxy::Make(JoinMode::kLeftOuter, primary_predicate_, empty_secondary_predicates_,
                                              OperatorType::kHashJoin);
  EXPECT_NE(proxy1->Hash(), proxy3->Hash());

  // The primary predicate is included in the hash.
  const auto different_primary_predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 1,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto proxy4 = JoinOperatorProxy::Make(JoinMode::kInner, different_primary_predicate,
                                              empty_secondary_predicates_, OperatorType::kHashJoin);
  EXPECT_NE(proxy1->Hash(), proxy4->Hash());
}

TEST_F(JoinOperatorProxyTest, CreateOperatorInstanceForSortMergeJoin) {
  // clang-format off
  const auto join_proxy =
  JoinOperatorProxy::Make(JoinMode::kInner, primary_predicate_, empty_secondary_predicates_,
                          OperatorType::kSortMergeJoin,
    ImportOperatorProxy::Make(kObjectReferences, std::vector<ColumnId>{ColumnId{0}}),
    ImportOperatorProxy::Make(kObjectReferences, std::vector<ColumnId>{ColumnId{0}, ColumnId{1}}));
  // clang-format on
  join_proxy->SetImplementation(OperatorType::kSortMergeJoin);
  EXPECT_TRUE(join_proxy->GetOrCreateOperatorInstance());
}

}  // namespace skyrise

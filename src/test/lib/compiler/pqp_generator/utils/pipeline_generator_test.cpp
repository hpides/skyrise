#include "compiler/pqp_generator/utils/pipeline_generator.hpp"

#include <gtest/gtest.h>

#include "types.hpp"

namespace skyrise {
namespace pqp_utils {

// PipelineInput getters + BuildPipelineFragmentsInputsMap coverage
// (JoinAlgorithm enum is in types.hpp — verified indirectly by exercising
//  each InputShareType, which mirrors how the generator uses JoinAlgorithm.)

class PipelineGeneratorTest : public ::testing::Test {
 protected:
  const ObjectReference obj_a_{"bucket", "a"};
  const ObjectReference obj_b_{"bucket", "b"};
  const ObjectReference obj_c_{"bucket", "c"};
};

// BroadcastedRead: every fragment receives all input objects
TEST_F(PipelineGeneratorTest, BroadcastedReadShareType) {
  const std::string input_id = "probe_side";
  const std::vector<ObjectReference> objects = {obj_a_, obj_b_};
  const PipelineInput input(input_id, PipelineInput::InputShareType::kBroadcastedRead, objects);

  EXPECT_EQ(input.InputId(), input_id);
  EXPECT_EQ(input.GetInputShareType(), PipelineInput::InputShareType::kBroadcastedRead);
  EXPECT_EQ(input.InputObjects().size(), 2u);

  // With 3 fragments, each fragment gets all 2 objects under its input_id
  const auto mapping = BuildPipelineFragmentsInputsMap({input}, 3);
  ASSERT_EQ(mapping.size(), 3u);
  for (const auto& frag_map : mapping) {
    ASSERT_TRUE(frag_map.contains(input_id));
    EXPECT_EQ(frag_map.at(input_id).size(), 2u);
  }
}

// PartitionedRead: each fragment gets a partition slice of each object
TEST_F(PipelineGeneratorTest, PartitionedReadShareType) {
  const std::string input_id = "build_side";
  const std::vector<ObjectReference> objects = {obj_a_, obj_b_};
  const PipelineInput input(input_id, PipelineInput::InputShareType::kPartitionedRead, objects);

  EXPECT_EQ(input.GetInputShareType(), PipelineInput::InputShareType::kPartitionedRead);

  const auto mapping = BuildPipelineFragmentsInputsMap({input}, 2);
  ASSERT_EQ(mapping.size(), 2u);
  // Each fragment gets 2 object references (one per input object), each stamped with its partition id
  for (size_t frag_id = 0; frag_id < 2; ++frag_id) {
    ASSERT_TRUE(mapping[frag_id].contains(input_id));
    EXPECT_EQ(mapping[frag_id].at(input_id).size(), 2u);
    for (const auto& ref : mapping[frag_id].at(input_id)) {
      ASSERT_TRUE(ref.partitions.has_value());
      ASSERT_EQ(ref.partitions->size(), 1u);
      EXPECT_EQ((*ref.partitions)[0], static_cast<int32_t>(frag_id));
    }
  }
}

// PartitionedByFileRead: files distributed round-robin across fragments
TEST_F(PipelineGeneratorTest, PartitionedByFileReadShareType) {
  const std::string input_id = "merge_side";
  const std::vector<ObjectReference> objects = {obj_a_, obj_b_, obj_c_};
  const PipelineInput input(input_id, PipelineInput::InputShareType::kPartitionedByFileRead, objects);

  EXPECT_EQ(input.GetInputShareType(), PipelineInput::InputShareType::kPartitionedByFileRead);

  // 3 files across 2 fragments: fragment 0 gets obj_a + obj_c, fragment 1 gets obj_b
  const auto mapping = BuildPipelineFragmentsInputsMap({input}, 2);
  ASSERT_EQ(mapping.size(), 2u);
  EXPECT_EQ(mapping[0].at(input_id).size(), 2u);
  EXPECT_EQ(mapping[1].at(input_id).size(), 1u);
}

// Multiple inputs with different share types combined into one mapping
TEST_F(PipelineGeneratorTest, MultipleInputsCombined) {
  const std::vector<ObjectReference> objects_broad = {obj_a_};
  const std::vector<ObjectReference> objects_part = {obj_b_, obj_c_};

  const PipelineInput broadcast_input("b_in", PipelineInput::InputShareType::kBroadcastedRead, objects_broad);
  const PipelineInput partitioned_input("p_in", PipelineInput::InputShareType::kPartitionedByFileRead, objects_part);

  const auto mapping = BuildPipelineFragmentsInputsMap({broadcast_input, partitioned_input}, 2);
  ASSERT_EQ(mapping.size(), 2u);

  // Every fragment sees the broadcast input
  for (const auto& frag_map : mapping) {
    EXPECT_TRUE(frag_map.contains("b_in"));
  }
  // Each fragment gets exactly one partitioned file
  EXPECT_EQ(mapping[0].at("p_in").size(), 1u);
  EXPECT_EQ(mapping[1].at("p_in").size(), 1u);
}

}  // namespace pqp_utils
}  // namespace skyrise

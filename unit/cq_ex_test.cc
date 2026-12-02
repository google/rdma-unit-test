// Copyright 2021 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <stddef.h>

#include <atomic>
#include <cerrno>
#include <cstdint>
#include <vector>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "absl/container/flat_hash_map.h"
#include "absl/log/log.h"
#include "absl/meta/type_traits.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/time/clock.h"
#include "absl/time/time.h"
#include "absl/types/span.h"
#include "infiniband/verbs.h"
#include "internal/handle_garble.h"
#include "public/introspection.h"
#include "public/rdma_memblock.h"

#include "public/status_matchers.h"
#include "public/verbs_helper_suite.h"
#include "public/verbs_util.h"
#include "unit/batch_op_fixture.h"
#include "unit/rdma_verbs_fixture.h"

namespace rdma_unit_test {

using ::testing::IsNull;
using ::testing::NotNull;

class CqExTest : public RdmaVerbsFixture {
 public:
  void SetUp() override {
    RdmaVerbsFixture::SetUp();
    if (!Introspection().SupportsExtendedCqs()) {
      GTEST_SKIP() << "NIC does not support extended CQs.";
    }
  }

 protected:
  struct BasicSetup {
    ibv_context* context;
    PortAttribute port_attr;
    ibv_pd* pd;
    ibv_comp_channel* channel;
  };

  absl::StatusOr<BasicSetup> CreateBasicSetup() {
    BasicSetup setup;
    ASSIGN_OR_RETURN(setup.context, ibv_.OpenDevice());
    setup.port_attr = ibv_.GetPortAttribute(setup.context);
    setup.pd = ibv_.AllocPd(setup.context);
    if (!setup.pd) {
      return absl::InternalError("Failed to allocate pd.");
    }
    setup.channel = ibv_.CreateChannel(setup.context);
    if (!setup.channel) {
      return absl::InternalError("Failed to create channel.");
    }
    return setup;
  }
};

TEST_F(CqExTest, Basic) {
  ASSERT_OK_AND_ASSIGN(BasicSetup setup, CreateBasicSetup());
  ibv_cq_init_attr_ex cq_attr{.cqe = 10};
  ibv_cq_ex* cq = ibv_create_cq_ex(setup.context, &cq_attr);
  ASSERT_THAT(cq, NotNull());
  ASSERT_EQ(ibv_destroy_cq(ibv_cq_ex_to_cq(cq)), 0);
}

TEST_F(CqExTest, DestroyInvalidCqEx) {
  ASSERT_OK_AND_ASSIGN(BasicSetup setup, CreateBasicSetup());
  ibv_cq_init_attr_ex attr{.cqe = 10};
  ibv_cq_ex* cq = ibv_.CreateCqEx(setup.context, attr);
  ASSERT_THAT(cq, NotNull());
  HandleGarble garble(cq->handle);
  ASSERT_EQ(ibv_destroy_cq(ibv_cq_ex_to_cq(cq)), ENOENT);
}

TEST_F(CqExTest, ZeroCqe) {
  ASSERT_OK_AND_ASSIGN(BasicSetup setup, CreateBasicSetup());
  ibv_cq_init_attr_ex cq_attr{.cqe = 0};
  ibv_cq_ex* cq = ibv_create_cq_ex(setup.context, &cq_attr);
  ASSERT_THAT(cq, IsNull());
}

TEST_F(CqExTest, MaxCqe) {
  ASSERT_OK_AND_ASSIGN(BasicSetup setup, CreateBasicSetup());
  uint32_t max_cqe = Introspection().device_attr().max_cqe;
  EXPECT_THAT(ibv_.CreateCqEx(setup.context, max_cqe), NotNull());
  EXPECT_THAT(ibv_.CreateCqEx(setup.context, max_cqe + 1), IsNull());
}

TEST_F(CqExTest, WithChannel) {
  ASSERT_OK_AND_ASSIGN(BasicSetup setup, CreateBasicSetup());
  ibv_cq_init_attr_ex cq_attr{.cqe = 10, .channel = setup.channel};
  ibv_cq_ex* cq = ibv_create_cq_ex(setup.context, &cq_attr);
  ASSERT_THAT(cq, NotNull());
  ASSERT_EQ(ibv_destroy_cq(ibv_cq_ex_to_cq(cq)), 0);
}

TEST_F(CqExTest, ShareChannel) {
  ASSERT_OK_AND_ASSIGN(BasicSetup setup, CreateBasicSetup());
  ibv_cq_init_attr_ex cq_attr{.cqe = 10, .channel = setup.channel};
  ibv_cq_ex* cq1 = ibv_create_cq_ex(setup.context, &cq_attr);
  ASSERT_THAT(cq1, NotNull());
  ibv_cq_ex* cq2 = ibv_create_cq_ex(setup.context, &cq_attr);
  ASSERT_THAT(cq2, NotNull());
  ASSERT_EQ(ibv_destroy_cq(ibv_cq_ex_to_cq(cq1)), 0);
  ASSERT_EQ(ibv_destroy_cq(ibv_cq_ex_to_cq(cq2)), 0);
}

TEST_F(CqExTest, ZeroCompVector) {
  ASSERT_OK_AND_ASSIGN(BasicSetup setup, CreateBasicSetup());
  ibv_cq_init_attr_ex cq_attr{.cqe = 10};
  ibv_cq_ex* cq = ibv_create_cq_ex(setup.context, &cq_attr);
  ASSERT_THAT(cq, NotNull());
  ASSERT_EQ(ibv_destroy_cq(ibv_cq_ex_to_cq(cq)), 0);
}

TEST_F(CqExTest, LargeCompVector) {
  ASSERT_OK_AND_ASSIGN(BasicSetup setup, CreateBasicSetup());
  ibv_cq_init_attr_ex cq_attr{.cqe = 10,
                              .comp_vector = static_cast<uint32_t>(
                                  setup.context->num_comp_vectors - 1)};
  ibv_cq_ex* cq = ibv_create_cq_ex(setup.context, &cq_attr);
  ASSERT_THAT(cq, NotNull());
  ASSERT_EQ(ibv_destroy_cq(ibv_cq_ex_to_cq(cq)), 0);
}

TEST_F(CqExTest, AboveMaxCompVector) {
  ASSERT_OK_AND_ASSIGN(BasicSetup setup, CreateBasicSetup());
  ibv_cq_init_attr_ex cq_attr{
      .cqe = 10,
      .comp_vector = static_cast<uint32_t>(setup.context->num_comp_vectors)};
  ibv_cq_ex* cq = ibv_create_cq_ex(setup.context, &cq_attr);
  ASSERT_THAT(cq, IsNull());
}

class CqExOpTest : public BatchOpFixture {
 public:
  void SetUp() override {
    BatchOpFixture::SetUp();
    if (!Introspection().SupportsExtendedCqs()) {
      GTEST_SKIP() << "NIC does not support extended CQs.";
    }
  }

 protected:
  struct WcInfo {
    uint64_t wr_id;
    ibv_wc_status status;
    uint32_t qp_num;
    uint64_t timestamp_hcaclock = 0;
    uint64_t timestamp_wallclock = 0;
  };

  absl::StatusOr<BasicSetup> CreateBasicSetup() {
    ASSIGN_OR_RETURN(BasicSetup setup, BatchOpFixture::CreateBasicSetup());
    // Set the supported timestamp types.
    support_completion_timestamp_hcaclock_ =
        verbs_util::CheckExtendedCompletionHasCapability(
            setup.context, IBV_WC_EX_WITH_COMPLETION_TIMESTAMP);
    support_completion_timestamp_wallclock_ =
        verbs_util::CheckExtendedCompletionHasCapability(
            setup.context, IBV_WC_EX_WITH_COMPLETION_TIMESTAMP_WALLCLOCK);
    return setup;
  }

  uint64_t GetWcFlags() {
    uint64_t wc_flags = IBV_WC_EX_WITH_QP_NUM;
    if (support_completion_timestamp_hcaclock_) {
      wc_flags |= IBV_WC_EX_WITH_COMPLETION_TIMESTAMP;
    }
    if (support_completion_timestamp_wallclock_) {
      wc_flags |= IBV_WC_EX_WITH_COMPLETION_TIMESTAMP_WALLCLOCK;
    }
    return wc_flags;
  }

  WcInfo GetWcInfo(ibv_cq_ex* cq) {
    WcInfo wc{.wr_id = cq->wr_id,
              .status = cq->status,
              .qp_num = ibv_wc_read_qp_num(cq)};
    if (support_completion_timestamp_hcaclock_) {
      wc.timestamp_hcaclock = ibv_wc_read_completion_ts(cq);
    }
    if (support_completion_timestamp_wallclock_) {
      wc.timestamp_wallclock = ibv_wc_read_completion_wallclock_ns(cq);
    }
    return wc;
  }

  void WaitForAndVerifyCompletions(ibv_cq_ex* cq, int count) {
    ASSERT_OK(verbs_util::WaitForPollingExtendedCompletion(cq));
    WcInfo wc = GetWcInfo(cq);
    ASSERT_EQ(wc.status, IBV_WC_SUCCESS);
    if (support_completion_timestamp_hcaclock_) {
      EXPECT_GT(wc.timestamp_hcaclock, 0);
    }
    if (support_completion_timestamp_wallclock_) {
      EXPECT_GT(wc.timestamp_wallclock, 0);
    }

    // Maps qp_num to the next wr_id.
    absl::flat_hash_map<uint32_t, uint64_t> expected_wr_id;
    expected_wr_id.insert({wc.qp_num, wc.wr_id + 1});
    absl::flat_hash_map<uint32_t, uint64_t> last_timestamp_hcaclock;
    if (support_completion_timestamp_hcaclock_) {
      last_timestamp_hcaclock.insert({wc.qp_num, wc.timestamp_hcaclock});
    }
    absl::flat_hash_map<uint32_t, uint64_t> last_timestamp_wallclock;
    if (support_completion_timestamp_wallclock_) {
      last_timestamp_wallclock.insert({wc.qp_num, wc.timestamp_wallclock});
    }
    for (int i = 1; i < count; ++i) {
      ASSERT_OK(verbs_util::WaitForNextExtendedCompletion(cq));
      WcInfo wc = GetWcInfo(cq);
      ASSERT_EQ(wc.status, IBV_WC_SUCCESS);
      auto iter = expected_wr_id.find(wc.qp_num);
      if (iter == expected_wr_id.end()) {
        expected_wr_id.insert({wc.qp_num, wc.wr_id + 1});
      } else {
        ASSERT_EQ(wc.wr_id, iter->second++);
      }
      if (support_completion_timestamp_hcaclock_) {
        auto hcaclock_iter = last_timestamp_hcaclock.find(wc.qp_num);
        if (hcaclock_iter != last_timestamp_hcaclock.end()) {
          EXPECT_GE(wc.timestamp_hcaclock, hcaclock_iter->second);
        }
        last_timestamp_hcaclock[wc.qp_num] = wc.timestamp_hcaclock;
      }

      if (support_completion_timestamp_wallclock_) {
        auto wallclock_iter = last_timestamp_wallclock.find(wc.qp_num);
        if (wallclock_iter != last_timestamp_wallclock.end()) {
          EXPECT_GE(wc.timestamp_wallclock, wallclock_iter->second);
        }
        last_timestamp_wallclock[wc.qp_num] = wc.timestamp_wallclock;
      }
    }
    ibv_end_poll(cq);
  }

  // Whether WCs support HCA clock timestamps or not.
  bool support_completion_timestamp_hcaclock_ = false;
  // Whether WCs support wallclock timestamps or not.
  bool support_completion_timestamp_wallclock_ = false;
};

TEST_F(CqExOpTest, BasicPollSendCq) {
  ASSERT_OK_AND_ASSIGN(BasicSetup setup, CreateBasicSetup());
  ibv_cq_init_attr_ex cq_attr = {
      .cqe = static_cast<uint32_t>(Introspection().device_attr().max_cqe),
      .wc_flags = GetWcFlags()};
  ibv_cq_ex* send_cq = ibv_.CreateCqEx(setup.context, cq_attr);
  ibv_cq_ex* recv_cq = ibv_.CreateCqEx(setup.context, cq_attr);
  QpPair qp_pair;
  qp_pair.send_qp = ibv_.CreateQp(setup.pd, ibv_cq_ex_to_cq(send_cq),
                                  ibv_cq_ex_to_cq(recv_cq), IBV_QPT_RC);
  ASSERT_THAT(qp_pair.send_qp, NotNull())
      << "Failed to create send qp - " << errno;
  qp_pair.recv_qp = ibv_.CreateQp(setup.pd, ibv_cq_ex_to_cq(send_cq),
                                  ibv_cq_ex_to_cq(recv_cq), IBV_QPT_RC);
  ASSERT_THAT(qp_pair.recv_qp, NotNull())
      << "Failed to create recv qp - " << errno;
  qp_pair.dst_buffer = setup.dst_memblock.span();
  ASSERT_OK(ibv_.SetUpLoopbackRcQps(qp_pair.send_qp, qp_pair.recv_qp,
                                    setup.port_attr));
  QueueWrite(setup, qp_pair);

  // Wait for completion and verify timestamp.
  ASSERT_OK(verbs_util::WaitForPollingExtendedCompletion(send_cq));
  ASSERT_EQ(send_cq->status, IBV_WC_SUCCESS);
  if (support_completion_timestamp_hcaclock_) {
    EXPECT_GT(ibv_wc_read_completion_ts(send_cq), 0);
  }
  if (support_completion_timestamp_wallclock_) {
    EXPECT_GT(ibv_wc_read_completion_wallclock_ns(send_cq), 0);
  }
  ibv_end_poll(send_cq);
}

TEST_F(CqExOpTest, PollCompletionWithErrorStatus) {
  ASSERT_OK_AND_ASSIGN(BasicSetup setup, CreateBasicSetup());
  ibv_cq_init_attr_ex cq_attr = {
      .cqe = static_cast<uint32_t>(Introspection().device_attr().max_cqe),
      .wc_flags = GetWcFlags()};
  ibv_cq_ex* send_cq = ibv_.CreateCqEx(setup.context, cq_attr);
  ibv_cq_ex* recv_cq = ibv_.CreateCqEx(setup.context, cq_attr);
  QpPair qp_pair;
  qp_pair.send_qp = ibv_.CreateQp(setup.pd, ibv_cq_ex_to_cq(send_cq),
                                  ibv_cq_ex_to_cq(recv_cq), IBV_QPT_RC);
  ASSERT_THAT(qp_pair.send_qp, NotNull())
      << "Failed to create send qp - " << errno;
  qp_pair.recv_qp = ibv_.CreateQp(setup.pd, ibv_cq_ex_to_cq(send_cq),
                                  ibv_cq_ex_to_cq(recv_cq), IBV_QPT_RC);
  ASSERT_THAT(qp_pair.recv_qp, NotNull())
      << "Failed to create recv qp - " << errno;
  qp_pair.dst_buffer = setup.dst_memblock.span();
  ASSERT_OK(ibv_.SetUpLoopbackRcQps(qp_pair.send_qp, qp_pair.recv_qp,
                                    setup.port_attr));

  // Post a write with an invalid rkey to generate a remote access error.
  auto src_buffer = setup.src_memblock.subspan(0, 1);
  ibv_sge sge = verbs_util::CreateSge(src_buffer, setup.src_mr);
  uint32_t invalid_rkey = setup.dst_mr->rkey + 100;
  ibv_send_wr wqe = verbs_util::CreateWriteWr(
      /*wr_id=*/123, &sge,
      /*num_sge=*/1, setup.dst_memblock.data(), invalid_rkey);
  verbs_util::PostSend(qp_pair.send_qp, wqe);

  ASSERT_OK(verbs_util::WaitForPollingExtendedCompletion(send_cq));
  EXPECT_EQ(send_cq->status, IBV_WC_REM_ACCESS_ERR);
  EXPECT_EQ(send_cq->wr_id, 123);
  ibv_end_poll(send_cq);
}

TEST_F(CqExOpTest, BasicPollRecvCq) {
  ASSERT_OK_AND_ASSIGN(BasicSetup setup, CreateBasicSetup());
  ibv_cq_init_attr_ex cq_attr = {
      .cqe = static_cast<uint32_t>(Introspection().device_attr().max_cqe),
      .wc_flags = GetWcFlags()};
  ibv_cq_ex* send_cq = ibv_.CreateCqEx(setup.context, cq_attr);
  ibv_cq_ex* recv_cq = ibv_.CreateCqEx(setup.context, cq_attr);
  QpPair qp_pair;
  qp_pair.send_qp = ibv_.CreateQp(setup.pd, ibv_cq_ex_to_cq(send_cq),
                                  ibv_cq_ex_to_cq(recv_cq), IBV_QPT_RC);
  ASSERT_THAT(qp_pair.send_qp, NotNull())
      << "Failed to create send qp - " << errno;
  qp_pair.recv_qp = ibv_.CreateQp(setup.pd, ibv_cq_ex_to_cq(send_cq),
                                  ibv_cq_ex_to_cq(recv_cq), IBV_QPT_RC);
  ASSERT_THAT(qp_pair.recv_qp, NotNull())
      << "Failed to create recv qp - " << errno;
  qp_pair.dst_buffer = setup.dst_memblock.span();
  ASSERT_OK(ibv_.SetUpLoopbackRcQps(qp_pair.send_qp, qp_pair.recv_qp,
                                    setup.port_attr));
  QueueRecv(setup, qp_pair);
  QueueSend(setup, qp_pair);

  // Wait for completion and verify timestamp.
  ASSERT_OK(verbs_util::WaitForPollingExtendedCompletion(recv_cq));
  ASSERT_EQ(recv_cq->status, IBV_WC_SUCCESS);
  if (support_completion_timestamp_hcaclock_) {
    EXPECT_GT(ibv_wc_read_completion_ts(recv_cq), 0);
  }
  if (support_completion_timestamp_wallclock_) {
    EXPECT_GT(ibv_wc_read_completion_wallclock_ns(recv_cq), 0);
  }
  ibv_end_poll(recv_cq);
}

TEST_F(CqExOpTest, BatchPollSendCq) {
  ASSERT_OK_AND_ASSIGN(BasicSetup setup, CreateBasicSetup());
  static constexpr int kCqSize = 60;
  static constexpr int kQpPairCount = 20;
  static constexpr int kWritesPerQpPair = kCqSize / kQpPairCount;
  ibv_cq_init_attr_ex cq_attr = {
      .cqe = static_cast<uint32_t>(Introspection().device_attr().max_cqe),
      .wc_flags = GetWcFlags()};
  ibv_cq_ex* send_cq = ibv_.CreateCqEx(setup.context, cq_attr);
  ibv_cq_ex* recv_cq = ibv_.CreateCqEx(setup.context, cq_attr);
  ASSERT_OK_AND_ASSIGN(std::vector<QpPair> qp_pairs,
                       CreateTestQpPairs(setup, ibv_cq_ex_to_cq(send_cq),
                                         ibv_cq_ex_to_cq(recv_cq),
                                         kWritesPerQpPair, kQpPairCount));

  for (auto& qp_pair : qp_pairs) {
    for (int i = 0; i < kWritesPerQpPair; ++i) {
      QueueWrite(setup, qp_pair);
    }
  }
  WaitForAndVerifyCompletions(send_cq, kWritesPerQpPair * kQpPairCount);
}

TEST_F(CqExOpTest, BatchPollRecvCq) {
  ASSERT_OK_AND_ASSIGN(BasicSetup setup, CreateBasicSetup());
  static constexpr int kCqSize = 60;
  static constexpr int kQpPairCount = 20;
  static constexpr int kSendsPerQpPair = kCqSize / kQpPairCount;
  ibv_cq_init_attr_ex cq_attr = {
      .cqe = static_cast<uint32_t>(Introspection().device_attr().max_cqe),
      .wc_flags = GetWcFlags()};
  ibv_cq_ex* send_cq = ibv_.CreateCqEx(setup.context, cq_attr);
  ibv_cq_ex* recv_cq = ibv_.CreateCqEx(setup.context, cq_attr);
  ASSERT_OK_AND_ASSIGN(std::vector<QpPair> qp_pairs,
                       CreateTestQpPairs(setup, ibv_cq_ex_to_cq(send_cq),
                                         ibv_cq_ex_to_cq(recv_cq),
                                         kSendsPerQpPair, kQpPairCount));

  for (auto& qp_pair : qp_pairs) {
    for (int i = 0; i < kSendsPerQpPair; ++i) {
      QueueRecv(setup, qp_pair);
    }
  }
  for (auto& qp_pair : qp_pairs) {
    for (int i = 0; i < kSendsPerQpPair; ++i) {
      QueueSend(setup, qp_pair);
    }
  }
  WaitForAndVerifyCompletions(recv_cq, kSendsPerQpPair);
}

class CqExOverflowTest : public CqExOpTest {
 protected:
  // Maximum amount of time for waiting for data to land in destination buffer.
  static constexpr absl::Duration kPollTime = absl::Seconds(10);
  // There is a time discrepancy between the data landing on the remote buffer
  // and the completion being generated in the local queue pair. Waiting a
  // small amount of time after WaitForData() returns before polling the
  // completion queue helps to reduce the race.
  static constexpr absl::Duration kCompletionWaitTime = absl::Seconds(1);

  // Wait for send/write data to land on the remote buffer. The function will
  // block until all bytes on |dst_buffer| is of |expected_value|. Notice there
  // is still a time discrepancy between the data landing on the desination
  // buffer and the completion entry being generated (but not pushed to
  // completion queue). Use to detect the completion of an op whose completion
  // entries is dropped due to CQ overflow.
  void WaitForData(absl::Span<uint8_t> dst_buffer, uint8_t expected_value,
                   absl::Duration poll_timeout = kPollTime) {
    auto read_value = [](uint8_t* target) {
      return reinterpret_cast<volatile std::atomic<uint8_t>*>(target)->load();
    };
    absl::Time stop = absl::Now() + poll_timeout;
    bool completed = false;
    for (absl::Time now = absl::Now(); now < stop; now = absl::Now()) {
      completed = true;
      for (size_t i = 0; i < dst_buffer.size(); ++i) {
        if (read_value(dst_buffer.data() + i) != expected_value) {
          completed = false;
        }
      }
      if (completed == false) {
        absl::SleepFor(absl::Milliseconds(10));
      } else {
        return;
      }
    }
    LOG(FATAL) << "Data failed to land.";  // Crash ok;
  }
};

TEST_F(CqExOverflowTest, SendCqOverflow) {
  if (Introspection().FullCqIdlesQp()) {
    GTEST_SKIP() << "This test assumes CQ overflow overwrites completions.";
  }
  ASSERT_OK_AND_ASSIGN(BasicSetup setup, CreateBasicSetup());
  ibv_cq_init_attr_ex cq_attr = {.cqe = verbs_util::kDefaultMaxWr,
                                 .wc_flags = GetWcFlags()};
  ibv_cq_ex* cq = ibv_.CreateCqEx(setup.context, cq_attr);
  const int total_writes = cq->cqe + 10;
  ASSERT_OK_AND_ASSIGN(
      std::vector<QpPair> qp_pairs,
      CreateTestQpPairs(setup, ibv_cq_ex_to_cq(cq), ibv_cq_ex_to_cq(cq),
                        total_writes, /*count=*/1));
  for (int i = 0; i < total_writes; ++i) {
    QueueWrite(setup, qp_pairs[0]);
  }
  WaitForData(setup.dst_memblock.subspan(0, total_writes), kSrcContent);
  absl::SleepFor(kCompletionWaitTime);
  WaitForAndVerifyCompletions(cq, cq->cqe);
  verbs_util::ExpectNoExtendedCompletion(cq, absl::Seconds(1));
}

TEST_F(CqExOverflowTest, RecvCqOverflow) {
  if (Introspection().FullCqIdlesQp()) {
    GTEST_SKIP() << "This test assumes CQ overflow overwrites completions.";
  }
  ASSERT_OK_AND_ASSIGN(BasicSetup setup, CreateBasicSetup());
  ibv_cq_init_attr_ex cq_attr = {.cqe = verbs_util::kDefaultMaxWr,
                                 .wc_flags = GetWcFlags()};
  ibv_cq_ex* send_cq = ibv_.CreateCqEx(setup.context, cq_attr);
  ibv_cq_ex* recv_cq = ibv_.CreateCqEx(setup.context, cq_attr);
  const int total_sends = recv_cq->cqe + 10;
  ASSERT_OK_AND_ASSIGN(
      std::vector<QpPair> qp_pairs,
      CreateTestQpPairs(setup, ibv_cq_ex_to_cq(send_cq),
                        ibv_cq_ex_to_cq(recv_cq), total_sends, /*count=*/1));
  for (int i = 0; i < total_sends; ++i) {
    QueueRecv(setup, qp_pairs[0]);
  }
  for (int i = 0; i < total_sends; ++i) {
    QueueSend(setup, qp_pairs[0]);
  }
  WaitForData(setup.dst_memblock.subspan(0, total_sends), kSrcContent);
  absl::SleepFor(kCompletionWaitTime);
  WaitForAndVerifyCompletions(recv_cq, recv_cq->cqe);
  verbs_util::ExpectNoExtendedCompletion(recv_cq, absl::Seconds(1));
}

// Verifies the opcode, wc_flags, immediate data and invalidated rkey that the
// extended CQ polling API (ibv_start_poll() and friends) reports for receive
// completions. They must match what ibv_poll_cq() reports for the same
// operations (see the equivalent LoopbackRcQpTest cases in rc_test.cc).
class CqExRecvCompletionTest : public CqExOpTest {
 protected:
  static constexpr uint32_t kMessageSize = 64;
  static constexpr uint32_t kImmData = 0xBADDCAFE;
  static constexpr uint64_t kRecvWcFlags =
      IBV_WC_EX_WITH_BYTE_LEN | IBV_WC_EX_WITH_IMM | IBV_WC_EX_WITH_QP_NUM;

  struct ExtendedCqQpPair {
    ibv_cq_ex* send_cq;
    ibv_cq_ex* recv_cq;
    ibv_cq* other_cq;
    ibv_qp* requester;
    ibv_qp* responder;
  };

  // Fields read from a single completion on an extended CQ.
  struct ExtendedWc {
    ibv_wc_status status;
    uint64_t wr_id;
    ibv_wc_opcode opcode;
    unsigned int wc_flags;
    uint32_t byte_len;
    uint32_t qp_num;
    uint32_t imm_data = 0;
    uint32_t invalidated_rkey = 0;
  };

  bool SupportsRecvWcFlags(ibv_context* context) {
    return verbs_util::CheckExtendedCompletionHasCapability(context,
                                                            kRecvWcFlags);
  }

  absl::StatusOr<ExtendedCqQpPair> CreateExtendedCqQpPair(BasicSetup& setup) {
    ExtendedCqQpPair pair;
    ibv_cq_init_attr_ex cq_attr = {.cqe = verbs_util::kDefaultMaxWr,
                                   .wc_flags = GetWcFlags() | kRecvWcFlags};
    pair.send_cq = ibv_.CreateCqEx(setup.context, cq_attr);
    pair.recv_cq = ibv_.CreateCqEx(setup.context, cq_attr);
    pair.other_cq = ibv_.CreateCq(setup.context);
    if (!pair.send_cq || !pair.recv_cq || !pair.other_cq) {
      return absl::InternalError("Failed to create CQs.");
    }
    pair.requester = ibv_.CreateQp(setup.pd, ibv_cq_ex_to_cq(pair.send_cq),
                                   pair.other_cq, IBV_QPT_RC);
    pair.responder = ibv_.CreateQp(setup.pd, pair.other_cq,
                                   ibv_cq_ex_to_cq(pair.recv_cq), IBV_QPT_RC);
    if (!pair.requester || !pair.responder) {
      return absl::InternalError("Failed to create QPs.");
    }
    RETURN_IF_ERROR(ibv_.SetUpLoopbackRcQps(pair.requester, pair.responder,
                                            setup.port_attr));
    return pair;
  }

  void PostResponderRecv(BasicSetup& setup, ExtendedCqQpPair& pair) {
    ibv_sge sge = verbs_util::CreateSge(
        setup.dst_memblock.subspan(0, kMessageSize), setup.dst_mr);
    ibv_recv_wr recv =
        verbs_util::CreateRecvWr(/*wr_id=*/0, &sge, /*num_sge=*/1);
    verbs_util::PostRecv(pair.responder, recv);
  }

  ibv_sge CreateRequesterSge(BasicSetup& setup) {
    return verbs_util::CreateSge(setup.src_memblock.subspan(0, kMessageSize),
                                 setup.src_mr);
  }

  // Polls one completion with the extended CQ API and ends the poll session.
  absl::StatusOr<ExtendedWc> PollExtendedWc(ibv_cq_ex* cq) {
    RETURN_IF_ERROR(verbs_util::WaitForPollingExtendedCompletion(cq));
    ExtendedWc wc{.status = cq->status,
                  .wr_id = cq->wr_id,
                  .opcode = ibv_wc_read_opcode(cq),
                  .wc_flags = ibv_wc_read_wc_flags(cq),
                  .byte_len = ibv_wc_read_byte_len(cq),
                  .qp_num = ibv_wc_read_qp_num(cq)};
    if (wc.wc_flags & IBV_WC_WITH_IMM) {
      wc.imm_data = ibv_wc_read_imm_data(cq);
    }
    if (wc.wc_flags & IBV_WC_WITH_INV) {
      wc.invalidated_rkey = ibv_wc_read_invalidated_rkey(cq);
    }
    ibv_end_poll(cq);
    return wc;
  }

  void VerifyRequesterWc(ExtendedCqQpPair& pair, ibv_wc_opcode opcode) {
    ASSERT_OK_AND_ASSIGN(ExtendedWc wc, PollExtendedWc(pair.send_cq));
    EXPECT_EQ(wc.status, IBV_WC_SUCCESS);
    EXPECT_EQ(wc.opcode, opcode);
    EXPECT_EQ(wc.qp_num, pair.requester->qp_num);
    EXPECT_EQ(wc.wr_id, 1);
  }
};

TEST_F(CqExRecvCompletionTest, Send) {
  ASSERT_OK_AND_ASSIGN(BasicSetup setup, CreateBasicSetup());
  if (!SupportsRecvWcFlags(setup.context)) {
    GTEST_SKIP() << "Extended CQs do not support byte_len/imm_data/qp_num.";
  }
  ASSERT_OK_AND_ASSIGN(ExtendedCqQpPair pair, CreateExtendedCqQpPair(setup));
  PostResponderRecv(setup, pair);
  ibv_sge sge = CreateRequesterSge(setup);
  ibv_send_wr send = verbs_util::CreateSendWr(/*wr_id=*/1, &sge, /*num_sge=*/1);
  verbs_util::PostSend(pair.requester, send);

  ASSERT_NO_FATAL_FAILURE(VerifyRequesterWc(pair, IBV_WC_SEND));
  ASSERT_OK_AND_ASSIGN(ExtendedWc wc, PollExtendedWc(pair.recv_cq));
  EXPECT_EQ(wc.status, IBV_WC_SUCCESS);
  EXPECT_EQ(wc.opcode, IBV_WC_RECV);
  EXPECT_EQ(wc.qp_num, pair.responder->qp_num);
  EXPECT_EQ(wc.wr_id, 0);
  EXPECT_EQ(wc.byte_len, kMessageSize);
  EXPECT_EQ(wc.wc_flags & IBV_WC_WITH_IMM, 0u);
  EXPECT_EQ(wc.wc_flags & IBV_WC_WITH_INV, 0u);
}

TEST_F(CqExRecvCompletionTest, SendWithImm) {
  ASSERT_OK_AND_ASSIGN(BasicSetup setup, CreateBasicSetup());
  if (!SupportsRecvWcFlags(setup.context)) {
    GTEST_SKIP() << "Extended CQs do not support byte_len/imm_data/qp_num.";
  }
  ASSERT_OK_AND_ASSIGN(ExtendedCqQpPair pair, CreateExtendedCqQpPair(setup));
  PostResponderRecv(setup, pair);
  ibv_sge sge = CreateRequesterSge(setup);
  ibv_send_wr send = verbs_util::CreateSendWr(/*wr_id=*/1, &sge, /*num_sge=*/1);
  send.opcode = IBV_WR_SEND_WITH_IMM;
  // Like rc_test.cc, assume both sides have the same endianness.
  send.imm_data = kImmData;
  verbs_util::PostSend(pair.requester, send);

  ASSERT_NO_FATAL_FAILURE(VerifyRequesterWc(pair, IBV_WC_SEND));
  ASSERT_OK_AND_ASSIGN(ExtendedWc wc, PollExtendedWc(pair.recv_cq));
  EXPECT_EQ(wc.status, IBV_WC_SUCCESS);
  EXPECT_EQ(wc.opcode, IBV_WC_RECV);
  EXPECT_EQ(wc.qp_num, pair.responder->qp_num);
  EXPECT_EQ(wc.wr_id, 0);
  EXPECT_EQ(wc.byte_len, kMessageSize);
  EXPECT_NE(wc.wc_flags & IBV_WC_WITH_IMM, 0u);
  EXPECT_EQ(wc.wc_flags & IBV_WC_WITH_INV, 0u);
  EXPECT_EQ(wc.imm_data, kImmData);
}

TEST_F(CqExRecvCompletionTest, RdmaWriteWithImm) {
  ASSERT_OK_AND_ASSIGN(BasicSetup setup, CreateBasicSetup());
  if (!SupportsRecvWcFlags(setup.context)) {
    GTEST_SKIP() << "Extended CQs do not support byte_len/imm_data/qp_num.";
  }
  ASSERT_OK_AND_ASSIGN(ExtendedCqQpPair pair, CreateExtendedCqQpPair(setup));
  // WRITE_WITH_IMM consumes a receive WQE but does not touch its buffer.
  PostResponderRecv(setup, pair);
  ibv_sge sge = CreateRequesterSge(setup);
  ibv_send_wr write = verbs_util::CreateWriteWithImmWr(
      /*wr_id=*/1, &sge, /*num_sge=*/1, setup.dst_memblock.data(),
      setup.dst_mr->rkey, kImmData);
  verbs_util::PostSend(pair.requester, write);

  ASSERT_NO_FATAL_FAILURE(VerifyRequesterWc(pair, IBV_WC_RDMA_WRITE));
  ASSERT_OK_AND_ASSIGN(ExtendedWc wc, PollExtendedWc(pair.recv_cq));
  EXPECT_EQ(wc.status, IBV_WC_SUCCESS);
  EXPECT_EQ(wc.opcode, IBV_WC_RECV_RDMA_WITH_IMM);
  EXPECT_EQ(wc.qp_num, pair.responder->qp_num);
  EXPECT_EQ(wc.wr_id, 0);
  EXPECT_EQ(wc.byte_len, kMessageSize);
  EXPECT_NE(wc.wc_flags & IBV_WC_WITH_IMM, 0u);
  EXPECT_EQ(wc.wc_flags & IBV_WC_WITH_INV, 0u);
  EXPECT_EQ(wc.imm_data, kImmData);
}

TEST_F(CqExRecvCompletionTest, SendWithInvalidate) {
  if (!Introspection().SupportsType2()) {
    GTEST_SKIP() << "Needs type 2 MW and SendWithInvalidate.";
  }
  ASSERT_OK_AND_ASSIGN(BasicSetup setup, CreateBasicSetup());
  if (!SupportsRecvWcFlags(setup.context)) {
    GTEST_SKIP() << "Extended CQs do not support byte_len/imm_data/qp_num.";
  }
  ASSERT_OK_AND_ASSIGN(ExtendedCqQpPair pair, CreateExtendedCqQpPair(setup));
  // Bind a type 2 MW on the responder for the requester to invalidate.
  static constexpr uint32_t kMwRkey = 0xBA;
  ibv_mw* mw = ibv_.AllocMw(setup.pd, IBV_MW_TYPE_2);
  ASSERT_THAT(mw, NotNull());
  ASSERT_THAT(
      verbs_util::ExecuteType2MwBind(
          pair.responder, mw, setup.dst_memblock.subspan(0, kMessageSize),
          kMwRkey, setup.dst_mr),
      IsOkAndHolds(IBV_WC_SUCCESS));

  PostResponderRecv(setup, pair);
  ibv_sge sge = CreateRequesterSge(setup);
  ibv_send_wr send = verbs_util::CreateSendWr(/*wr_id=*/1, &sge, /*num_sge=*/1);
  send.opcode = IBV_WR_SEND_WITH_INV;
  send.invalidate_rkey = mw->rkey;
  verbs_util::PostSend(pair.requester, send);

  ASSERT_NO_FATAL_FAILURE(VerifyRequesterWc(pair, IBV_WC_SEND));
  ASSERT_OK_AND_ASSIGN(ExtendedWc wc, PollExtendedWc(pair.recv_cq));
  EXPECT_EQ(wc.status, IBV_WC_SUCCESS);
  EXPECT_EQ(wc.opcode, IBV_WC_RECV);
  EXPECT_EQ(wc.qp_num, pair.responder->qp_num);
  EXPECT_EQ(wc.wr_id, 0);
  EXPECT_EQ(wc.byte_len, kMessageSize);
  EXPECT_EQ(wc.wc_flags & IBV_WC_WITH_IMM, 0u);
  EXPECT_NE(wc.wc_flags & IBV_WC_WITH_INV, 0u);
  EXPECT_EQ(wc.invalidated_rkey, mw->rkey);
}

}  // namespace rdma_unit_test

/*
 * Copyright (c) Meta Platforms, Inc. and its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "axiom/runner/Runner.h"
#include <folly/CancellationToken.h>
#include <folly/OperationCancelled.h>
#include <folly/coro/AsyncGenerator.h>
#include <folly/coro/Baton.h>
#include <folly/coro/Cleanup.h>
#include <folly/coro/Collect.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/Task.h>
#include <folly/coro/WithCancellation.h>
#include "velox/common/base/tests/GTestUtils.h"

namespace facebook::axiom::runner {
namespace {

// A Runner whose result stream raises an implementation-specific error when
// its execution token is cancelled.
class BlockingRunner : public Runner {
 public:
  BlockingRunner() = default;

  explicit BlockingRunner(folly::coro::Baton& pending) : pending_{&pending} {}

  folly::coro::AsyncGenerator<velox::RowVectorPtr> executeImpl() override {
    state_ = State::kRunning;
    const auto token = co_await folly::coro::co_current_cancellation_token;
    folly::coro::Baton baton;
    folly::CancellationCallback unblock{token, [&baton] { baton.post(); }};
    if (pending_) {
      pending_->post();
    }
    co_await baton;
    state_ = State::kCancelled;
    VELOX_FAIL("injected cancellation error");
  }

  folly::coro::Task<void> co_cleanupImpl() override {
    co_return;
  }

  // Only execute() and co_cleanupImpl() are exercised by drain(); the rest of
  // the Runner interface is required but unused here.
  std::vector<velox::exec::TaskStats> stats() const override {
    VELOX_UNREACHABLE();
  }

  const std::vector<velox::core::Stage>& stages() const override {
    VELOX_UNREACHABLE();
  }

  State state() const override {
    return state_;
  }

  ObservedValues observedValues() const override {
    VELOX_UNREACHABLE();
  }

 private:
  // Signals when the result pull starts waiting for cancellation.
  folly::coro::Baton* pending_{nullptr};
  // Tracks execution while the result pull waits for cancellation.
  std::atomic<State> state_{State::kInitialized};
};

// Holds a terminal runner state until a test releases the result pull.
class ControlledTerminalRunner : public Runner {
 public:
  enum class Result { kFinished, kError };

  explicit ControlledTerminalRunner(Result result) : result_{result} {}

  folly::coro::AsyncGenerator<velox::RowVectorPtr> executeImpl() override {
    state_ = State::kRunning;
    const auto token = co_await folly::coro::co_current_cancellation_token;
    folly::coro::Baton cancelled;
    folly::CancellationCallback cancellation{
        token, [&cancelled] { cancelled.post(); }};
    switch (result_) {
      case Result::kFinished:
        state_ = State::kFinished;
        break;
      case Result::kError:
        state_ = State::kError;
        break;
    }
    co_await cancelled;
    if (result_ == Result::kError) {
      VELOX_FAIL("injected execution error");
    }
  }

  folly::coro::Task<void> co_cleanupImpl() override {
    co_return;
  }

  std::vector<velox::exec::TaskStats> stats() const override {
    VELOX_UNREACHABLE();
  }

  const std::vector<velox::core::Stage>& stages() const override {
    VELOX_UNREACHABLE();
  }

  State state() const override {
    return state_;
  }

  ObservedValues observedValues() const override {
    VELOX_UNREACHABLE();
  }

 private:
  // Selects the terminal outcome produced by executeImpl().
  const Result result_;
  // Exposes the terminal transition through Runner::state().
  std::atomic<State> state_{State::kInitialized};
};

// The runner's terminal state decides the outcome when a deadline races with
// completion or an execution error.
CO_TEST(RunnerTest, deadlineRace) {
  struct TestCase {
    std::string_view name;
    ControlledTerminalRunner::Result result;
  };
  const TestCase testCases[] = {
      {"finished", ControlledTerminalRunner::Result::kFinished},
      {"error", ControlledTerminalRunner::Result::kError},
  };

  for (const auto& testCase : testCases) {
    SCOPED_TRACE(testCase.name);
    ControlledTerminalRunner runner{testCase.result};
    auto generator = runner.execute(/*timeoutMicros=*/10'000);

    auto pullResult = co_await folly::coro::co_awaitTry(
        folly::coro::co_invoke([&]() -> folly::coro::Task<void> {
          while (co_await generator.next()) {
          }
        }));

    co_await std::move(generator).cleanup();

    switch (testCase.result) {
      case ControlledTerminalRunner::Result::kFinished:
        EXPECT_TRUE(pullResult.hasValue());
        break;
      case ControlledTerminalRunner::Result::kError: {
        auto* error =
            pullResult.tryGetExceptionObject<velox::VeloxRuntimeError>();
        CO_ASSERT_NE(error, nullptr);
        EXPECT_EQ(error->message(), "injected execution error");
        break;
      }
    }
  }
}

// Caller cancellation has one public exception type across Runner
// implementations.
CO_TEST(RunnerTest, cancellationContract) {
  folly::coro::Baton pending;
  BlockingRunner runner{pending};
  auto generator = runner.execute();
  folly::CancellationSource cancellation;

  auto [pullResult, cancellationResult] = co_await folly::coro::collectAllTry(
      folly::coro::co_withCancellation(
          cancellation.getToken(),
          folly::coro::co_invoke([&]() -> folly::coro::Task<void> {
            while (co_await generator.next()) {
            }
          })),
      [&]() -> folly::coro::Task<void> {
        co_await pending;
        cancellation.requestCancellation();
      }());

  co_await folly::coro::co_cleanup(std::move(generator));

  CO_ASSERT_TRUE(cancellationResult.hasValue());
  EXPECT_NE(
      pullResult.tryGetExceptionObject<folly::OperationCancelled>(), nullptr);
}

// drain(..., timeoutMicros) fails with a user error when execution overruns the
// cooperative deadline. BlockingRunner blocks until the deadline cancels it, so
// the timeout is the sole exit and the test is deterministic regardless of
// platform or query speed.
TEST(RunnerTest, drainTimeout) {
  BlockingRunner runner;
  VELOX_ASSERT_THROW(
      runner.drain([](velox::RowVectorPtr) {}, /*timeoutMicros=*/1'000),
      "exceeded maximum time limit");
}

} // namespace
} // namespace facebook::axiom::runner

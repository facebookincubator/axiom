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

#include "axiom/optimizer/tests/PlanMatcher.h"
#include <gtest/gtest.h>
#include <unordered_set>
#include "axiom/logical_plan/IExprRewriter.h"
#include "axiom/optimizer/MultiFragmentPlan.h"
#include "axiom/optimizer/tests/ExprMatcher.h"
#include "velox/connectors/hive/TableHandle.h"
#include "velox/core/FixedPointPlanNodes.h"
#include "velox/duckdb/conversion/DuckParser.h"
#include "velox/exec/HashPartitionFunction.h"
#include "velox/exec/tests/utils/QueryAssertions.h"
#include "velox/parse/Expressions.h"
#include "velox/parse/ExpressionsParser.h"

namespace facebook::velox::core {
namespace {

#define AXIOM_TEST_RETURN_IF_FAILURE           \
  if (::testing::Test::HasNonfatalFailure()) { \
    return MatchResult::failure();             \
  }

#define AXIOM_TEST_RETURN_IF_FAILURE_VOID      \
  if (::testing::Test::HasNonfatalFailure()) { \
    return;                                    \
  }

#define AXIOM_TEST_RETURN_FALSE_IF_FAILURE     \
  if (::testing::Test::HasNonfatalFailure()) { \
    return false;                              \
  }

#define AXIOM_TEST_RETURN                      \
  if (::testing::Test::HasNonfatalFailure()) { \
    return MatchResult::failure();             \
  } else {                                     \
    return MatchResult::success();             \
  }

template <typename T = PlanNode>
class PlanMatcherImpl : public PlanMatcher {
 public:
  explicit PlanMatcherImpl(parse::ParseOptions options = {})
      : PlanMatcher(std::move(options)) {}

  explicit PlanMatcherImpl(
      const std::shared_ptr<PlanMatcher>& sourceMatcher,
      parse::ParseOptions options = {})
      : PlanMatcher(std::move(options)), sourceMatchers_{{sourceMatcher}} {}

  explicit PlanMatcherImpl(
      const std::vector<std::shared_ptr<PlanMatcher>>& sourceMatchers,
      parse::ParseOptions options = {})
      : PlanMatcher(std::move(options)), sourceMatchers_{sourceMatchers} {}

  MatchResult match(
      const PlanNodePtr& plan,
      const std::unordered_map<std::string, std::string>& symbols,
      const DistributedMatchContext* context) const override {
    const auto* specificNode = plan->as<T>();
    EXPECT_TRUE(specificNode != nullptr)
        << "Expected " << folly::demangle(typeid(T).name()) << ", but got "
        << plan->toString(false, false);
    AXIOM_TEST_RETURN_IF_FAILURE

    EXPECT_EQ(plan->sources().size(), sourceMatchers_.size());
    AXIOM_TEST_RETURN_IF_FAILURE

    std::unordered_map<std::string, std::string> newSymbols;
    std::unordered_set<std::string> ambiguousSymbols;

    for (auto i = 0; i < sourceMatchers_.size(); ++i) {
      auto result =
          sourceMatchers_[i]->match(plan->sources()[i], symbols, context);
      if (!result.match) {
        return MatchResult::failure();
      }

      // Combine symbols from all sources. An alias the sources map to
      // different names is ambiguous.
      for (const auto& [alias, actualName] : result.symbols) {
        auto it = newSymbols.find(alias);
        if (it == newSymbols.end()) {
          newSymbols[alias] = actualName;
        } else if (it->second != actualName) {
          ambiguousSymbols.insert(alias);
        }
      }
    }

    // Remove ambiguous symbols.
    for (const auto& alias : ambiguousSymbols) {
      newSymbols.erase(alias);
    }

    auto result = matchDetails(*specificNode, newSymbols);
    if (!result.match) {
      return result;
    }

    if (onMatch_) {
      onMatch_(plan);
      AXIOM_TEST_RETURN_IF_FAILURE
    }

    if (aliases_.empty()) {
      return result;
    }

    const auto& names = plan->outputType()->names();
    VELOX_USER_CHECK_LE(aliases_.size(), names.size());
    auto resultSymbols = result.symbols;
    for (size_t i = 0; i < aliases_.size(); ++i) {
      if (aliases_[i].has_value()) {
        resultSymbols[*aliases_[i]] = names[i];
      }
    }
    return MatchResult::success(std::move(resultSymbols));
  }

  int32_t shuffleBoundaryCount() const override {
    int32_t count = 0;
    for (const auto& sourceMatcher : sourceMatchers_) {
      count += sourceMatcher->shuffleBoundaryCount();
    }
    return count;
  }

 protected:
  virtual MatchResult matchDetails(
      const T& plan,
      const std::unordered_map<std::string, std::string>& symbols) const {
    return MatchResult::success(symbols);
  }

  const std::vector<std::shared_ptr<PlanMatcher>> sourceMatchers_;
};

// Returns the plan name 'symbols' maps 'name' to, or 'name' when unmapped.
std::string resolveSymbol(
    const std::string& name,
    const std::unordered_map<std::string, std::string>& symbols) {
  const auto it = symbols.find(name);
  return it != symbols.end() ? it->second : name;
}

// The symbol key under which a fixed point binds 'alias', an alias its
// initial-state matcher gives an output column, to the state column at the
// same position. Only reads of the state resolve state columns through these
// keys, so the aliases do not leak into other matchers.
std::string stateColumnKey(const std::string& alias) {
  return "$state_column." + alias;
}

// Parses a state column a read takes, `"label"` or `"label AS l"`, into the
// column's name and the alias of the output column, which is the column's name
// when not given.
std::pair<std::string, std::string> parseStateColumn(
    const std::string& column) {
  const auto parsed = parse::DuckSqlExpressionsParser().parseExpr(column);
  const auto* field = core::FieldAccessExpr::tryAsRootColumn(parsed);
  VELOX_USER_CHECK_NOT_NULL(
      field, "State column must be a plain column reference: {}", column);
  return {field->name(), field->alias().value_or(field->name())};
}

// Parses `"a = b"` into a pair of column names `(a, b)`. Requires
// both sides to be plain column references.
std::pair<std::string, std::string> parseEqualityColumnPair(
    const std::string& equality) {
  const auto parsed = parse::DuckSqlExpressionsParser().parseExpr(equality);
  const auto* call = dynamic_cast<const core::CallExpr*>(parsed.get());
  VELOX_USER_CHECK_NOT_NULL(
      call, "Expected equality expression of the form `a = b`: {}", equality);
  VELOX_USER_CHECK_EQ(
      call->name(),
      "eq",
      "Expected equality expression of the form `a = b`: {}",
      equality);
  VELOX_USER_CHECK_EQ(
      call->inputs().size(),
      2,
      "Expected equality expression of the form `a = b`: {}",
      equality);
  const auto* lhs = core::FieldAccessExpr::tryAsRootColumn(call->inputs()[0]);
  const auto* rhs = core::FieldAccessExpr::tryAsRootColumn(call->inputs()[1]);
  VELOX_USER_CHECK_NOT_NULL(
      lhs, "Left side must be a plain column reference: {}", equality);
  VELOX_USER_CHECK_NOT_NULL(
      rhs, "Right side must be a plain column reference: {}", equality);
  return {lhs->name(), rhs->name()};
}

class TableScanMatcher : public PlanMatcherImpl<TableScanNode> {
 public:
  explicit TableScanMatcher() : PlanMatcherImpl<TableScanNode>() {}

  explicit TableScanMatcher(
      const std::string& tableName,
      const RowTypePtr& columns = nullptr)
      : PlanMatcherImpl<TableScanNode>(),
        tableName_{tableName},
        columns_{columns} {}

  MatchResult matchDetails(
      const TableScanNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    if (tableName_.has_value()) {
      EXPECT_EQ(plan.tableHandle()->name(), tableName_.value());
    }

    if (columns_ != nullptr) {
      const auto& outputType = plan.outputType();
      const auto numColumns = outputType->size();

      EXPECT_EQ(numColumns, columns_->size());
      AXIOM_TEST_RETURN_IF_FAILURE

      for (auto i = 0; i < numColumns; ++i) {
        auto name = plan.assignments().at(outputType->nameOf(i))->name();

        EXPECT_EQ(name, columns_->nameOf(i));
        EXPECT_EQ(
            outputType->childAt(i)->toString(),
            columns_->childAt(i)->toString());
      }
    }

    AXIOM_TEST_RETURN
  }

 private:
  const std::optional<std::string> tableName_;
  const RowTypePtr columns_;
};

class HiveScanMatcher : public PlanMatcherImpl<TableScanNode> {
 public:
  HiveScanMatcher(
      const std::string& tableName,
      common::SubfieldFilters subfieldFilters,
      const std::string& remainingFilter,
      std::optional<double> sampleRate)
      : PlanMatcherImpl<TableScanNode>(),
        tableName_{tableName},
        subfieldFilters_{std::move(subfieldFilters)},
        remainingFilter_{remainingFilter},
        sampleRate_{sampleRate} {}

  MatchResult matchDetails(
      const TableScanNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(
        fmt::format("HiveScanMatcher: {}", plan.toString(true, false)));

    const auto* hiveTableHandle =
        plan.tableHandle()->as<connector::hive::HiveTableHandle>();
    EXPECT_TRUE(hiveTableHandle != nullptr);
    AXIOM_TEST_RETURN_IF_FAILURE

    EXPECT_EQ(hiveTableHandle->name(), tableName_);
    AXIOM_TEST_RETURN_IF_FAILURE

    const auto& filters = hiveTableHandle->subfieldFilters();
    EXPECT_EQ(filters.size(), subfieldFilters_.size());
    AXIOM_TEST_RETURN_IF_FAILURE

    for (const auto& [name, filter] : filters) {
      EXPECT_TRUE(subfieldFilters_.contains(name))
          << "Expected filter on " << name;
      AXIOM_TEST_RETURN_IF_FAILURE

      const auto& expected = subfieldFilters_.at(name);

      EXPECT_TRUE(filter->testingEquals(*expected))
          << "Expected filter on " << name << ": " << expected->toString()
          << ", but got " << filter->toString();
      AXIOM_TEST_RETURN_IF_FAILURE
    }

    const auto& remainingFilter = hiveTableHandle->remainingFilter();
    if (remainingFilter == nullptr) {
      EXPECT_TRUE(remainingFilter_.empty())
          << "Expected remaining filter: " << remainingFilter_;
    } else if (remainingFilter_.empty()) {
      EXPECT_TRUE(remainingFilter == nullptr)
          << "Expected no remaining filter, but got "
          << remainingFilter->toString();
    } else {
      auto expected = parseExpr(remainingFilter_);
      EXPECT_EQ(remainingFilter->toString(), expected->toString());
    }

    // Hive's `sampleRate == 1.0` means no sampling — the default the
    // matcher asserts when the caller didn't opt in.
    EXPECT_EQ(hiveTableHandle->sampleRate(), sampleRate_.value_or(1.0));

    AXIOM_TEST_RETURN
  }

 private:
  const std::string tableName_;
  const common::SubfieldFilters subfieldFilters_;
  const std::string remainingFilter_;
  const std::optional<double> sampleRate_;
};

class ValuesMatcher : public PlanMatcherImpl<ValuesNode> {
 public:
  explicit ValuesMatcher(const RowTypePtr& outputType = nullptr)
      : PlanMatcherImpl<ValuesNode>(), outputType_(outputType) {}

  MatchResult matchDetails(
      const ValuesNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    if (outputType_) {
      EXPECT_TRUE(outputType_->equivalent(*plan.outputType()))
          << "Expected equal output types on ValuesNode, but got '"
          << outputType_->toString() << "' and '"
          << plan.outputType()->toString() << "'.";
    }

    AXIOM_TEST_RETURN
  }

 private:
  const RowTypePtr outputType_;
};

class StateSourceMatcher : public PlanMatcherImpl<StateSourceNode> {
 public:
  // 'stateColumns' are the state columns the read takes, each a state column
  // name or an alias the enclosing FixedPointMatch binds to one, or nullopt to
  // accept any. 'aliases' are the aliases of the output columns, aligned with
  // 'stateColumns'.
  StateSourceMatcher(
      std::string stateName,
      bool delta,
      std::optional<std::vector<std::string>> stateColumns,
      std::vector<std::string> aliases)
      : PlanMatcherImpl<StateSourceNode>{},
        stateName_{std::move(stateName)},
        delta_{delta},
        stateColumns_{std::move(stateColumns)},
        aliases_{std::move(aliases)} {}

  // The enclosing FixedPointMatch binds the state alias and the aliases of the
  // state's columns in 'symbols', which reach a leaf only here: matchDetails
  // sees the symbols of the node's sources.
  MatchResult match(
      const PlanNodePtr& plan,
      const std::unordered_map<std::string, std::string>& symbols,
      const DistributedMatchContext* context) const override {
    if (const auto* source = plan->as<StateSourceNode>()) {
      SCOPED_TRACE(source->toString(true, false));
      EXPECT_EQ(source->stateName(), resolveSymbol(stateName_, symbols));
      if (stateColumns_.has_value()) {
        std::vector<std::string> expected;
        expected.reserve(stateColumns_->size());
        for (const auto& column : *stateColumns_) {
          const auto it = symbols.find(stateColumnKey(column));
          expected.push_back(it == symbols.end() ? column : it->second);
        }
        EXPECT_EQ(source->stateColumns(), expected);
      }
      AXIOM_TEST_RETURN_IF_FAILURE
    }
    return PlanMatcherImpl<StateSourceNode>::match(plan, symbols, context);
  }

  MatchResult matchDetails(
      const StateSourceNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));
    EXPECT_EQ(plan.delta(), delta_);
    AXIOM_TEST_RETURN_IF_FAILURE
    auto newSymbols = symbols;
    for (size_t i = 0; i < aliases_.size(); ++i) {
      newSymbols[aliases_[i]] = plan.outputType()->nameOf(i);
    }
    return MatchResult::success(std::move(newSymbols));
  }

 private:
  const std::string stateName_;
  const bool delta_;
  const std::optional<std::vector<std::string>> stateColumns_;
  const std::vector<std::string> aliases_;
};

class StateHashJoinMatcher : public PlanMatcherImpl<StateHashJoinNode> {
 public:
  StateHashJoinMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      const std::vector<std::string>& probeKeys)
      : PlanMatcherImpl<StateHashJoinNode>({matcher}), probeKeys_{probeKeys} {}

  MatchResult matchDetails(
      const StateHashJoinNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));
    EXPECT_EQ(plan.probeKeys().size(), probeKeys_.size());
    AXIOM_TEST_RETURN_IF_FAILURE
    for (size_t i = 0; i < probeKeys_.size(); ++i) {
      EXPECT_EQ(plan.probeKeys()[i], resolveSymbol(probeKeys_[i], symbols));
    }
    AXIOM_TEST_RETURN_IF_FAILURE
    return MatchResult::success(symbols);
  }

 private:
  const std::vector<std::string> probeKeys_;
};

class FixedPointMatcher : public PlanMatcherImpl<FixedPointNode> {
 public:
  FixedPointMatcher() = default;

  explicit FixedPointMatcher(FixedPointMatch match)
      : PlanMatcherImpl<FixedPointNode>{}, match_{std::move(match)} {}

  // Initial plans run in this fixed point's fragment and may read other
  // fragments through Exchanges, so they match with the distributed context.
  MatchResult match(
      const PlanNodePtr& plan,
      const std::unordered_map<std::string, std::string>& symbols,
      const DistributedMatchContext* context) const override {
    auto result =
        PlanMatcherImpl<FixedPointNode>::match(plan, symbols, context);
    if (!result.match || !match_.has_value()) {
      return result;
    }
    const auto& fixedPoint = *plan->as<FixedPointNode>();
    SCOPED_TRACE(fixedPoint.toString(true, false));
    const auto stateSymbols = stateSymbolsOf(fixedPoint, symbols);
    auto loopSymbols = stateSymbols;
    if (!matchDeclarations(fixedPoint, stateSymbols, context, loopSymbols) ||
        !matchLoop(fixedPoint, loopSymbols)) {
      return MatchResult::failure();
    }
    return result;
  }

  int32_t shuffleBoundaryCount() const override {
    if (!match_.has_value()) {
      return 0;
    }
    int32_t count = 0;
    for (const auto& state : match_->states()) {
      if (state.initialPlan != nullptr) {
        count += state.initialPlan->shuffleBoundaryCount();
      }
    }
    for (const auto& initialPlan : match_->hashTableStates()) {
      count += initialPlan->shuffleBoundaryCount();
    }
    for (const auto& [_, initialPlan] : match_->vectorStates()) {
      count += initialPlan->shuffleBoundaryCount();
    }
    return count;
  }

  MatchResult matchDetails(
      const FixedPointNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));
    if (!match_.has_value()) {
      return MatchResult::success(symbols);
    }
    if (match_->outputOnWorkerZero()) {
      EXPECT_TRUE(plan.outputOnWorkerZero());
    }

    if (match_->maxIterations().has_value()) {
      EXPECT_EQ(plan.maxIterations(), *match_->maxIterations());
    }
    if (match_->errorWhenMaxIterationReached().has_value()) {
      EXPECT_EQ(
          plan.convergenceConfig().errorWhenMaxIterationReached,
          *match_->errorWhenMaxIterationReached());
    }
    AXIOM_TEST_RETURN
  }

 private:
  // Matches the state declarations and their initial plans. Adds to
  // 'loopSymbols' the aliases outputState()'s initial-plan matcher gives the
  // state's columns.
  bool matchDeclarations(
      const FixedPointNode& plan,
      const std::unordered_map<std::string, std::string>& stateSymbols,
      const DistributedMatchContext* context,
      std::unordered_map<std::string, std::string>& loopSymbols) const {
    const auto numExpected = match_->states().size() +
        match_->hashTableStates().size() + match_->vectorStates().size();
    if (numExpected > 0) {
      EXPECT_EQ(plan.stateDeclarations().size(), numExpected);
      AXIOM_TEST_RETURN_FALSE_IF_FAILURE
    }
    for (const auto& state : match_->states()) {
      if (!matchState(plan, state, stateSymbols, context, loopSymbols)) {
        return false;
      }
    }
    if (!matchHashTableStates(plan, stateSymbols, context)) {
      return false;
    }
    for (const auto& [alias, initialPlan] : match_->vectorStates()) {
      const auto* declaration =
          expectState(plan, stateSymbols.at(alias), alias);
      AXIOM_TEST_RETURN_FALSE_IF_FAILURE
      if (!initialPlan->match(declaration->initialPlan(), stateSymbols, context)
               .match) {
        return false;
      }
    }
    return true;
  }

  // Matches the body and the convergence plans of 'plan', which read the state
  // through 'symbols'.
  bool matchLoop(
      const FixedPointNode& plan,
      const std::unordered_map<std::string, std::string>& symbols) const {
    // The body's stages match from the root, each shuffle reading the stage
    // its Exchange names.
    if (match_->body() != nullptr &&
        !matchStages(plan.body(), *match_->body(), symbols)) {
      return false;
    }
    const auto& convergence = plan.convergenceConfig();
    if (match_->stopWhenDeltaEmpty()) {
      EXPECT_TRUE(convergence.stopWhenDeltaEmpty);
      EXPECT_FALSE(convergence.plan.has_value());
      AXIOM_TEST_RETURN_FALSE_IF_FAILURE
    }
    if (match_->stopWhenEmptyEverywhere() &&
        !matchCountRowsEverywhere(convergence, symbols)) {
      return false;
    }
    if (match_->convergence() != nullptr &&
        !matchConvergencePlan(convergence, symbols)) {
      return false;
    }
    if (match_->workerZeroVerdict() != nullptr &&
        !matchWorkerZeroVerdict(convergence, symbols)) {
      return false;
    }
    return true;
  }

  // Expects worker 0 to decide the verdict, from a convergence plan.
  static void expectVerdictOnWorkerZero(const ConvergenceConfig& convergence) {
    EXPECT_FALSE(convergence.stopWhenDeltaEmpty);
    EXPECT_TRUE(convergence.verdictOnWorkerZero());
  }

  // Matches a convergence that counts the delta's rows on every worker and
  // adds up the counts on worker 0.
  bool matchCountRowsEverywhere(
      const ConvergenceConfig& convergence,
      const std::unordered_map<std::string, std::string>& symbols) const {
    expectVerdictOnWorkerZero(convergence);
    AXIOM_TEST_RETURN_FALSE_IF_FAILURE
    const auto countRows =
        PlanMatcherBuilder()
            .stateSource(match_->outputStateEntry(), /*delta=*/true)
            .partialAggregation()
            .gather()
            .finalAggregation()
            .project()
            .build();
    return matchStages(*convergence.plan, *countRows, symbols);
  }

  // Matches the convergence plan against converge()'s matcher.
  bool matchConvergencePlan(
      const ConvergenceConfig& convergence,
      const std::unordered_map<std::string, std::string>& symbols) const {
    EXPECT_FALSE(convergence.stopWhenDeltaEmpty);
    EXPECT_TRUE(convergence.plan.has_value());
    AXIOM_TEST_RETURN_FALSE_IF_FAILURE
    return matchStages(*convergence.plan, *match_->convergence(), symbols);
  }

  // Matches a convergence that worker 0 decides alone, in one stage.
  bool matchWorkerZeroVerdict(
      const ConvergenceConfig& convergence,
      const std::unordered_map<std::string, std::string>& symbols) const {
    expectVerdictOnWorkerZero(convergence);
    AXIOM_TEST_RETURN_FALSE_IF_FAILURE
    EXPECT_EQ(convergence.plan->stages().size(), 1);
    AXIOM_TEST_RETURN_FALSE_IF_FAILURE
    return match_->workerZeroVerdict()
        ->match(convergence.plan->root().plan, symbols, /*context=*/nullptr)
        .match;
  }

  // Matches 'stages' against 'matcher' from the root stage. Each shuffle() or
  // broadcast() in 'matcher' reads the stage the Exchange it reaches names as
  // its producer, as for a query's stages, so a stage that reads several
  // shuffles matches a join of several. 'matcher' must reach every stage.
  static bool matchStages(
      const MultiStagePlan& stages,
      const PlanMatcher& matcher,
      const std::unordered_map<std::string, std::string>& symbols) {
    std::string description;
    for (const auto& stage : stages.stages()) {
      description += fmt::format("Stage {}, reading:", stage.id);
      for (const auto& input : stage.inputs) {
        description += fmt::format(
            " {} from stage {}", input.exchangeId, input.producerStageId);
      }
      description += "\n" + stage.plan->toString(true, true);
    }
    SCOPED_TRACE(description);
    EXPECT_EQ(stages.stages().size(), matcher.shuffleBoundaryCount() + 1)
        << "Expected one stage per shuffle boundary, plus the root";
    AXIOM_TEST_RETURN_FALSE_IF_FAILURE
    std::unordered_map<int32_t, int32_t> stageIdToIndex;
    for (int32_t i = 0; i < stages.stages().size(); ++i) {
      stageIdToIndex[stages.stages()[i].id] = i;
    }
    const DistributedMatchContext context{
        &stages.stages(), &stages.root(), &stageIdToIndex, /*plan=*/nullptr};
    return matcher.match(stages.root().plan, symbols, &context).match;
  }

  // The state aliases hold within this fixed point's plans. Each alias of
  // vectorStates() binds to the next vector state other than the output.
  std::unordered_map<std::string, std::string> stateSymbolsOf(
      const FixedPointNode& plan,
      const std::unordered_map<std::string, std::string>& symbols) const {
    auto stateSymbols = symbols;
    stateSymbols[match_->outputStateEntry()] = plan.outputStateEntry();
    size_t index = 0;
    for (const auto& declaration : plan.stateDeclarations()) {
      if (index < match_->vectorStates().size() &&
          declaration->is<VectorStateDeclaration>() &&
          declaration->name() != plan.outputStateEntry()) {
        stateSymbols[match_->vectorStates()[index++].first] =
            declaration->name();
      }
    }
    return stateSymbols;
  }

  // The declaration named 'name', or nullptr after a failed expectation that
  // names 'alias', the name the matcher uses.
  static const StateDeclaration* FOLLY_NULLABLE expectState(
      const FixedPointNode& plan,
      const std::string& name,
      const std::string& alias) {
    for (const auto& declaration : plan.stateDeclarations()) {
      if (declaration->name() == name) {
        return declaration.get();
      }
    }
    ADD_FAILURE() << "No state declaration named " << alias;
    return nullptr;
  }

  // Matches the vector state 'expected' and its initial plan, and binds state
  // column aliases in 'columnSymbols' (see bindStateColumns).
  bool matchState(
      const FixedPointNode& plan,
      const FixedPointMatch::State& expected,
      const std::unordered_map<std::string, std::string>& symbols,
      const DistributedMatchContext* context,
      std::unordered_map<std::string, std::string>& columnSymbols) const {
    const auto* declaration =
        expectState(plan, resolveSymbol(expected.name, symbols), expected.name);
    AXIOM_TEST_RETURN_FALSE_IF_FAILURE
    const auto* vector = declaration->as<VectorStateDeclaration>();
    EXPECT_NE(vector, nullptr) << expected.name << " is not a vector state";
    AXIOM_TEST_RETURN_FALSE_IF_FAILURE
    EXPECT_EQ(vector->append(), expected.append);
    AXIOM_TEST_RETURN_FALSE_IF_FAILURE
    if (expected.initialPlan == nullptr) {
      return true;
    }
    EXPECT_NE(vector->initialPlan(), nullptr)
        << expected.name << " has no initial plan";
    AXIOM_TEST_RETURN_FALSE_IF_FAILURE
    const auto result =
        expected.initialPlan->match(vector->initialPlan(), symbols, context);
    if (!result.match) {
      return false;
    }
    bindStateColumns(*vector, symbols, result.symbols, columnSymbols);
    return true;
  }

  // Binds the aliases the initial plan's matcher introduced to state columns.
  // 'initialSymbols' are the symbols after matching the initial plan of
  // 'state', and 'symbols' those before. Each alias in 'initialSymbols' but not
  // in 'symbols' that names an output column of the initial plan binds, under
  // stateColumnKey(), to the state column at that column's position.
  static void bindStateColumns(
      const VectorStateDeclaration& state,
      const std::unordered_map<std::string, std::string>& symbols,
      const std::unordered_map<std::string, std::string>& initialSymbols,
      std::unordered_map<std::string, std::string>& columnSymbols) {
    const auto& initialType = *state.initialPlan()->outputType();
    for (const auto& [alias, column] : initialSymbols) {
      if (symbols.contains(alias)) {
        continue;
      }
      if (const auto channel = initialType.getChildIdxIfExists(column)) {
        columnSymbols[stateColumnKey(alias)] = state.schema()->nameOf(*channel);
      }
    }
  }

  // Matches the HashTableStateDeclarations, in declaration order, against the
  // expected initial plans.
  bool matchHashTableStates(
      const FixedPointNode& plan,
      const std::unordered_map<std::string, std::string>& symbols,
      const DistributedMatchContext* context) const {
    const auto& expected = match_->hashTableStates();
    size_t index = 0;
    for (const auto& declaration : plan.stateDeclarations()) {
      if (!declaration->is<HashTableStateDeclaration>() ||
          index == expected.size()) {
        continue;
      }
      EXPECT_NE(declaration->initialPlan(), nullptr)
          << declaration->name() << " has no initial plan";
      if (declaration->initialPlan() == nullptr) {
        return false;
      }
      if (!expected[index++]
               ->match(declaration->initialPlan(), symbols, context)
               .match) {
        return false;
      }
    }
    EXPECT_EQ(index, expected.size());
    return index == expected.size();
  }

  const std::optional<FixedPointMatch> match_;
};

class FilterMatcher : public PlanMatcherImpl<FilterNode> {
 public:
  explicit FilterMatcher(const std::shared_ptr<PlanMatcher>& matcher)
      : PlanMatcherImpl<FilterNode>({matcher}) {}

  FilterMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      const std::string& predicate,
      const parse::ParseOptions& options)
      : PlanMatcherImpl<FilterNode>({matcher}, options),
        predicate_{predicate} {}

  MatchResult matchDetails(
      const FilterNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    if (predicate_.has_value()) {
      auto expected = parseExpr(predicate_.value());
      if (!symbols.empty()) {
        expected = axiom::logical_plan::IExprRewriter::renameColumns(
            expected, symbols);
      }
      ExprMatcher::match(plan.filter(), expected->dropAlias());
    }

    // A filter does not rename columns; pass the child's symbols through so
    // downstream matchers can resolve aliases bound below the filter.
    AXIOM_TEST_RETURN_IF_FAILURE
    return MatchResult::success(symbols);
  }

 private:
  const std::optional<std::string> predicate_;
};

class ProjectMatcher : public PlanMatcherImpl<ProjectNode> {
 public:
  explicit ProjectMatcher(const std::shared_ptr<PlanMatcher>& matcher)
      : PlanMatcherImpl<ProjectNode>({matcher}) {}

  ProjectMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      const std::vector<std::string>& expressions,
      const parse::ParseOptions& options)
      : PlanMatcherImpl<ProjectNode>({matcher}, options),
        expressions_{expressions} {}

  MatchResult matchDetails(
      const ProjectNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    std::unordered_map<std::string, std::string> newSymbols;
    // Aliases of identity projections, which an explicit alias overrides.
    std::unordered_map<std::string, std::string> passedSymbols;

    if (!expressions_.empty()) {
      EXPECT_EQ(plan.projections().size(), expressions_.size());
      AXIOM_TEST_RETURN_IF_FAILURE
    }

    for (auto i = 0; i < plan.projections().size(); ++i) {
      // Verify the expression (if one was given) and capture its alias.
      if (!expressions_.empty()) {
        auto expected = parseExpr(expressions_[i]);
        if (expected->alias()) {
          newSymbols[expected->alias().value()] = plan.names()[i];
        }

        if (!symbols.empty()) {
          expected = axiom::logical_plan::IExprRewriter::renameColumns(
              expected, symbols);
        }

        ExprMatcher::match(plan.projections()[i], expected->dropAlias());
        AXIOM_TEST_RETURN_IF_FAILURE
      }

      // For an identity projection (a top-level input-column field access,
      // not a subfield dereference like `a.b`), propagate the child's alias
      // for that column, now bound to the project's output name, so a
      // passthrough of an aliased column stays referenceable in parent
      // matchers. Computed projections drop the symbol.
      if (auto* field =
              plan.projections()[i]->asUnchecked<FieldAccessTypedExpr>();
          field != nullptr && field->isInputColumn()) {
        for (const auto& [alias, childName] : symbols) {
          if (childName == field->name()) {
            passedSymbols[alias] = plan.names()[i];
          }
        }
      }
    }

    newSymbols.insert(passedSymbols.begin(), passedSymbols.end());
    return MatchResult::success(newSymbols);
  }

 private:
  const std::vector<std::string> expressions_;
};

class ParallelProjectMatcher : public PlanMatcherImpl<ParallelProjectNode> {
 public:
  explicit ParallelProjectMatcher(const std::shared_ptr<PlanMatcher>& matcher)
      : PlanMatcherImpl<ParallelProjectNode>({matcher}) {}

  ParallelProjectMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      const std::vector<std::string>& expressions)
      : PlanMatcherImpl<ParallelProjectNode>({matcher}),
        expressions_{expressions} {}

  MatchResult matchDetails(
      const ParallelProjectNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    if (!expressions_.empty()) {
      EXPECT_EQ(plan.projections().size(), expressions_.size());
      AXIOM_TEST_RETURN_IF_FAILURE

      for (auto i = 0; i < expressions_.size(); ++i) {
        auto expected = parseExpr(expressions_[i]);
        ExprMatcher::match(plan.projections()[i], expected->dropAlias());
        AXIOM_TEST_RETURN_IF_FAILURE
      }
    }

    return MatchResult::success();
  }

 private:
  const std::vector<std::string> expressions_;
};

class UnnestMatcher : public PlanMatcherImpl<UnnestNode> {
 public:
  explicit UnnestMatcher(const std::shared_ptr<PlanMatcher>& matcher)
      : PlanMatcherImpl<UnnestNode>({matcher}) {}

  UnnestMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      const std::vector<std::string>& replicateExprs,
      const std::vector<std::string>& unnestExprs,
      const std::optional<std::string>& ordinalityName = std::nullopt)
      : PlanMatcherImpl<UnnestNode>({matcher}),
        replicateExprs_{replicateExprs},
        unnestExprs_{unnestExprs},
        ordinalityName_{ordinalityName} {}

  MatchResult matchDetails(
      const UnnestNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    if (replicateExprs_.has_value()) {
      EXPECT_EQ(plan.replicateVariables().size(), replicateExprs_->size());
      AXIOM_TEST_RETURN_IF_FAILURE

      for (auto i = 0; i < replicateExprs_->size(); ++i) {
        auto expected = parseExpr((*replicateExprs_)[i]);
        if (!symbols.empty()) {
          expected = axiom::logical_plan::IExprRewriter::renameColumns(
              expected, symbols);
        }

        EXPECT_EQ(
            plan.replicateVariables()[i]->toString(), expected->toString());
      }
      AXIOM_TEST_RETURN_IF_FAILURE
    }

    std::unordered_map<std::string, std::string> unnestedAliases;
    if (unnestExprs_.has_value()) {
      EXPECT_EQ(plan.unnestVariables().size(), unnestExprs_->size());
      AXIOM_TEST_RETURN_IF_FAILURE

      // Unnested columns follow the replicated ones: one per array, a key and
      // a value per map.
      auto column = plan.replicateVariables().size();
      for (auto i = 0; i < unnestExprs_->size(); ++i) {
        const auto& variable = plan.unnestVariables()[i];
        auto expected = parseExpr((*unnestExprs_)[i]);
        if (expected->alias()) {
          VELOX_CHECK(
              variable->type()->isArray(),
              "An alias names the element of an array unnest only: {}",
              (*unnestExprs_)[i]);
          unnestedAliases.emplace(
              expected->alias().value(), plan.outputType()->nameOf(column));
        }
        column += variable->type()->isMap() ? 2 : 1;

        if (!symbols.empty()) {
          expected = axiom::logical_plan::IExprRewriter::renameColumns(
              expected, symbols);
        }

        EXPECT_EQ(variable->toString(), expected->dropAlias()->toString());
      }
      AXIOM_TEST_RETURN_IF_FAILURE
    }

    EXPECT_EQ(plan.ordinalityName(), ordinalityName_);

    AXIOM_TEST_RETURN_IF_FAILURE

    // Only a replicated column keeps its identity across the unnest. An
    // unnested one names the array below and its element above, so a symbol
    // bound to it means something else here.
    std::unordered_set<std::string> replicated;
    for (const auto& variable : plan.replicateVariables()) {
      replicated.insert(variable->name());
    }
    std::unordered_map<std::string, std::string> passedThrough;
    for (const auto& [alias, name] : symbols) {
      if (replicated.contains(name)) {
        passedThrough.emplace(alias, name);
      }
    }
    for (const auto& [alias, name] : unnestedAliases) {
      passedThrough[alias] = name;
    }
    return MatchResult::success(std::move(passedThrough));
  }

 private:
  const std::optional<std::vector<std::string>> replicateExprs_;
  const std::optional<std::vector<std::string>> unnestExprs_;
  const std::optional<std::string> ordinalityName_;
};

class LimitMatcher : public PlanMatcherImpl<LimitNode> {
 public:
  explicit LimitMatcher(const std::shared_ptr<PlanMatcher>& matcher)
      : PlanMatcherImpl<LimitNode>({matcher}) {}

  LimitMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      int64_t offset,
      int64_t count,
      bool partial)
      : PlanMatcherImpl<LimitNode>({matcher}),
        offset_{offset},
        count_{count},
        partial_{partial} {}

  MatchResult matchDetails(
      const LimitNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    if (count_.has_value()) {
      EXPECT_EQ(plan.offset(), offset_.value());
      EXPECT_EQ(plan.count(), count_.value());
      EXPECT_EQ(plan.isPartial(), partial_.value());
    }

    AXIOM_TEST_RETURN
  }

 private:
  const std::optional<int64_t> offset_;
  const std::optional<int64_t> count_;
  const std::optional<bool> partial_;
};

// Verifies sort keys and orders against the expected ORDER BY expressions
// (key + optional ASC/DESC and NULLS FIRST/LAST).
void verifySortingKeys(
    const std::vector<FieldAccessTypedExprPtr>& sortingKeys,
    const std::vector<SortOrder>& sortingOrders,
    const std::vector<std::string>& ordering,
    const std::unordered_map<std::string, std::string>& symbols) {
  EXPECT_EQ(sortingKeys.size(), ordering.size())
      << "Sorting key count mismatch";
  AXIOM_TEST_RETURN_IF_FAILURE_VOID

  EXPECT_EQ(sortingOrders.size(), ordering.size())
      << "Sorting order count mismatch";
  AXIOM_TEST_RETURN_IF_FAILURE_VOID

  for (size_t i = 0; i < ordering.size(); ++i) {
    auto expected =
        parse::DuckSqlExpressionsParser().parseOrderByExpr(ordering[i]);
    auto expectedExpr = expected.expr;
    if (!symbols.empty()) {
      expectedExpr = axiom::logical_plan::IExprRewriter::renameColumns(
          expectedExpr, symbols);
    }
    EXPECT_EQ(sortingKeys[i]->toString(), expectedExpr->toString());
    EXPECT_EQ(sortingOrders[i].isAscending(), expected.ascending);
    EXPECT_EQ(sortingOrders[i].isNullsFirst(), expected.nullsFirst);
    AXIOM_TEST_RETURN_IF_FAILURE_VOID
  }
}

class LocalMergeMatcher : public PlanMatcherImpl<LocalMergeNode> {
 public:
  LocalMergeMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      const std::vector<std::string>& ordering)
      : PlanMatcherImpl<LocalMergeNode>({matcher}), ordering_{ordering} {}

  MatchResult matchDetails(
      const LocalMergeNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));
    verifySortingKeys(
        plan.sortingKeys(), plan.sortingOrders(), ordering_, symbols);
    AXIOM_TEST_RETURN
  }

 private:
  const std::vector<std::string> ordering_;
};

class TopNMatcher : public PlanMatcherImpl<TopNNode> {
 public:
  explicit TopNMatcher(const std::shared_ptr<PlanMatcher>& matcher)
      : PlanMatcherImpl<TopNNode>({matcher}) {}

  TopNMatcher(const std::shared_ptr<PlanMatcher>& matcher, int64_t count)
      : PlanMatcherImpl<TopNNode>({matcher}), count_{count} {}

  TopNMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      int64_t count,
      const std::vector<std::string>& ordering)
      : PlanMatcherImpl<TopNNode>({matcher}),
        count_{count},
        ordering_{ordering} {}

  MatchResult matchDetails(
      const TopNNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    if (count_.has_value()) {
      EXPECT_EQ(plan.count(), count_.value());
    }
    if (ordering_.has_value()) {
      verifySortingKeys(
          plan.sortingKeys(), plan.sortingOrders(), *ordering_, symbols);
    }

    return MatchResult::success(symbols);
  }

 private:
  const std::optional<int64_t> count_;
  const std::optional<std::vector<std::string>> ordering_;
};

class OrderByMatcher : public PlanMatcherImpl<OrderByNode> {
 public:
  explicit OrderByMatcher(const std::shared_ptr<PlanMatcher>& matcher)
      : PlanMatcherImpl<OrderByNode>({matcher}) {}

  OrderByMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      const std::vector<std::string>& ordering,
      std::optional<bool> partial = std::nullopt)
      : PlanMatcherImpl<OrderByNode>({matcher}),
        ordering_{ordering},
        partial_{partial} {}

  MatchResult matchDetails(
      const OrderByNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    if (partial_.has_value()) {
      EXPECT_EQ(plan.isPartial(), partial_.value());
      AXIOM_TEST_RETURN_IF_FAILURE
    }

    if (!ordering_.empty()) {
      verifySortingKeys(
          plan.sortingKeys(), plan.sortingOrders(), ordering_, symbols);
      AXIOM_TEST_RETURN_IF_FAILURE
    }

    return MatchResult::success(symbols);
  }

 private:
  const std::vector<std::string> ordering_;
  const std::optional<bool> partial_;
};

// Matches 'aggregates', named 'names', against 'expectedAggregates': the
// call, DISTINCT, FILTER and ORDER BY of each. Binds each expected alias to
// its aggregate's name in 'newSymbols'.
void matchAggregates(
    const std::vector<std::string>& names,
    const std::vector<AggregationNode::Aggregate>& aggregates,
    const std::vector<std::string>& expectedAggregates,
    const std::unordered_map<std::string, std::string>& symbols,
    std::unordered_map<std::string, std::string>& newSymbols) {
  EXPECT_EQ(aggregates.size(), expectedAggregates.size());
  AXIOM_TEST_RETURN_IF_FAILURE_VOID

  for (auto i = 0; i < expectedAggregates.size(); ++i) {
    auto aggregateExpr = duckdb::parseAggregateExpr(expectedAggregates[i], {});
    auto expected = axiom::logical_plan::IExprRewriter::renameColumns(
        aggregateExpr, newSymbols);
    if (expected->alias()) {
      newSymbols[expected->alias().value()] = names[i];
    }

    // Compare just the function call (name + args), not aggregate options
    // (FILTER, ORDER BY, DISTINCT) which are verified separately.
    auto expectedNoAlias = expected->dropAlias();
    EXPECT_EQ(
        aggregates[i].call->toString(),
        dynamic_cast<const core::CallExpr&>(*expectedNoAlias)
            .core::CallExpr::toString());
    AXIOM_TEST_RETURN_IF_FAILURE_VOID

    EXPECT_EQ(aggregates[i].distinct, aggregateExpr->isDistinct())
        << "DISTINCT mismatch for aggregate " << i;
    AXIOM_TEST_RETURN_IF_FAILURE_VOID

    auto expectedMask = aggregateExpr->filter();
    const auto& mask = aggregates[i].mask;
    EXPECT_EQ(mask != nullptr, expectedMask != nullptr);
    AXIOM_TEST_RETURN_IF_FAILURE_VOID

    if (expectedMask) {
      if (!symbols.empty()) {
        expectedMask = axiom::logical_plan::IExprRewriter::renameColumns(
            expectedMask, symbols);
      }
      EXPECT_EQ(mask->toString(), expectedMask->toString())
          << "Mask mismatch for aggregate " << i;
    }

    // Verify ORDER BY.
    const auto& expectedOrderBy = aggregateExpr->orderBy();
    const auto& sortingKeys = aggregates[i].sortingKeys;
    const auto& sortingOrders = aggregates[i].sortingOrders;

    EXPECT_EQ(sortingKeys.size(), expectedOrderBy.size())
        << "ORDER BY clause size mismatch for aggregate " << i;
    AXIOM_TEST_RETURN_IF_FAILURE_VOID

    for (auto j = 0; j < expectedOrderBy.size(); ++j) {
      auto expectedKey = expectedOrderBy[j].expr;
      if (!symbols.empty()) {
        expectedKey = axiom::logical_plan::IExprRewriter::renameColumns(
            expectedKey, symbols);
      }

      EXPECT_EQ(sortingKeys[j]->toString(), expectedKey->toString())
          << "ORDER BY key mismatch for aggregate " << i << ", key " << j;
      EXPECT_EQ(sortingOrders[j].isAscending(), expectedOrderBy[j].ascending)
          << "ORDER BY ascending mismatch for aggregate " << i << ", key " << j;
      EXPECT_EQ(sortingOrders[j].isNullsFirst(), expectedOrderBy[j].nullsFirst)
          << "ORDER BY nullsFirst mismatch for aggregate " << i << ", key "
          << j;
    }
  }
}

class AggregationMatcher : public PlanMatcherImpl<AggregationNode> {
 public:
  explicit AggregationMatcher(const std::shared_ptr<PlanMatcher>& matcher)
      : PlanMatcherImpl<AggregationNode>({matcher}) {}

  AggregationMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      AggregationNode::Step step)
      : PlanMatcherImpl<AggregationNode>({matcher}), step_{step} {}

  AggregationMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      AggregationNode::Step step,
      std::optional<bool> expectPreGrouped)
      : PlanMatcherImpl<AggregationNode>({matcher}),
        step_{step},
        expectPreGrouped_{expectPreGrouped} {}

  AggregationMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      AggregationNode::Step step,
      const std::vector<std::string>& groupingKeys,
      const std::vector<std::string>& aggregates)
      : AggregationMatcher(
            matcher,
            step,
            groupingKeys,
            aggregates,
            /*expectPreGrouped=*/std::nullopt) {}

  AggregationMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      AggregationNode::Step step,
      const std::vector<std::string>& groupingKeys,
      const std::vector<std::string>& aggregates,
      std::optional<bool> expectPreGrouped)
      : PlanMatcherImpl<AggregationNode>({matcher}),
        step_{step},
        expectPreGrouped_{expectPreGrouped},
        groupingKeys_{groupingKeys},
        aggregates_{aggregates} {
    VELOX_CHECK(!groupingKeys_.empty() || !aggregates_.empty());
  }

  MatchResult matchDetails(
      const AggregationNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    if (step_.has_value()) {
      EXPECT_EQ(plan.step(), step_.value());
      AXIOM_TEST_RETURN_IF_FAILURE
    }

    if (expectPreGrouped_.has_value()) {
      EXPECT_EQ(plan.isPreGrouped(), expectPreGrouped_.value());
      AXIOM_TEST_RETURN_IF_FAILURE
    }

    std::unordered_map<std::string, std::string> newSymbols = symbols;
    if (!groupingKeys_.empty() || !aggregates_.empty()) {
      // Verify grouping keys.
      EXPECT_EQ(plan.groupingKeys().size(), groupingKeys_.size());
      AXIOM_TEST_RETURN_IF_FAILURE

      for (auto i = 0; i < groupingKeys_.size(); ++i) {
        auto expected = parseExpr(groupingKeys_[i]);
        if (!symbols.empty()) {
          expected = axiom::logical_plan::IExprRewriter::renameColumns(
              expected, symbols);
        }
        EXPECT_EQ(plan.groupingKeys()[i]->toString(), expected->toString());
      }
      AXIOM_TEST_RETURN_IF_FAILURE

      matchAggregates(
          plan.aggregateNames(),
          plan.aggregates(),
          aggregates_,
          symbols,
          newSymbols);
      AXIOM_TEST_RETURN_IF_FAILURE
    }

    // A final aggregation reads the partial's intermediate accumulator as its
    // first input (any trailing inputs are lambda arguments) and emits the
    // result under a new name. Rebind the alias a lower matcher bound to the
    // intermediate column to this stage's output column, so matchers above
    // resolve the alias to the column this stage actually produces.
    if (plan.step() == AggregationNode::Step::kFinal) {
      for (auto i = 0; i < plan.aggregates().size(); ++i) {
        const auto& aggregate = plan.aggregates()[i];
        const auto* accumulator =
            aggregate.call->inputs()[0]->asUnchecked<FieldAccessTypedExpr>();
        VELOX_CHECK_NOT_NULL(
            accumulator,
            "A final aggregate's first input is the intermediate accumulator column");
        for (auto& [alias, name] : newSymbols) {
          if (name == accumulator->name()) {
            name = plan.aggregateNames()[i];
          }
        }
      }
    }

    return MatchResult::success(std::move(newSymbols));
  }

 private:
  const std::optional<AggregationNode::Step> step_;
  const std::optional<bool> expectPreGrouped_;
  const std::vector<std::string> groupingKeys_;
  const std::vector<std::string> aggregates_;
};

// Matches an ObserveNode with the given aggregates. The node passes its input
// columns through, so the symbols of the input stay valid above it.
class ObserveMatcher : public PlanMatcherImpl<ObserveNode> {
 public:
  ObserveMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      std::vector<std::string> aggregates)
      : PlanMatcherImpl<ObserveNode>({matcher}),
        aggregates_{std::move(aggregates)} {}

  MatchResult matchDetails(
      const ObserveNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));
    // The aggregates' results stay out of the node's output, so their aliases
    // are not visible above it.
    auto aggregateSymbols = symbols;
    matchAggregates(
        plan.aggregateNames(),
        plan.aggregates(),
        aggregates_,
        symbols,
        aggregateSymbols);
    AXIOM_TEST_RETURN_IF_FAILURE
    return MatchResult::success(symbols);
  }

 private:
  const std::vector<std::string> aggregates_;
};

// Matches an AggregationNode that performs DISTINCT: all input columns as
// grouping keys and no aggregate functions.
class DistinctMatcher : public PlanMatcherImpl<AggregationNode> {
 public:
  explicit DistinctMatcher(const std::shared_ptr<PlanMatcher>& matcher)
      : PlanMatcherImpl<AggregationNode>({matcher}) {}

  MatchResult matchDetails(
      const AggregationNode& plan,
      const std::unordered_map<std::string, std::string>& /*symbols*/)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    EXPECT_TRUE(plan.aggregates().empty())
        << "Expected no aggregates for DISTINCT";
    AXIOM_TEST_RETURN_IF_FAILURE

    // Grouping keys must cover all input columns.
    const auto& inputType = plan.sources()[0]->outputType();
    EXPECT_EQ(plan.groupingKeys().size(), inputType->size())
        << "Expected grouping keys to match all input columns for DISTINCT";
    AXIOM_TEST_RETURN_IF_FAILURE

    std::unordered_set<std::string> inputColumns;
    for (const auto& name : inputType->names()) {
      inputColumns.insert(name);
    }
    for (const auto& key : plan.groupingKeys()) {
      EXPECT_TRUE(inputColumns.contains(key->name()))
          << "Grouping key " << key->name() << " is not an input column";
      AXIOM_TEST_RETURN_IF_FAILURE
    }

    return MatchResult::success();
  }
};

class HashJoinMatcher : public PlanMatcherImpl<HashJoinNode> {
 public:
  HashJoinMatcher(
      const std::shared_ptr<PlanMatcher>& left,
      const std::shared_ptr<PlanMatcher>& right)
      : PlanMatcherImpl<HashJoinNode>({left, right}) {}

  HashJoinMatcher(
      const std::shared_ptr<PlanMatcher>& left,
      const std::shared_ptr<PlanMatcher>& right,
      JoinType joinType,
      const HashJoinDetails& details)
      : PlanMatcherImpl<HashJoinNode>({left, right}),
        joinType_{joinType},
        nullAware_{details.nullAware},
        nullAsValue_{details.nullAsValue},
        keys_{details.keys},
        filter_{details.filter},
        outputColumnNames_{details.outputColumnNames} {}

  MatchResult matchDetails(
      const HashJoinNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    if (joinType_.has_value()) {
      EXPECT_EQ(
          JoinTypeName::toName(plan.joinType()),
          JoinTypeName::toName(joinType_.value()));
    }

    if (nullAware_.has_value()) {
      EXPECT_EQ(plan.isNullAware(), nullAware_.value());
    }
    if (nullAsValue_.has_value()) {
      EXPECT_EQ(plan.isNullAsValue(), nullAsValue_.value());
    }

    AXIOM_TEST_RETURN_IF_FAILURE

    if (keys_.has_value()) {
      EXPECT_EQ(plan.leftKeys().size(), keys_->size());
      AXIOM_TEST_RETURN_IF_FAILURE

      auto resolve = [&](const std::string& name) {
        auto it = symbols.find(name);
        return it != symbols.end() ? it->second : name;
      };
      for (size_t i = 0; i < keys_->size(); ++i) {
        const auto [lhs, rhs] = parseEqualityColumnPair((*keys_)[i]);
        EXPECT_EQ(plan.leftKeys()[i]->name(), resolve(lhs));
        EXPECT_EQ(plan.rightKeys()[i]->name(), resolve(rhs));
      }
      AXIOM_TEST_RETURN_IF_FAILURE
    }

    if (filter_.has_value()) {
      if (filter_->empty()) {
        EXPECT_EQ(plan.filter(), nullptr);
      } else {
        EXPECT_NE(plan.filter(), nullptr);
        AXIOM_TEST_RETURN_IF_FAILURE

        auto expected = parseExpr(filter_.value());
        if (!symbols.empty()) {
          expected = axiom::logical_plan::IExprRewriter::renameColumns(
              expected, symbols);
        }
        ExprMatcher::match(plan.filter(), expected->dropAlias());
      }
      AXIOM_TEST_RETURN_IF_FAILURE
    }

    if (outputColumnNames_.has_value()) {
      const auto& outputType = plan.outputType();

      // Resolve expected column names to actual Velox names using symbols.
      std::set<std::string> expectedColumns;
      for (const auto& name : *outputColumnNames_) {
        auto it = symbols.find(name);
        const auto& resolved = it != symbols.end() ? it->second : name;
        VELOX_USER_CHECK_EQ(
            expectedColumns.count(resolved),
            0,
            "Duplicate output column name: {}",
            resolved);
        expectedColumns.insert(resolved);
      }

      std::set<std::string> actualColumns;
      for (auto i = 0; i < outputType->size(); ++i) {
        actualColumns.insert(outputType->nameOf(i));
      }

      EXPECT_EQ(actualColumns, expectedColumns);
      AXIOM_TEST_RETURN_IF_FAILURE
    }

    // Propagate existing aliases from source matchers.
    return MatchResult::success(symbols);
  }

 private:
  const std::optional<JoinType> joinType_;
  const std::optional<bool> nullAware_;
  const std::optional<bool> nullAsValue_;
  const std::optional<std::vector<std::string>> keys_;
  const std::optional<std::string> filter_;
  const std::optional<std::vector<std::string>> outputColumnNames_;
};

// Expects each of 'keys', an equality "left = right" of two columns, to pair
// 'leftKeys' with 'rightKeys' at its position.
void expectEquiKeys(
    const std::vector<FieldAccessTypedExprPtr>& leftKeys,
    const std::vector<FieldAccessTypedExprPtr>& rightKeys,
    const std::vector<std::string>& keys,
    const std::unordered_map<std::string, std::string>& symbols) {
  ASSERT_EQ(leftKeys.size(), keys.size());
  ASSERT_EQ(rightKeys.size(), keys.size());
  for (size_t i = 0; i < keys.size(); ++i) {
    const auto [left, right] = parseEqualityColumnPair(keys[i]);
    EXPECT_EQ(leftKeys[i]->name(), resolveSymbol(left, symbols));
    EXPECT_EQ(rightKeys[i]->name(), resolveSymbol(right, symbols));
  }
}

class VectorSearchJoinMatcher : public PlanMatcherImpl<VectorSearchJoinNode> {
 public:
  VectorSearchJoinMatcher(
      const std::shared_ptr<PlanMatcher>& left,
      const std::shared_ptr<PlanMatcher>& right,
      JoinType joinType,
      std::vector<std::string> keys,
      std::string embedding,
      std::string index,
      int64_t k)
      : PlanMatcherImpl<VectorSearchJoinNode>({left, right}),
        joinType_{joinType},
        keys_{std::move(keys)},
        embedding_{std::move(embedding)},
        index_{std::move(index)},
        k_{k} {}

  MatchResult matchDetails(
      const VectorSearchJoinNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    EXPECT_EQ(
        JoinTypeName::toName(plan.joinType()), JoinTypeName::toName(joinType_));
    EXPECT_EQ(plan.k(), k_);
    AXIOM_TEST_RETURN_IF_FAILURE

    expectEquiKeys(plan.leftKeys(), plan.rightKeys(), keys_, symbols);
    EXPECT_EQ(plan.embedding()->name(), resolveSymbol(embedding_, symbols));
    EXPECT_EQ(plan.index()->name(), resolveSymbol(index_, symbols));
    AXIOM_TEST_RETURN_IF_FAILURE

    return MatchResult::success(symbols);
  }

 private:
  const JoinType joinType_;
  const std::vector<std::string> keys_;
  const std::string embedding_;
  const std::string index_;
  const int64_t k_;
};

class IndexLookupJoinMatcher : public PlanMatcherImpl<IndexLookupJoinNode> {
 public:
  IndexLookupJoinMatcher(
      const std::shared_ptr<PlanMatcher>& probe,
      const std::shared_ptr<PlanMatcher>& lookup,
      JoinType joinType,
      std::vector<std::string> keys,
      std::optional<std::string> filter)
      : PlanMatcherImpl<IndexLookupJoinNode>({probe, lookup}),
        joinType_{joinType},
        keys_{std::move(keys)},
        filter_{std::move(filter)} {}

  MatchResult matchDetails(
      const IndexLookupJoinNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    EXPECT_EQ(
        JoinTypeName::toName(plan.joinType()), JoinTypeName::toName(joinType_));
    AXIOM_TEST_RETURN_IF_FAILURE

    expectEquiKeys(plan.leftKeys(), plan.rightKeys(), keys_, symbols);
    AXIOM_TEST_RETURN_IF_FAILURE

    if (filter_.has_value()) {
      if (filter_->empty()) {
        EXPECT_EQ(plan.filter(), nullptr);
      } else {
        EXPECT_NE(plan.filter(), nullptr);
        AXIOM_TEST_RETURN_IF_FAILURE

        auto expected = parseExpr(*filter_);
        if (!symbols.empty()) {
          expected = axiom::logical_plan::IExprRewriter::renameColumns(
              expected, symbols);
        }
        ExprMatcher::match(plan.filter(), expected->dropAlias());
      }
      AXIOM_TEST_RETURN_IF_FAILURE
    }

    return MatchResult::success(symbols);
  }

 private:
  const JoinType joinType_;
  const std::vector<std::string> keys_;
  const std::optional<std::string> filter_;
};

class NestedLoopJoinMatcher : public PlanMatcherImpl<NestedLoopJoinNode> {
 public:
  NestedLoopJoinMatcher(
      const std::shared_ptr<PlanMatcher>& left,
      const std::shared_ptr<PlanMatcher>& right,
      JoinType joinType,
      std::optional<std::string> joinCondition)
      : PlanMatcherImpl<NestedLoopJoinNode>({left, right}),
        joinType_{joinType},
        joinCondition_{std::move(joinCondition)} {}

  MatchResult matchDetails(
      const NestedLoopJoinNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    if (joinType_.has_value()) {
      EXPECT_EQ(
          JoinTypeName::toName(plan.joinType()),
          JoinTypeName::toName(joinType_.value()));
    }

    AXIOM_TEST_RETURN_IF_FAILURE

    if (joinCondition_.has_value()) {
      if (joinCondition_->empty()) {
        EXPECT_EQ(plan.joinCondition(), nullptr);
      } else {
        EXPECT_NE(plan.joinCondition(), nullptr);
        AXIOM_TEST_RETURN_IF_FAILURE

        auto expected = parseExpr(joinCondition_.value());
        if (!symbols.empty()) {
          expected = axiom::logical_plan::IExprRewriter::renameColumns(
              expected, symbols);
        }
        ExprMatcher::match(plan.joinCondition(), expected->dropAlias());
      }
      AXIOM_TEST_RETURN_IF_FAILURE
    }

    // Propagate existing aliases from source matchers.
    return MatchResult::success(symbols);
  }

 private:
  const std::optional<JoinType> joinType_;
  const std::optional<std::string> joinCondition_;
};

// Type of shuffle boundary for matching.
enum class ShuffleType {
  kOrdered, // Ordered shuffle (MergeExchange)
  kPartitioned, // Partitioned shuffle (hash/range partitioning)
  kBroadcast, // Broadcast (isBroadcast() == true)
  kGather, // Gather to single partition (numPartitions() == 1)
  kArbitrary, // Arbitrary (round-robin, isArbitrary() == true)
};

// Marks a shuffle boundary between fragments in a distributed plan.
// When matching a single PlanNodePtr (via match(PlanNodePtr)):
//   - Fails the match (shuffle boundaries require distributed plan matching)
// When matching a MultiFragmentPlan (via match(MultiFragmentPlan)):
//   - Producer side expects PartitionedOutput
//   - Consumer side expects Exchange (or MergeExchange if ordered)
//   - If type is specified, verifies the corresponding PartitionedOutputNode
//     property (e.g., isBroadcast(), numPartitions())
//   - If keys are specified, verifies the partition keys match
class ShuffleBoundaryMatcher : public PlanMatcher {
 public:
  explicit ShuffleBoundaryMatcher(
      std::shared_ptr<PlanMatcher> producerMatcher,
      std::optional<ShuffleType> type = std::nullopt,
      std::vector<std::string> keys = {},
      std::optional<bool> replicateNullsAndAny = std::nullopt,
      std::optional<StageType> producerType = std::nullopt,
      std::optional<ShuffleOptions> shuffleOptions = std::nullopt)
      : producerMatcher_(std::move(producerMatcher)),
        type_(type),
        keys_(std::move(keys)),
        replicateNullsAndAny_(replicateNullsAndAny),
        producerType_(producerType),
        shuffleOptions_(std::move(shuffleOptions)) {
    VELOX_CHECK(
        keys_.empty() || type == ShuffleType::kPartitioned ||
            type == ShuffleType::kOrdered,
        "Shuffle keys apply only to partitioned and ordered shuffles");
    VELOX_CHECK(
        !replicateNullsAndAny_.has_value() || type == ShuffleType::kPartitioned,
        "replicateNullsAndAny applies only to a partitioned shuffle");
  }

  MatchResult match(
      const PlanNodePtr& plan,
      const std::unordered_map<std::string, std::string>& symbols,
      const DistributedMatchContext* context) const override;

  int32_t shuffleBoundaryCount() const override {
    // Count this shuffle boundary plus any in the producer matcher.
    return 1 + producerMatcher_->shuffleBoundaryCount();
  }

 private:
  const std::shared_ptr<PlanMatcher> producerMatcher_;
  const std::optional<ShuffleType> type_;
  // Type-specific: partition keys for kPartitioned, ORDER BY expressions
  // (key + optional ASC/DESC and NULLS FIRST/LAST) for kOrdered; empty for
  // kGather / kBroadcast / kArbitrary (enforced by the constructor).
  const std::vector<std::string> keys_;
  // Set only for kPartitioned (enforced by the constructor).
  const std::optional<bool> replicateNullsAndAny_;
  // When set, the expected type of the producer fragment this boundary closes.
  const std::optional<StageType> producerType_;
  // When set, the transport and serialization format on both sides of the
  // boundary.
  const std::optional<ShuffleOptions> shuffleOptions_;
};

// Returns the producer fragment for the given Exchange node, or nullptr if not
// found.
const Stage* findProducerFragment(
    const PlanNodeId& exchangeNodeId,
    const PlanMatcher::DistributedMatchContext& context) {
  for (const auto& input : context.currentFragment->inputs) {
    if (input.exchangeId == exchangeNodeId) {
      auto it = context.fragmentIdToIndex->find(input.producerStageId);
      if (it != context.fragmentIdToIndex->end()) {
        return &context.fragments->at(it->second);
      }
      break;
    }
  }
  return nullptr;
}

// Verifies that a shuffle node's options equal 'expected'.
void verifyShuffleOptions(
    const ShuffleOptions& actual,
    const ShuffleOptions& expected) {
  EXPECT_EQ(actual.transportKind, expected.transportKind);
  EXPECT_EQ(actual.transportOptions, expected.transportOptions);
  EXPECT_EQ(actual.serdeKind, expected.serdeKind);
}

// Verifies the consumer node at a shuffle boundary: a MergeExchange for an
// ordered shuffle, a plain Exchange otherwise.
void verifyShuffleConsumer(
    const PlanNodePtr& plan,
    std::optional<ShuffleType> type,
    const std::optional<ShuffleOptions>& shuffleOptions) {
  if (type == ShuffleType::kOrdered) {
    EXPECT_TRUE(plan->is<MergeExchangeNode>())
        << "Expected MergeExchange at shuffle boundary, but got "
        << plan->toString(false, false);
  } else {
    EXPECT_TRUE(plan->is<ExchangeNode>())
        << "Expected Exchange at shuffle boundary, but got "
        << plan->toString(false, false);
  }
  AXIOM_TEST_RETURN_IF_FAILURE_VOID

  if (shuffleOptions.has_value()) {
    verifyShuffleOptions(
        plan->as<ExchangeNode>()->shuffleOptions(), *shuffleOptions);
  }
}

// Verifies the producer PartitionedOutput's kind matches the shuffle type and
// its replicate-nulls flag matches when specified.
void verifyShuffleProducer(
    const PartitionedOutputNode& producer,
    std::optional<ShuffleType> type,
    std::optional<bool> replicateNullsAndAny,
    const std::optional<ShuffleOptions>& shuffleOptions) {
  if (type.has_value()) {
    switch (type.value()) {
      case ShuffleType::kBroadcast:
        EXPECT_TRUE(producer.isBroadcast())
            << "Expected broadcast PartitionedOutput";
        break;
      case ShuffleType::kGather:
        EXPECT_EQ(producer.numPartitions(), 1)
            << "Expected gather (single partition) PartitionedOutput, but got "
            << producer.numPartitions() << " partitions";
        break;
      case ShuffleType::kPartitioned:
        EXPECT_FALSE(producer.isBroadcast())
            << "Expected partitioned PartitionedOutput, but got broadcast";
        AXIOM_TEST_RETURN_IF_FAILURE_VOID
        EXPECT_GT(producer.numPartitions(), 1)
            << "Expected partitioned PartitionedOutput with multiple "
               "partitions, but got "
            << producer.numPartitions();
        break;
      case ShuffleType::kOrdered:
        // Verified via the MergeExchange consumer.
        break;
      case ShuffleType::kArbitrary:
        EXPECT_TRUE(producer.isArbitrary());
        break;
    }
    AXIOM_TEST_RETURN_IF_FAILURE_VOID
  }

  if (replicateNullsAndAny.has_value()) {
    EXPECT_EQ(producer.isReplicateNullsAndAny(), replicateNullsAndAny.value());
  }
  if (shuffleOptions.has_value()) {
    verifyShuffleOptions(producer.shuffleOptions(), *shuffleOptions);
  }
}

// Verifies the producer PartitionedOutput's partition keys against the expected
// key names, applying symbol rewriting.
void verifyPartitionKeys(
    const PartitionedOutputNode& producer,
    const std::vector<std::string>& keys,
    const std::unordered_map<std::string, std::string>& symbols) {
  const auto& actualKeys = producer.keys();
  EXPECT_EQ(actualKeys.size(), keys.size())
      << "Partition key count mismatch: expected " << keys.size() << ", got "
      << actualKeys.size();
  AXIOM_TEST_RETURN_IF_FAILURE_VOID

  for (size_t i = 0; i < keys.size(); ++i) {
    auto expectedKey = keys[i];
    auto it = symbols.find(expectedKey);
    if (it != symbols.end()) {
      expectedKey = it->second;
    }

    auto fieldAccess = actualKeys[i]->asUnchecked<FieldAccessTypedExpr>();
    EXPECT_TRUE(fieldAccess != nullptr)
        << "Partition key at index " << i << " is not a field access";
    AXIOM_TEST_RETURN_IF_FAILURE_VOID

    EXPECT_EQ(fieldAccess->name(), expectedKey)
        << "Partition key mismatch at index " << i;
  }
}

// When context is set, verifies the consumer/producer exchange nodes and
// matches the producer fragment; otherwise fails.
PlanMatcher::MatchResult ShuffleBoundaryMatcher::match(
    const PlanNodePtr& plan,
    const std::unordered_map<std::string, std::string>& symbols,
    const DistributedMatchContext* context) const {
  VELOX_CHECK_NOT_NULL(
      context,
      "Cannot match PlanMatcher with shuffle boundaries against a single "
      "PlanNodePtr. Use match(MultiFragmentPlan) for distributed plans.");

  verifyShuffleConsumer(plan, type_, shuffleOptions_);
  AXIOM_TEST_RETURN_IF_FAILURE

  const auto* producerFragment = findProducerFragment(plan->id(), *context);
  EXPECT_TRUE(producerFragment != nullptr)
      << "Could not find producer fragment for Exchange " << plan->id();
  AXIOM_TEST_RETURN_IF_FAILURE

  if (producerType_.has_value()) {
    EXPECT_EQ(producerFragment->type, *producerType_)
        << "Producer fragment type mismatch: expected "
        << fmt::format("{}", *producerType_) << ", got "
        << fmt::format("{}", producerFragment->type);
    AXIOM_TEST_RETURN_IF_FAILURE
  }

  const auto& fragmentPlan = producerFragment->plan;
  const auto* partitionedOutput = fragmentPlan->as<PartitionedOutputNode>();
  EXPECT_TRUE(partitionedOutput != nullptr)
      << "Expected PartitionedOutput at fragment root, but got "
      << fragmentPlan->toString(false, false);
  AXIOM_TEST_RETURN_IF_FAILURE

  verifyShuffleProducer(
      *partitionedOutput, type_, replicateNullsAndAny_, shuffleOptions_);
  AXIOM_TEST_RETURN_IF_FAILURE

  // Match the producer first so its symbols are available for the key lookups
  // below (keys reference producer-fragment column names).
  DistributedMatchContext producerContext{
      context->fragments,
      producerFragment,
      context->fragmentIdToIndex,
      context->plan};
  auto producerResult = producerMatcher_->match(
      partitionedOutput->sources()[0], symbols, &producerContext);
  if (!producerResult.match) {
    return MatchResult::failure();
  }

  if (!keys_.empty()) {
    if (type_ == ShuffleType::kOrdered) {
      const auto& merge = *static_cast<const MergeExchangeNode*>(plan.get());
      verifySortingKeys(
          merge.sortingKeys(),
          merge.sortingOrders(),
          keys_,
          producerResult.symbols);
    } else {
      verifyPartitionKeys(*partitionedOutput, keys_, producerResult.symbols);
    }
    AXIOM_TEST_RETURN_IF_FAILURE
  }

  return producerResult;
}

// Wraps a source matcher and asserts a fragment-level property on the
// DistributedMatchContext::currentFragment encountered during recursion. The
// fragment is the one owning the surrounding chain segment between two
// ShuffleBoundaryMatchers (or the root segment). Structural matching is
// delegated to the source matcher; this matcher itself does not consume a
// PlanNode.
class BucketedAssertionMatcher : public PlanMatcher {
 public:
  using AssertionFn = std::function<void(
      const Stage& fragment,
      const axiom::optimizer::FragmentScans& scans)>;

  BucketedAssertionMatcher(
      const std::shared_ptr<PlanMatcher>& sourceMatcher,
      AssertionFn assertion)
      : sourceMatcher_{sourceMatcher}, assertion_{std::move(assertion)} {}

  MatchResult match(
      const PlanNodePtr& plan,
      const std::unordered_map<std::string, std::string>& symbols,
      const DistributedMatchContext* context) const override {
    EXPECT_TRUE(context != nullptr)
        << "Bucketed assertions require a distributed plan context; use "
        << "match(MultiFragmentPlan) instead of match(PlanNodePtr).";
    AXIOM_TEST_RETURN_IF_FAILURE
    EXPECT_TRUE(context->currentFragment != nullptr)
        << "Bucketed assertions require currentFragment to be set in context.";
    AXIOM_TEST_RETURN_IF_FAILURE
    static const axiom::optimizer::FragmentScans kNoScans;
    const auto& fragment = *context->currentFragment;
    assertion_(
        fragment,
        context->plan != nullptr ? context->plan->scans(fragment.id)
                                 : kNoScans);
    AXIOM_TEST_RETURN_IF_FAILURE
    return sourceMatcher_->match(plan, symbols, context);
  }

  int32_t shuffleBoundaryCount() const override {
    return sourceMatcher_->shuffleBoundaryCount();
  }

 private:
  const std::shared_ptr<PlanMatcher> sourceMatcher_;
  const AssertionFn assertion_;
};

class PartitionedOutputMatcher : public PlanMatcherImpl<PartitionedOutputNode> {
 public:
  PartitionedOutputMatcher(
      std::shared_ptr<PlanMatcher> matcher,
      PartitionedOutputNode::Kind kind,
      int32_t numPartitions,
      std::optional<ShuffleOptions> shuffleOptions = std::nullopt)
      : PlanMatcherImpl<PartitionedOutputNode>({std::move(matcher)}),
        kind_(kind),
        numPartitions_(numPartitions),
        shuffleOptions_(std::move(shuffleOptions)) {}

  MatchResult matchDetails(
      const PartitionedOutputNode& node,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(node.toString(true, false));
    EXPECT_EQ(node.kind(), kind_);
    AXIOM_TEST_RETURN_IF_FAILURE
    EXPECT_EQ(node.numPartitions(), numPartitions_);
    AXIOM_TEST_RETURN_IF_FAILURE
    if (shuffleOptions_.has_value()) {
      verifyShuffleOptions(node.shuffleOptions(), *shuffleOptions_);
      AXIOM_TEST_RETURN_IF_FAILURE
    }
    return MatchResult::success(symbols);
  }

 private:
  const PartitionedOutputNode::Kind kind_;
  const int32_t numPartitions_;
  const std::optional<ShuffleOptions> shuffleOptions_;
};

class AssignUniqueIdMatcher : public PlanMatcherImpl<AssignUniqueIdNode> {
 public:
  AssignUniqueIdMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      const std::string& alias)
      : PlanMatcherImpl<AssignUniqueIdNode>({matcher}), alias_{alias} {}

  MatchResult matchDetails(
      const AssignUniqueIdNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    std::unordered_map<std::string, std::string> newSymbols = symbols;
    newSymbols[alias_] = plan.outputType()->names().back();
    return MatchResult::success(std::move(newSymbols));
  }

 private:
  const std::string alias_;
};

class EnforceDistinctMatcher : public PlanMatcherImpl<EnforceDistinctNode> {
 public:
  EnforceDistinctMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      const std::vector<std::string>& distinctKeys)
      : PlanMatcherImpl<EnforceDistinctNode>({matcher}),
        distinctKeys_{distinctKeys} {}

  MatchResult matchDetails(
      const EnforceDistinctNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    if (!distinctKeys_.empty()) {
      EXPECT_EQ(plan.distinctKeys().size(), distinctKeys_.size());
      AXIOM_TEST_RETURN_IF_FAILURE

      for (auto i = 0; i < distinctKeys_.size(); ++i) {
        auto expected = parseExpr(distinctKeys_[i]);
        if (!symbols.empty()) {
          expected = axiom::logical_plan::IExprRewriter::renameColumns(
              expected, symbols);
        }
        EXPECT_EQ(plan.distinctKeys()[i]->toString(), expected->toString());
      }
      AXIOM_TEST_RETURN_IF_FAILURE
    }

    return MatchResult::success(symbols);
  }

 private:
  const std::vector<std::string> distinctKeys_;
};

// Maps parser BoundType to WindowNode::BoundType.
WindowNode::BoundType toNodeBoundType(core::WindowCallExpr::BoundType type) {
  switch (type) {
    case core::WindowCallExpr::BoundType::kCurrentRow:
      return WindowNode::BoundType::kCurrentRow;
    case core::WindowCallExpr::BoundType::kUnboundedPreceding:
      return WindowNode::BoundType::kUnboundedPreceding;
    case core::WindowCallExpr::BoundType::kUnboundedFollowing:
      return WindowNode::BoundType::kUnboundedFollowing;
    case core::WindowCallExpr::BoundType::kPreceding:
      return WindowNode::BoundType::kPreceding;
    case core::WindowCallExpr::BoundType::kFollowing:
      return WindowNode::BoundType::kFollowing;
  }
  VELOX_UNREACHABLE();
}

// Maps parser WindowType to WindowNode::WindowType.
WindowNode::WindowType toNodeWindowType(core::WindowCallExpr::WindowType type) {
  switch (type) {
    case core::WindowCallExpr::WindowType::kRows:
      return WindowNode::WindowType::kRows;
    case core::WindowCallExpr::WindowType::kRange:
      return WindowNode::WindowType::kRange;
    case core::WindowCallExpr::WindowType::kGroups:
      return WindowNode::WindowType::kRows;
  }
  VELOX_UNREACHABLE();
}

class InferenceMatcher : public PlanMatcherImpl<core::RPCNode> {
 public:
  InferenceMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      std::string call)
      : PlanMatcherImpl<core::RPCNode>({matcher}), call_{std::move(call)} {}

  MatchResult matchDetails(
      const core::RPCNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    auto expected = parseExpr(call_);

    std::unordered_map<std::string, std::string> newSymbols{symbols};
    if (expected->alias()) {
      newSymbols[expected->alias().value()] = plan.outputColumn();
    }

    if (!symbols.empty()) {
      expected =
          axiom::logical_plan::IExprRewriter::renameColumns(expected, symbols);
    }

    ExprMatcher::match(plan.call(), expected->dropAlias());
    AXIOM_TEST_RETURN_IF_FAILURE

    return MatchResult::success(newSymbols);
  }

 private:
  const std::string call_;
};

// Returns 'expr' with each Python call in it named by its function's own name,
// as tests spell calls.
core::TypedExprPtr withFunctionNames(
    const core::TypedExprPtr& expr,
    const core::PythonCallNode& node) {
  const auto* call = dynamic_cast<const core::CallTypedExpr*>(expr.get());
  if (call == nullptr) {
    return expr;
  }
  std::vector<core::TypedExprPtr> inputs;
  inputs.reserve(call->inputs().size());
  for (const auto& input : call->inputs()) {
    inputs.push_back(withFunctionNames(input, node));
  }
  const auto function = node.functions().find(call->name());
  return std::make_shared<core::CallTypedExpr>(
      call->type(),
      std::move(inputs),
      function != node.functions().end() ? function->second.name
                                         : call->name());
}

class PythonCallMatcher : public PlanMatcherImpl<core::PythonCallNode> {
 public:
  PythonCallMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      std::vector<std::string> calls,
      PlanMatcherBuilder::PythonCallDetails details)
      : PlanMatcherImpl<core::PythonCallNode>({matcher}),
        calls_{std::move(calls)},
        details_{std::move(details)} {}

  MatchResult matchDetails(
      const core::PythonCallNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    if (details_.environmentUri.has_value()) {
      EXPECT_EQ(plan.environmentUri(), details_.environmentUri.value());
    }
    if (details_.pythonVersion.has_value()) {
      EXPECT_EQ(plan.pythonVersion(), details_.pythonVersion.value());
    }
    if (details_.functions.has_value()) {
      std::vector<std::pair<std::string, std::string>> functions;
      for (const auto& [_, function] : plan.functions()) {
        functions.emplace_back(function.name, function.pickledFunction);
      }
      auto expected = details_.functions.value();
      std::ranges::sort(functions);
      std::ranges::sort(expected);
      EXPECT_EQ(functions, expected);
    }
    EXPECT_EQ(plan.calls().size(), calls_.size()) << "Python call count";
    AXIOM_TEST_RETURN_IF_FAILURE

    std::unordered_map<std::string, std::string> newSymbols{symbols};
    for (size_t i = 0; i < calls_.size(); ++i) {
      auto expected = parseExpr(calls_[i]);
      if (expected->alias()) {
        newSymbols[expected->alias().value()] = plan.names()[i];
      }
      if (!symbols.empty()) {
        expected = axiom::logical_plan::IExprRewriter::renameColumns(
            expected, symbols);
      }
      ExprMatcher::match(
          withFunctionNames(plan.calls()[i], plan), expected->dropAlias());
      AXIOM_TEST_RETURN_IF_FAILURE
    }

    return MatchResult::success(newSymbols);
  }

 private:
  const std::vector<std::string> calls_;
  const PlanMatcherBuilder::PythonCallDetails details_;
};

class WindowMatcher : public PlanMatcherImpl<WindowNode> {
 public:
  explicit WindowMatcher(const std::shared_ptr<PlanMatcher>& matcher)
      : PlanMatcherImpl<WindowNode>({matcher}) {}

  WindowMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      std::vector<std::string> windowExprs)
      : PlanMatcherImpl<WindowNode>({matcher}),
        windowExprs_(std::move(windowExprs)) {}

  MatchResult matchDetails(
      const WindowNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    if (windowExprs_.empty()) {
      return MatchResult::success(symbols);
    }

    EXPECT_EQ(plan.windowFunctions().size(), windowExprs_.size())
        << "Window function count mismatch";
    AXIOM_TEST_RETURN_IF_FAILURE

    // Parse all window expressions to extract expected values.
    std::vector<core::WindowCallExprPtr> expectedWindows;
    expectedWindows.reserve(windowExprs_.size());

    parse::ParseOptions parseOptions;
    parseOptions.correctWindowFrameDefault = true;
    for (const auto& expr : windowExprs_) {
      expectedWindows.push_back(
          parse::DuckSqlExpressionsParser(parseOptions).parseWindowExpr(expr));
    }

    // All window functions in a WindowNode share the same partition and order
    // by keys. Verify against the first expression.
    const auto& firstExpected = expectedWindows[0];

    verifyPartitionKeys(plan, firstExpected, symbols);
    AXIOM_TEST_RETURN_IF_FAILURE

    verifyOrderByKeys(plan, firstExpected, symbols);
    AXIOM_TEST_RETURN_IF_FAILURE

    auto newSymbols = verifyWindowFunctions(plan, expectedWindows, symbols);
    AXIOM_TEST_RETURN_IF_FAILURE

    return MatchResult::success(newSymbols);
  }

 private:
  void verifyPartitionKeys(
      const WindowNode& plan,
      const core::WindowCallExprPtr& expected,
      const std::unordered_map<std::string, std::string>& symbols) const {
    EXPECT_EQ(plan.partitionKeys().size(), expected->partitionKeys().size())
        << "Partition key count mismatch";
    AXIOM_TEST_RETURN_IF_FAILURE_VOID

    for (auto i = 0; i < expected->partitionKeys().size(); ++i) {
      auto expectedKey = expected->partitionKeys()[i];
      if (!symbols.empty()) {
        expectedKey = axiom::logical_plan::IExprRewriter::renameColumns(
            expectedKey, symbols);
      }
      EXPECT_EQ(plan.partitionKeys()[i]->toString(), expectedKey->toString())
          << "Partition key mismatch at index " << i;
    }
  }

  void verifyOrderByKeys(
      const WindowNode& plan,
      const core::WindowCallExprPtr& expected,
      const std::unordered_map<std::string, std::string>& symbols) const {
    EXPECT_EQ(plan.sortingKeys().size(), expected->orderByKeys().size())
        << "Order by key count mismatch";
    AXIOM_TEST_RETURN_IF_FAILURE_VOID

    for (auto i = 0; i < expected->orderByKeys().size(); ++i) {
      auto expectedKey = expected->orderByKeys()[i].expr;
      if (!symbols.empty()) {
        expectedKey = axiom::logical_plan::IExprRewriter::renameColumns(
            expectedKey, symbols);
      }
      EXPECT_EQ(plan.sortingKeys()[i]->toString(), expectedKey->toString())
          << "Order by key mismatch at index " << i;
      EXPECT_EQ(
          plan.sortingOrders()[i].isAscending(),
          expected->orderByKeys()[i].ascending)
          << "Order by ascending mismatch at index " << i;
      EXPECT_EQ(
          plan.sortingOrders()[i].isNullsFirst(),
          expected->orderByKeys()[i].nullsFirst)
          << "Order by nullsFirst mismatch at index " << i;
    }
  }

  // Verifies each window function call expression and frame. Returns captured
  // aliases for symbol propagation. Starts with existing symbols since
  // WindowNode passes through all input columns.
  std::unordered_map<std::string, std::string> verifyWindowFunctions(
      const WindowNode& plan,
      const std::vector<core::WindowCallExprPtr>& expectedWindows,
      const std::unordered_map<std::string, std::string>& symbols) const {
    std::unordered_map<std::string, std::string> newSymbols(symbols);
    for (auto i = 0; i < expectedWindows.size(); ++i) {
      const auto& expectedWindow = expectedWindows[i];
      const auto& actualFunc = plan.windowFunctions()[i];
      core::ExprPtr expectedCall = expectedWindow;

      // Capture alias for symbol propagation.
      if (expectedCall->alias()) {
        newSymbols[expectedCall->alias().value()] = plan.windowColumnNames()[i];
      }

      if (!symbols.empty()) {
        expectedCall = axiom::logical_plan::IExprRewriter::renameColumns(
            expectedCall, symbols);
      }

      // Compare just the function call (name + args), not the window spec.
      auto expectedNoAlias = expectedCall->dropAlias();
      EXPECT_EQ(
          actualFunc.functionCall->toString(),
          dynamic_cast<const core::CallExpr&>(*expectedNoAlias)
              .core::CallExpr::toString())
          << "Window function call mismatch at index " << i;

      if (expectedWindow->frame()) {
        verifyFrame(
            actualFunc.frame, expectedWindow->frame().value(), symbols, i);
      }
    }
    return newSymbols;
  }

  void verifyFrame(
      const WindowNode::Frame& actual,
      const core::WindowCallExpr::Frame& expected,
      const std::unordered_map<std::string, std::string>& symbols,
      size_t index) const {
    // ROWS and RANGE cover the same rows between unbounded bounds, so SQL
    // spells such a frame either way and DuckDB keeps neither keyword.
    const bool betweenUnboundedBounds =
        actual.startType == WindowNode::BoundType::kUnboundedPreceding &&
        actual.endType == WindowNode::BoundType::kUnboundedFollowing;
    if (!betweenUnboundedBounds) {
      EXPECT_EQ(
          WindowNode::toName(actual.type),
          WindowNode::toName(toNodeWindowType(expected.type)))
          << "Frame type mismatch at index " << index;
    }

    // Verify frame start bound.
    EXPECT_EQ(
        WindowNode::toName(actual.startType),
        WindowNode::toName(toNodeBoundType(expected.startType)))
        << "Frame start type mismatch at index " << index;
    if (expected.startValue) {
      EXPECT_TRUE(actual.startValue != nullptr)
          << "Expected frame start value at index " << index;
      AXIOM_TEST_RETURN_IF_FAILURE_VOID

      auto expectedStartValue = expected.startValue;
      if (!symbols.empty()) {
        expectedStartValue = axiom::logical_plan::IExprRewriter::renameColumns(
            expectedStartValue, symbols);
      }
      EXPECT_EQ(actual.startValue->toString(), expectedStartValue->toString())
          << "Frame start value mismatch at index " << index;
    }

    // Verify frame end bound.
    EXPECT_EQ(
        WindowNode::toName(actual.endType),
        WindowNode::toName(toNodeBoundType(expected.endType)))
        << "Frame end type mismatch at index " << index;
    if (expected.endValue) {
      EXPECT_TRUE(actual.endValue != nullptr)
          << "Expected frame end value at index " << index;
      AXIOM_TEST_RETURN_IF_FAILURE_VOID

      auto expectedEndValue = expected.endValue;
      if (!symbols.empty()) {
        expectedEndValue = axiom::logical_plan::IExprRewriter::renameColumns(
            expectedEndValue, symbols);
      }
      EXPECT_EQ(actual.endValue->toString(), expectedEndValue->toString())
          << "Frame end value mismatch at index " << index;
    }
  }

  const std::vector<std::string> windowExprs_;
};

// Verifies that field names match expected names with symbol rewriting.
void matchFieldNames(
    const std::vector<FieldAccessTypedExprPtr>& fields,
    const std::vector<std::string>& expectedNames,
    const std::unordered_map<std::string, std::string>& symbols,
    std::string_view label) {
  EXPECT_EQ(fields.size(), expectedNames.size()) << label << " count mismatch";
  AXIOM_TEST_RETURN_IF_FAILURE_VOID

  for (auto i = 0; i < expectedNames.size(); ++i) {
    auto expected = expectedNames[i];
    auto it = symbols.find(expected);
    if (it != symbols.end()) {
      expected = it->second;
    }
    EXPECT_EQ(fields[i]->name(), expected)
        << label << " mismatch at index " << i;
  }
}

// Matches a RowNumberNode and verifies partition keys and limit.
class RowNumberMatcher : public PlanMatcherImpl<RowNumberNode> {
 public:
  RowNumberMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      std::vector<std::string> partitionKeys,
      std::optional<int32_t> limit)
      : PlanMatcherImpl<RowNumberNode>({matcher}),
        partitionKeys_{std::move(partitionKeys)},
        limit_{limit} {}

  MatchResult matchDetails(
      const RowNumberNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    matchFieldNames(
        plan.partitionKeys(), partitionKeys_, symbols, "Partition key");
    AXIOM_TEST_RETURN_IF_FAILURE

    EXPECT_EQ(plan.limit(), limit_) << "Limit mismatch";
    AXIOM_TEST_RETURN_IF_FAILURE

    return MatchResult::success(symbols);
  }

 private:
  const std::vector<std::string> partitionKeys_;
  const std::optional<int32_t> limit_;
};

// Matches a TopNRowNumberNode and verifies partition keys, sorting keys and
// their orders, limit, whether it outputs its ranking column, and whether it is
// partial.
class TopNRowNumberMatcher : public PlanMatcherImpl<TopNRowNumberNode> {
 public:
  TopNRowNumberMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      std::vector<std::string> partitionKeys,
      std::vector<std::string> sortingKeys,
      int32_t limit,
      TopNRowNumberNode::RankFunction function,
      bool rankColumn,
      bool partial)
      : PlanMatcherImpl<TopNRowNumberNode>({matcher}),
        partitionKeys_{std::move(partitionKeys)},
        sortingKeys_{std::move(sortingKeys)},
        limit_{limit},
        rankFunction_{function},
        rankColumn_{rankColumn},
        partial_{partial} {}

  MatchResult matchDetails(
      const TopNRowNumberNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    matchFieldNames(
        plan.partitionKeys(), partitionKeys_, symbols, "Partition key");
    AXIOM_TEST_RETURN_IF_FAILURE

    verifySortingKeys(
        plan.sortingKeys(), plan.sortingOrders(), sortingKeys_, symbols);
    AXIOM_TEST_RETURN_IF_FAILURE

    EXPECT_EQ(plan.limit(), limit_) << "Limit mismatch";
    AXIOM_TEST_RETURN_IF_FAILURE

    EXPECT_EQ(plan.rankFunction(), rankFunction_) << "Rank function mismatch";
    AXIOM_TEST_RETURN_IF_FAILURE

    EXPECT_EQ(plan.generateRowNumber(), rankColumn_)
        << "Ranking column mismatch";
    AXIOM_TEST_RETURN_IF_FAILURE

    EXPECT_EQ(plan.isPartial(), partial_) << "Partial mismatch";
    AXIOM_TEST_RETURN_IF_FAILURE

    return MatchResult::success(symbols);
  }

 private:
  const std::vector<std::string> partitionKeys_;
  const std::vector<std::string> sortingKeys_;
  const int32_t limit_;
  // The function that ranks rows within a partition.
  const TopNRowNumberNode::RankFunction rankFunction_;
  // Whether the node outputs its ranking column.
  const bool rankColumn_;
  const bool partial_;
};

// Matches a TableWriteNode and verifies the names the connector receives the
// written columns under, in order.
class TableWriteColumnNamesMatcher : public PlanMatcherImpl<TableWriteNode> {
 public:
  TableWriteColumnNamesMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      std::vector<std::string> columnNames)
      : PlanMatcherImpl<TableWriteNode>({matcher}),
        columnNames_{std::move(columnNames)} {}

  MatchResult matchDetails(
      const TableWriteNode& plan,
      const std::unordered_map<std::string, std::string>& /*symbols*/)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    EXPECT_EQ(plan.columnNames(), columnNames_);
    AXIOM_TEST_RETURN_IF_FAILURE

    return MatchResult::success();
  }

 private:
  const std::vector<std::string> columnNames_;
};

// Matches a LocalPartitionNode and verifies its type (gather or repartition)
// and optionally partition keys.
class LocalPartitionTypeMatcher : public PlanMatcherImpl<LocalPartitionNode> {
 public:
  LocalPartitionTypeMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      LocalPartitionNode::Type expectedType,
      std::vector<std::string> partitionKeys = {},
      std::shared_ptr<const axiom::connector::PartitionType> partitionType =
          nullptr)
      : PlanMatcherImpl<LocalPartitionNode>({matcher}),
        expectedType_{expectedType},
        partitionKeys_{std::move(partitionKeys)},
        partitionType_{std::move(partitionType)} {}

  MatchResult matchDetails(
      const LocalPartitionNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    EXPECT_EQ(plan.type(), expectedType_);
    AXIOM_TEST_RETURN_IF_FAILURE

    if (!partitionKeys_.empty()) {
      const auto& outputType = plan.sources().at(0)->outputType();

      std::vector<column_index_t> keyChannels;
      keyChannels.reserve(partitionKeys_.size());
      for (const auto& key : partitionKeys_) {
        auto name = key;
        auto it = symbols.find(key);
        if (it != symbols.end()) {
          name = it->second;
        }
        EXPECT_TRUE(outputType->containsChild(name))
            << "Partition key not found: " << name;
        AXIOM_TEST_RETURN_IF_FAILURE
        keyChannels.push_back(outputType->getChildIdx(name));
      }

      const auto expected = partitionType_ != nullptr
          ? partitionType_->makeSpec(keyChannels, {}, /*isLocal=*/true)
                ->toString()
          : exec::HashPartitionFunctionSpec(outputType, keyChannels).toString();
      EXPECT_EQ(plan.partitionFunctionSpec().toString(), expected);
      AXIOM_TEST_RETURN_IF_FAILURE
    }

    return MatchResult::success(symbols);
  }

 private:
  const LocalPartitionNode::Type expectedType_;
  const std::vector<std::string> partitionKeys_;
  // When set, the partition type whose local spec is expected; a hash on the
  // keys otherwise.
  const std::shared_ptr<const axiom::connector::PartitionType> partitionType_;
};

class MarkDistinctMatcher : public PlanMatcherImpl<MarkDistinctNode> {
 public:
  MarkDistinctMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      const std::vector<std::string>& distinctKeys,
      const std::vector<std::string>& markerAliases)
      : PlanMatcherImpl<MarkDistinctNode>({matcher}),
        distinctKeys_{distinctKeys},
        markerAliases_{markerAliases} {
    VELOX_CHECK(!distinctKeys_.empty());
  }

  MatchResult matchDetails(
      const MarkDistinctNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    EXPECT_EQ(plan.distinctKeys().size(), distinctKeys_.size());
    AXIOM_TEST_RETURN_IF_FAILURE

    for (size_t i = 0; i < distinctKeys_.size(); ++i) {
      auto it = symbols.find(distinctKeys_[i]);
      const auto& expected =
          it != symbols.end() ? it->second : distinctKeys_[i];
      EXPECT_EQ(plan.distinctKeys()[i]->name(), expected);
    }
    AXIOM_TEST_RETURN_IF_FAILURE

    const auto& markers = plan.markerNames();
    EXPECT_EQ(markerAliases_.size(), markers.size())
        << "Test expects " << markerAliases_.size() << " marker(s) but the "
        << "MarkDistinct node produced " << markers.size();
    AXIOM_TEST_RETURN_IF_FAILURE

    std::unordered_map<std::string, std::string> newSymbols = symbols;
    for (size_t i = 0; i < markerAliases_.size(); ++i) {
      newSymbols[markerAliases_[i]] = markers[i];
    }
    return MatchResult::success(std::move(newSymbols));
  }

 private:
  const std::vector<std::string> distinctKeys_;
  const std::vector<std::string> markerAliases_;
};

// Matches a GroupIdNode and verifies grouping sets, aggregation inputs, and
// group ID column name.
class GroupIdMatcher : public PlanMatcherImpl<GroupIdNode> {
 public:
  GroupIdMatcher(
      const std::shared_ptr<PlanMatcher>& matcher,
      std::vector<std::vector<std::string>> groupingSets,
      std::vector<std::string> aggregationInputs,
      const std::string& groupIdAlias,
      std::vector<std::pair<std::string, std::string>> keyAliases = {})
      : PlanMatcherImpl<GroupIdNode>({matcher}),
        groupingSets_{std::move(groupingSets)},
        aggregationInputs_{std::move(aggregationInputs)},
        groupIdAlias_{groupIdAlias},
        keyAliases_{std::move(keyAliases)} {}

  MatchResult matchDetails(
      const GroupIdNode& plan,
      const std::unordered_map<std::string, std::string>& symbols)
      const override {
    SCOPED_TRACE(plan.toString(true, false));

    std::unordered_map<std::string, std::string> newSymbols = symbols;
    if (groupIdAlias_.has_value()) {
      newSymbols[groupIdAlias_.value()] = plan.groupIdName();
    }

    // Propagate input→output key mappings so downstream matchers can use
    // original column names (e.g., "a" instead of "gk3"). Skip keys that
    // also appear as aggregate inputs — those pass through as-is.
    std::unordered_set<std::string> aggInputNames;
    for (const auto& input : plan.aggregationInputs()) {
      aggInputNames.insert(input->name());
    }
    for (const auto& info : plan.groupingKeyInfos()) {
      if (!aggInputNames.contains(info.input->name())) {
        newSymbols[info.input->name()] = info.output;
        for (const auto& [alias, input] : symbols) {
          if (input == info.input->name()) {
            newSymbols[alias] = info.output;
          }
        }
      }
    }

    // Propagate explicit key aliases for keys that overlap with aggregate
    // inputs (where automatic symbol propagation is skipped).
    for (const auto& [inputName, alias] : keyAliases_) {
      for (const auto& info : plan.groupingKeyInfos()) {
        if (info.input->name() == inputName) {
          newSymbols[alias] = info.output;
          break;
        }
      }
    }

    if (groupingSets_.has_value()) {
      const auto& planSets = plan.groupingSets();

      EXPECT_EQ(planSets.size(), groupingSets_->size());
      AXIOM_TEST_RETURN_IF_FAILURE

      for (auto i = 0; i < groupingSets_->size(); ++i) {
        const auto& expectedSet = (*groupingSets_)[i];
        const auto& actualSet = planSets[i];

        EXPECT_EQ(actualSet.size(), expectedSet.size())
            << "Grouping set " << i << " size mismatch";
        AXIOM_TEST_RETURN_IF_FAILURE

        for (auto j = 0; j < expectedSet.size(); ++j) {
          // Resolve input column name → output key name via groupingKeyInfos.
          auto expected = expectedSet[j];
          if (const auto it = symbols.find(expected); it != symbols.end()) {
            expected = it->second;
          }
          for (const auto& info : plan.groupingKeyInfos()) {
            if (info.input->name() == expected) {
              expected = info.output;
              break;
            }
          }
          EXPECT_EQ(actualSet[j], expected)
              << "Grouping set " << i << ", key " << j;
          AXIOM_TEST_RETURN_IF_FAILURE
        }
      }
    }

    if (aggregationInputs_.has_value()) {
      EXPECT_EQ(plan.aggregationInputs().size(), aggregationInputs_->size());
      AXIOM_TEST_RETURN_IF_FAILURE

      for (auto i = 0; i < aggregationInputs_->size(); ++i) {
        auto expected = parseExpr((*aggregationInputs_)[i]);
        if (!symbols.empty()) {
          expected = axiom::logical_plan::IExprRewriter::renameColumns(
              expected, symbols);
        }
        EXPECT_EQ(
            plan.aggregationInputs()[i]->toString(), expected->toString());
      }
      AXIOM_TEST_RETURN_IF_FAILURE
    }

    return MatchResult::success(std::move(newSymbols));
  }

 private:
  const std::optional<std::vector<std::vector<std::string>>> groupingSets_;
  const std::optional<std::vector<std::string>> aggregationInputs_;
  const std::optional<std::string> groupIdAlias_;
  const std::vector<std::pair<std::string, std::string>> keyAliases_;
};
#undef AXIOM_TEST_RETURN
#undef AXIOM_TEST_RETURN_IF_FAILURE
#undef AXIOM_TEST_RETURN_IF_FAILURE_VOID

} // namespace

PlanMatcherBuilder& PlanMatcherBuilder::tableScan() {
  VELOX_USER_CHECK_NULL(matcher_);
  matcher_ = std::make_shared<TableScanMatcher>();
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::tableScan(
    const std::string& tableName) {
  VELOX_USER_CHECK_NULL(matcher_);
  matcher_ = std::make_shared<TableScanMatcher>(tableName);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::tableScan(
    const std::string& tableName,
    const RowTypePtr& outputType) {
  VELOX_USER_CHECK_NULL(matcher_);
  matcher_ = std::make_shared<TableScanMatcher>(tableName, outputType);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::tableScan(
    const std::string& tableName,
    OnMatchCallback onMatch) {
  VELOX_USER_CHECK_NULL(matcher_);
  matcher_ = std::make_shared<TableScanMatcher>(tableName);
  matcher_->setOnMatch(std::move(onMatch));
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::hiveScan(
    const std::string& tableName,
    common::SubfieldFilters subfieldFilters,
    const std::string& remainingFilter,
    std::optional<double> sampleRate,
    OnMatchCallback onMatch) {
  VELOX_USER_CHECK_NULL(matcher_);
  matcher_ = std::make_shared<HiveScanMatcher>(
      tableName, std::move(subfieldFilters), remainingFilter, sampleRate);
  if (onMatch) {
    matcher_->setOnMatch(std::move(onMatch));
  }
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::values(OnMatchCallback onMatch) {
  VELOX_USER_CHECK_NULL(matcher_);
  matcher_ = std::make_shared<ValuesMatcher>();
  if (onMatch) {
    matcher_->setOnMatch(std::move(onMatch));
  }
  return *this;
}

namespace {
// Returns a row type's column names as aliases (by position) so downstream
// matchers can reference the columns by name rather than the
// optimizer-generated internal names.
std::vector<std::optional<std::string>> toAliases(const RowTypePtr& rowType) {
  std::vector<std::optional<std::string>> aliases;
  aliases.reserve(rowType->size());
  for (const auto& name : rowType->names()) {
    aliases.emplace_back(name);
  }
  return aliases;
}
} // namespace

PlanMatcherBuilder& PlanMatcherBuilder::values(const RowTypePtr& outputType) {
  VELOX_USER_CHECK_NULL(matcher_);
  matcher_ = std::make_shared<ValuesMatcher>(outputType);
  matcher_->setAliases(toAliases(outputType));
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::values(
    const std::vector<RowVectorPtr>& expected) {
  VELOX_USER_CHECK_NULL(matcher_);
  VELOX_USER_CHECK(
      !expected.empty(), "values() expects at least one RowVector");
  matcher_ = std::make_shared<ValuesMatcher>();

  matcher_->setOnMatch([expected](const PlanNodePtr& node) {
    velox::exec::test::assertEqualResults(
        expected, node->as<ValuesNode>()->values());
  });

  matcher_->setAliases(toAliases(expected.front()->rowType()));
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::stateSource(
    const std::string& stateName,
    bool delta) {
  VELOX_USER_CHECK_NULL(matcher_);
  matcher_ = std::make_shared<StateSourceMatcher>(
      stateName, delta, std::nullopt, std::vector<std::string>{});
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::stateSource(
    const std::string& stateName,
    bool delta,
    const std::vector<std::string>& columns) {
  VELOX_USER_CHECK_NULL(matcher_);
  std::vector<std::string> stateColumns;
  std::vector<std::string> aliases;
  stateColumns.reserve(columns.size());
  aliases.reserve(columns.size());
  for (const auto& column : columns) {
    auto [stateColumn, alias] = parseStateColumn(column);
    stateColumns.push_back(std::move(stateColumn));
    aliases.push_back(std::move(alias));
  }
  matcher_ = std::make_shared<StateSourceMatcher>(
      stateName, delta, std::move(stateColumns), std::move(aliases));
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::stateHashJoin(
    const std::vector<std::string>& probeKeys) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<StateHashJoinMatcher>(matcher_, probeKeys);
  return *this;
}

FixedPointMatch& FixedPointMatch::outputState(
    bool append,
    PlanMatcherBuilder initialPlan) {
  states_.push_back(
      {.name = outputStateEntry_,
       .append = append,
       .initialPlan = initialPlan.build()});
  return *this;
}

FixedPointMatch& FixedPointMatch::hashTableState(
    PlanMatcherBuilder initialPlan) {
  hashTableStates_.push_back(initialPlan.build());
  return *this;
}

FixedPointMatch& FixedPointMatch::vectorState(
    std::string alias,
    PlanMatcherBuilder initialPlan) {
  vectorStates_.emplace_back(std::move(alias), initialPlan.build());
  return *this;
}

FixedPointMatch& FixedPointMatch::plan(PlanMatcherBuilder body) {
  VELOX_CHECK_NULL(
      body_, "FixedPointMatch::plan matches the whole body; call it once");
  body_ = body.build();
  return *this;
}

FixedPointMatch& FixedPointMatch::convergeOnEmpty(Convergence assertions) {
  stopWhenDeltaEmpty_ = true;
  errorWhenMaxIterationReached_ = assertions.failAtBound.value_or(true);
  maxIterations_ = assertions.maxIterations;
  return *this;
}

FixedPointMatch& FixedPointMatch::converge(
    PlanMatcherBuilder convergence,
    Convergence assertions) {
  convergence_ = convergence.build();
  errorWhenMaxIterationReached_ = assertions.failAtBound.value_or(true);
  maxIterations_ = assertions.maxIterations;
  return *this;
}

FixedPointMatch& FixedPointMatch::convergeOnWorkerZero(
    PlanMatcherBuilder convergence,
    Convergence assertions) {
  workerZeroVerdict_ = convergence.build();
  errorWhenMaxIterationReached_ = assertions.failAtBound.value_or(true);
  maxIterations_ = assertions.maxIterations;
  return *this;
}

FixedPointMatch& FixedPointMatch::outputOnWorkerZero() {
  outputOnWorkerZero_ = true;
  return *this;
}

FixedPointMatch& FixedPointMatch::convergeOnEmptyEverywhere(
    Convergence assertions) {
  stopWhenEmptyEverywhere_ = true;
  errorWhenMaxIterationReached_ = assertions.failAtBound.value_or(true);
  maxIterations_ = assertions.maxIterations;
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::fixedPoint() {
  VELOX_USER_CHECK_NULL(matcher_);
  matcher_ = std::make_shared<FixedPointMatcher>();
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::fixedPoint(FixedPointMatch match) {
  VELOX_USER_CHECK_NULL(matcher_);
  matcher_ = std::make_shared<FixedPointMatcher>(std::move(match));
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::filter() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<FilterMatcher>(matcher_);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::filter(
    const std::string& predicate,
    const parse::ParseOptions& options) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<FilterMatcher>(matcher_, predicate, options);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::project() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<ProjectMatcher>(matcher_);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::project(OnMatchCallback onMatch) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<ProjectMatcher>(matcher_);
  matcher_->setOnMatch(std::move(onMatch));
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::project(
    const std::vector<std::string>& expressions,
    const parse::ParseOptions& options) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<ProjectMatcher>(matcher_, expressions, options);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::parallelProject() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<ParallelProjectMatcher>(matcher_);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::parallelProject(
    const std::vector<std::string>& expressions) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<ParallelProjectMatcher>(matcher_, expressions);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::unnest() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<PlanMatcherImpl<UnnestNode>>(matcher_);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::unnest(
    const std::vector<std::string>& replicateExprs,
    const std::vector<std::string>& unnestExprs,
    const std::optional<std::string>& ordinalityName) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<UnnestMatcher>(
      matcher_, replicateExprs, unnestExprs, ordinalityName);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::distinct() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<DistinctMatcher>(matcher_);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::aggregation() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<AggregationMatcher>(matcher_);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::singleAggregation() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<AggregationMatcher>(
      matcher_,
      AggregationNode::Step::kSingle,
      /*expectPreGrouped=*/false);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::singleAggregation(
    const std::vector<std::string>& groupingKeys,
    const std::vector<std::string>& aggregates) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<AggregationMatcher>(
      matcher_,
      AggregationNode::Step::kSingle,
      groupingKeys,
      aggregates,
      /*expectPreGrouped=*/false);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::partialAggregation() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<AggregationMatcher>(
      matcher_, AggregationNode::Step::kPartial);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::partialAggregation(
    const std::vector<std::string>& groupingKeys,
    const std::vector<std::string>& aggregates) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<AggregationMatcher>(
      matcher_, AggregationNode::Step::kPartial, groupingKeys, aggregates);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::finalAggregation() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<AggregationMatcher>(
      matcher_, AggregationNode::Step::kFinal);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::finalAggregation(
    const std::vector<std::string>& groupingKeys,
    const std::vector<std::string>& aggregates) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<AggregationMatcher>(
      matcher_, AggregationNode::Step::kFinal, groupingKeys, aggregates);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::streamingAggregation() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<AggregationMatcher>(
      matcher_,
      AggregationNode::Step::kSingle,
      /*expectPreGrouped=*/true);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::streamingAggregation(
    const std::vector<std::string>& groupingKeys,
    const std::vector<std::string>& aggregates) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<AggregationMatcher>(
      matcher_,
      AggregationNode::Step::kSingle,
      groupingKeys,
      aggregates,
      /*expectPreGrouped=*/true);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::hashJoin(
    PlanMatcherBuilder rightMatcher) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<HashJoinMatcher>(matcher_, rightMatcher.build());
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::hashJoin(
    PlanMatcherBuilder rightMatcher,
    JoinType joinType,
    const HashJoinDetails& details) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<HashJoinMatcher>(
      matcher_, rightMatcher.build(), joinType, details);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::indexLookupJoin(
    PlanMatcherBuilder lookupMatcher,
    JoinType joinType,
    const std::vector<std::string>& keys,
    std::optional<std::string> filter) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<IndexLookupJoinMatcher>(
      matcher_, lookupMatcher.build(), joinType, keys, std::move(filter));
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::vectorSearchJoin(
    PlanMatcherBuilder rightMatcher,
    JoinType joinType,
    const std::vector<std::string>& keys,
    const std::string& embedding,
    const std::string& index,
    int64_t k) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<VectorSearchJoinMatcher>(
      matcher_, rightMatcher.build(), joinType, keys, embedding, index, k);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::nestedLoopJoin(
    PlanMatcherBuilder rightMatcher,
    JoinType joinType,
    std::optional<std::string> joinCondition) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<NestedLoopJoinMatcher>(
      matcher_, rightMatcher.build(), joinType, std::move(joinCondition));
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::localPartition() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<PlanMatcherImpl<LocalPartitionNode>>(matcher_);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::localGather() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<LocalPartitionTypeMatcher>(
      matcher_, LocalPartitionNode::Type::kGather);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::localPartition(
    const std::vector<std::string>& partitionKeys) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<LocalPartitionTypeMatcher>(
      matcher_, LocalPartitionNode::Type::kRepartition, partitionKeys);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::localPartition(
    const std::vector<std::string>& partitionKeys,
    std::shared_ptr<const axiom::connector::PartitionType> partitionType) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  VELOX_USER_CHECK_NOT_NULL(partitionType);
  matcher_ = std::make_shared<LocalPartitionTypeMatcher>(
      matcher_,
      LocalPartitionNode::Type::kRepartition,
      partitionKeys,
      std::move(partitionType));
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::localPartition(
    std::initializer_list<PlanMatcherBuilder> sources) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  std::vector<std::shared_ptr<PlanMatcher>> sourceMatchers{matcher_};
  for (const auto& source : sources) {
    sourceMatchers.push_back(source.build());
  }
  matcher_ = std::make_shared<PlanMatcherImpl<LocalPartitionNode>>(
      std::move(sourceMatchers));
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::localMerge() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<PlanMatcherImpl<LocalMergeNode>>(matcher_);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::localMerge(
    const std::vector<std::string>& ordering) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<LocalMergeMatcher>(matcher_, ordering);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::exchange() {
  VELOX_USER_CHECK_NULL(matcher_);
  matcher_ = std::make_shared<PlanMatcherImpl<ExchangeNode>>();
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::shuffle() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<ShuffleBoundaryMatcher>(matcher_);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::partitionedOutputSingle() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<PartitionedOutputMatcher>(
      matcher_, PartitionedOutputNode::Kind::kPartitioned, 1);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::partitionedOutputSingle(
    const ShuffleOptions& shuffleOptions) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<PartitionedOutputMatcher>(
      matcher_, PartitionedOutputNode::Kind::kPartitioned, 1, shuffleOptions);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::shuffle(
    const std::vector<std::string>& keys,
    bool replicateNullsAndAny) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<ShuffleBoundaryMatcher>(
      matcher_, ShuffleType::kPartitioned, keys, replicateNullsAndAny);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::shuffle(
    const std::vector<std::string>& keys,
    const ShuffleOptions& shuffleOptions,
    bool replicateNullsAndAny) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<ShuffleBoundaryMatcher>(
      matcher_,
      ShuffleType::kPartitioned,
      keys,
      replicateNullsAndAny,
      std::nullopt,
      shuffleOptions);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::shuffle(
    const std::vector<std::string>& keys,
    StageType producer) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<ShuffleBoundaryMatcher>(
      matcher_, ShuffleType::kPartitioned, keys, std::nullopt, producer);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::shuffleMerge() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ =
      std::make_shared<ShuffleBoundaryMatcher>(matcher_, ShuffleType::kOrdered);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::shuffleMerge(StageType producer) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<ShuffleBoundaryMatcher>(
      matcher_,
      ShuffleType::kOrdered,
      std::vector<std::string>{},
      std::nullopt,
      producer);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::shuffleMerge(
    const std::vector<std::string>& ordering) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<ShuffleBoundaryMatcher>(
      matcher_, ShuffleType::kOrdered, ordering);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::broadcast(
    std::optional<StageType> producer) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<ShuffleBoundaryMatcher>(
      matcher_,
      ShuffleType::kBroadcast,
      std::vector<std::string>{},
      std::nullopt,
      producer);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::arbitrary(
    std::optional<StageType> producer) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<ShuffleBoundaryMatcher>(
      matcher_,
      ShuffleType::kArbitrary,
      std::vector<std::string>{},
      std::nullopt,
      producer);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::gather(
    std::optional<StageType> producer) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  VELOX_USER_CHECK(
      producer != StageType::kSingle && producer != StageType::kCoordinator,
      "A gather collapses multiple producer tasks to one; a single-task "
      "producer (kSingle / kCoordinator) indicates a redundant funnel");
  matcher_ = std::make_shared<ShuffleBoundaryMatcher>(
      matcher_,
      ShuffleType::kGather,
      std::vector<std::string>{},
      std::nullopt,
      producer);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::gather(
    const ShuffleOptions& shuffleOptions) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<ShuffleBoundaryMatcher>(
      matcher_,
      ShuffleType::kGather,
      std::vector<std::string>{},
      std::nullopt,
      std::nullopt,
      shuffleOptions);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::limit() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<LimitMatcher>(matcher_);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::partialLimit(
    int64_t offset,
    int64_t count) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<LimitMatcher>(matcher_, offset, count, true);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::finalLimit(
    int64_t offset,
    int64_t count) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<LimitMatcher>(matcher_, offset, count, false);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::localLimit(
    int64_t offset,
    int64_t count) {
  return partialLimit(0, offset + count)
      .localPartition()
      .finalLimit(offset, count);
}

PlanMatcherBuilder& PlanMatcherBuilder::distributedLimit(
    int64_t offset,
    int64_t count) {
  return localLimit(0, offset + count).gather().finalLimit(offset, count);
}

PlanMatcherBuilder& PlanMatcherBuilder::topN() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<TopNMatcher>(matcher_);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::topN(int64_t count) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<TopNMatcher>(matcher_, count);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::topN(
    int64_t count,
    const std::vector<std::string>& ordering) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<TopNMatcher>(matcher_, count, ordering);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::orderBy() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<OrderByMatcher>(matcher_);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::partialOrderBy(
    const std::vector<std::string>& ordering) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ =
      std::make_shared<OrderByMatcher>(matcher_, ordering, /*partial=*/true);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::orderBy(
    const std::vector<std::string>& ordering) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<OrderByMatcher>(matcher_, ordering);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::tableWrite() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<PlanMatcherImpl<TableWriteNode>>(matcher_);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::tableWrite(
    const std::vector<std::string>& columnNames) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ =
      std::make_shared<TableWriteColumnNamesMatcher>(matcher_, columnNames);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::tableWriteMerge() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<PlanMatcherImpl<TableWriteMergeNode>>(matcher_);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::observe(
    const std::vector<std::string>& aggregates) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<ObserveMatcher>(matcher_, aggregates);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::enforceSingleRow() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<PlanMatcherImpl<EnforceSingleRowNode>>(matcher_);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::assignUniqueId() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<PlanMatcherImpl<AssignUniqueIdNode>>(matcher_);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::assignUniqueId(
    const std::string& alias) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<AssignUniqueIdMatcher>(matcher_, alias);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::aliases(
    const std::vector<std::optional<std::string>>& aliases) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  std::unordered_set<std::string> seen;
  for (const auto& alias : aliases) {
    if (alias.has_value()) {
      VELOX_USER_CHECK(
          seen.insert(*alias).second,
          "Duplicate alias in PlanMatcherBuilder::aliases(): {}",
          *alias);
    }
  }
  matcher_->setAliases(aliases);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::enforceDistinct() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<PlanMatcherImpl<EnforceDistinctNode>>(matcher_);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::enforceDistinct(
    const std::vector<std::string>& distinctKeys) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<EnforceDistinctMatcher>(matcher_, distinctKeys);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::inference(const std::string& call) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<InferenceMatcher>(matcher_, call);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::pythonCall(
    const std::vector<std::string>& calls,
    const PythonCallDetails& details) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<PythonCallMatcher>(matcher_, calls, details);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::window() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<WindowMatcher>(matcher_);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::window(
    const std::vector<std::string>& windowExprs) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<WindowMatcher>(matcher_, windowExprs);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::rowNumber() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<RowNumberMatcher>(
      matcher_, std::vector<std::string>{}, std::nullopt);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::rowNumber(
    const std::vector<std::string>& partitionKeys,
    std::optional<int32_t> limit) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<RowNumberMatcher>(matcher_, partitionKeys, limit);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::topNRowNumber() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<PlanMatcherImpl<TopNRowNumberNode>>(matcher_);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::topNRowNumber(
    const std::vector<std::string>& partitionKeys,
    const std::vector<std::string>& sortingKeys,
    int32_t limit,
    bool rankColumn) {
  return topNRank(
      partitionKeys,
      sortingKeys,
      limit,
      TopNRowNumberNode::RankFunction::kRowNumber,
      rankColumn);
}

PlanMatcherBuilder& PlanMatcherBuilder::topNRank(
    const std::vector<std::string>& partitionKeys,
    const std::vector<std::string>& sortingKeys,
    int32_t limit,
    TopNRowNumberNode::RankFunction function,
    bool rankColumn) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<TopNRowNumberMatcher>(
      matcher_,
      partitionKeys,
      sortingKeys,
      limit,
      function,
      rankColumn,
      /*partial=*/false);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::partialTopNRowNumber(
    const std::vector<std::string>& partitionKeys,
    const std::vector<std::string>& sortingKeys,
    int32_t limit) {
  return partialTopNRank(
      partitionKeys,
      sortingKeys,
      limit,
      TopNRowNumberNode::RankFunction::kRowNumber);
}

PlanMatcherBuilder& PlanMatcherBuilder::partialTopNRank(
    const std::vector<std::string>& partitionKeys,
    const std::vector<std::string>& sortingKeys,
    int32_t limit,
    TopNRowNumberNode::RankFunction function) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<TopNRowNumberMatcher>(
      matcher_,
      partitionKeys,
      sortingKeys,
      limit,
      function,
      /*rankColumn=*/false,
      /*partial=*/true);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::distributedMarkDistinct(
    const std::vector<std::string>& keys,
    const std::vector<std::string>& markerAliases) {
  shuffle();
  if (localExchanges_) {
    localPartition(keys);
  }
  return markDistinct(keys, markerAliases);
}

PlanMatcherBuilder& PlanMatcherBuilder::multiThreaded(bool enabled) {
  localExchanges_ = enabled;
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::localAggregation(
    const std::vector<std::string>& groupingKeys,
    const std::vector<std::string>& aggregates) {
  partialAggregation(groupingKeys, aggregates);
  if (groupingKeys.empty()) {
    localGather();
  } else {
    localPartition(groupingKeys);
  }
  return finalAggregation();
}

PlanMatcherBuilder& PlanMatcherBuilder::distributedAggregation(
    const std::vector<std::string>& groupingKeys,
    const std::vector<std::string>& aggregates,
    const std::optional<ShuffleOptions>& shuffleOptions) {
  partialAggregation(groupingKeys, aggregates);
  matcher_ = std::make_shared<ShuffleBoundaryMatcher>(
      matcher_,
      groupingKeys.empty() ? ShuffleType::kGather : ShuffleType::kPartitioned,
      groupingKeys,
      groupingKeys.empty() ? std::nullopt : std::optional<bool>(false),
      std::nullopt,
      shuffleOptions);
  if (groupingKeys.empty()) {
    if (localExchanges_) {
      localGather();
    }
  } else {
    if (localExchanges_) {
      localPartition(groupingKeys);
    }
  }
  return finalAggregation();
}

PlanMatcherBuilder& PlanMatcherBuilder::distributedOrderBy(
    const std::vector<std::string>& ordering) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<OrderByMatcher>(
      matcher_, ordering, /*partial=*/localExchanges_);
  if (localExchanges_) {
    localMerge(ordering);
  }
  return shuffleMerge(ordering);
}

PlanMatcherBuilder& PlanMatcherBuilder::distributedSingleAggregation(
    const std::vector<std::string>& groupingKeys,
    const std::vector<std::string>& aggregates) {
  if (groupingKeys.empty()) {
    gather();
    if (localExchanges_) {
      localGather();
    }
  } else {
    shuffle(groupingKeys);
    if (localExchanges_) {
      localPartition(groupingKeys);
    }
  }
  return singleAggregation(groupingKeys, aggregates);
}

PlanMatcherBuilder& PlanMatcherBuilder::markDistinct() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<PlanMatcherImpl<MarkDistinctNode>>(matcher_);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::markDistinct(
    const std::vector<std::string>& distinctKeys,
    const std::vector<std::string>& markerAliases) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<MarkDistinctMatcher>(
      matcher_, distinctKeys, markerAliases);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::groupId(
    const std::vector<std::vector<std::string>>& groupingSets,
    const std::vector<std::string>& aggregationInputs,
    const std::string& groupIdAlias,
    const std::vector<std::pair<std::string, std::string>>& keyAliases) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<GroupIdMatcher>(
      matcher_, groupingSets, aggregationInputs, groupIdAlias, keyAliases);
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::bucketed() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<BucketedAssertionMatcher>(
      matcher_,
      [](const Stage& /*fragment*/,
         const axiom::optimizer::FragmentScans& scans) {
        EXPECT_FALSE(scans.groupedScans.empty())
            << "fragment does not run grouped";
      });
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::notBucketed() {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<BucketedAssertionMatcher>(
      matcher_,
      [](const Stage& /*fragment*/,
         const axiom::optimizer::FragmentScans& scans) {
        EXPECT_TRUE(scans.groupedScans.empty())
            << "fragment runs grouped over " << scans.groupedScans.size()
            << " nodes";
      });
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::fragment(FragmentDetails details) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  // Zero holds for every non-bucketed plan, so it asserts nothing.
  if (details.bucketedScans.has_value()) {
    VELOX_USER_CHECK_GT(details.bucketedScans.value(), 0);
  }
  matcher_ = std::make_shared<BucketedAssertionMatcher>(
      matcher_,
      [details](
          const Stage& fragment,
          const axiom::optimizer::FragmentScans& fragmentScans) {
        if (details.width.has_value()) {
          ASSERT_TRUE(fragment.numRemotePartitions.has_value())
              << "fragment numRemotePartitions is not set";
          EXPECT_EQ(*fragment.numRemotePartitions, details.width.value())
              << "fragment numRemotePartitions";
        }
        if (!details.bucketedScans.has_value()) {
          return;
        }
        EXPECT_EQ(
            fragmentScans.groupedScans.size(),
            static_cast<size_t>(details.bucketedScans.value()))
            << "bucketed scans";
      });
  return *this;
}

PlanMatcherBuilder& PlanMatcherBuilder::output(StageType type) {
  VELOX_USER_CHECK_NOT_NULL(matcher_);
  matcher_ = std::make_shared<BucketedAssertionMatcher>(
      matcher_,
      [type](
          const Stage& fragment,
          const axiom::optimizer::FragmentScans& /*scans*/) {
        EXPECT_EQ(fragment.type, type) << "output fragment type";
      });
  return *this;
}

bool PlanMatcher::match(const axiom::optimizer::MultiFragmentPlan& plan) const {
  const auto& fragments = plan.stages();
  EXPECT_FALSE(fragments.empty()) << "MultiFragmentPlan has no fragments";
  if (testing::Test::HasNonfatalFailure()) {
    return false;
  }

  // Count shuffle boundaries in the matcher using the virtual method.
  const int32_t numShuffles = this->shuffleBoundaryCount();

  // Expected: N shuffle boundaries = N+1 fragments.
  const int32_t expectedFragments = numShuffles + 1;
  EXPECT_EQ(static_cast<int32_t>(fragments.size()), expectedFragments)
      << "Expected " << expectedFragments << " fragments for " << numShuffles
      << " shuffle boundaries, but got " << fragments.size();
  if (testing::Test::HasNonfatalFailure()) {
    return false;
  }

  // Build mapping from fragment id to fragment index.
  std::unordered_map<int32_t, int32_t> fragmentIdToIndex;
  for (int32_t i = 0; i < fragments.size(); ++i) {
    fragmentIdToIndex[fragments[i].id] = i;
  }

  const auto& rootFragment = plan.stagePlan().root();

  // Set up the distributed match context.
  DistributedMatchContext context{
      &fragments, &rootFragment, &fragmentIdToIndex, &plan};

  // Match the root fragment against the matcher.
  return this->match(rootFragment.plan, {}, &context).match;
}

} // namespace facebook::velox::core

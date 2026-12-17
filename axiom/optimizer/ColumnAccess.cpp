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

#include "axiom/optimizer/ColumnAccess.h"

#include "axiom/optimizer/AppendAll.h"
#include "axiom/optimizer/Domain.h"
#include "axiom/optimizer/FunctionRegistry.h"
#include "axiom/optimizer/NodeVisitor.h"
#include "axiom/optimizer/PlanUtils.h"

namespace facebook::axiom::optimizer {

namespace {

// A dereference selector is an ordinal by the time it reaches here. The step
// names the field, unless the field has no name or an earlier field has the
// same name. Then it reads the field by position.
Step fieldStep(ExprCP base, const velox::Variant& selector) {
  const int32_t ordinal = selector.value<velox::TypeKind::INTEGER>();
  const auto& rowType = base->value().type->asRow();
  const auto& name = rowType.nameOf(ordinal);
  if (!name.empty() && rowType.getChildIdx(name) == ordinal) {
    return {.kind = StepKind::kField, .field = toName(name)};
  }
  return {.kind = StepKind::kField, .id = ordinal};
}

// Fills in a subscript's key, or marks the step as reaching every entry when
// the key has a type no subfield can name.
void setKey(Step& step, const velox::Variant& key) {
  if (key.isNull()) {
    step.allFields = true;
    return;
  }
  switch (key.kind()) {
    case velox::TypeKind::VARCHAR:
      step.field = toName(key.value<velox::TypeKind::VARCHAR>());
      return;
    case velox::TypeKind::BIGINT:
    case velox::TypeKind::INTEGER:
    case velox::TypeKind::SMALLINT:
    case velox::TypeKind::TINYINT:
      step.id = integerValue(&key);
      return;
    default:
      step.allFields = true;
  }
}

// A step that reaches every entry says nothing once nothing follows it: the
// level it stands for is read in full either way. Dropping it lets a path that
// is nothing but wildcards reduce to the whole column.
void dropTrailingWildcards(std::vector<Step>& steps) {
  while (!steps.empty() && steps.back().allFields) {
    steps.pop_back();
  }
}

// Splits 'tail' by its leading field step, so each argument of a constructed
// row is visited with the paths read from the field it supplies. A path that
// does not start with a field reads the row itself, which reads every
// argument whole.
template <typename Func>
void forEachArgumentField(const Call& call, const PathSet& tail, Func func) {
  const auto byField =
      ColumnAccess::pathsByField(tail, call.value().type->asRow());
  if (!byField.has_value()) {
    for (ExprCP arg : call.args()) {
      func(arg, PathSet{});
    }
    return;
  }

  for (const auto& [ordinal, paths] : *byField) {
    func(call.args()[ordinal], paths);
  }
}

bool isPositionalField(const Step& step) {
  return step.kind == StepKind::kField && step.field == nullptr;
}

// True if a path in 'paths' other than 'nullCheck' reads some part of the
// value 'nullCheck' checks. With 'nullCheck' = [1] IS NULL:
//  - [1], [1].a and [*].a read part of it.
//  - [] reads all of it.
//  - [2].a does not, and neither does [] IS NULL.
bool readsPartOf(const PathSet& paths, PathCP nullCheck) {
  const auto checked = std::span<const Step>(nullCheck->steps())
                           .first(nullCheck->steps().size() - 1);
  bool found{false};
  paths.forEachPath([&](PathCP path) {
    if (found || path == nullCheck) {
      return;
    }
    auto steps = std::span<const Step>(path->steps());
    const bool pathIsCheck = path->isNullCheck();
    if (pathIsCheck) {
      steps = steps.first(steps.size() - 1);
    }
    if (steps.size() < checked.size() && pathIsCheck) {
      return;
    }
    const size_t numCompared = std::min(steps.size(), checked.size());
    for (size_t i = 0; i < numCompared; ++i) {
      if (!(steps[i] == checked[i]) && !steps[i].allFields) {
        return;
      }
    }
    found = true;
  });
  return found;
}

} // namespace

void ColumnAccess::add(ExprCP expr) {
  std::vector<Step> steps;
  // An empty tail means the reader takes the whole result.
  const PathSet wholeResult;
  addSteps(expr, steps, wholeResult);
}

void ColumnAccess::addProducing(ExprCP expr, ColumnCP resultColumn) {
  const auto it = byColumn_.find(resultColumn);
  if (it == byColumn_.end()) {
    // Nothing above narrowed the result, so the expression is read whole.
    add(expr);
    return;
  }
  // Copied, not referenced: the walk inserts into 'byColumn_', which can
  // rehash and move the set this came from.
  const PathSet tail = it->second;
  std::vector<Step> steps;
  addSteps(expr, steps, tail);
}

void ColumnAccess::addAll(const ExprVector& exprs) {
  for (ExprCP expr : exprs) {
    add(expr);
  }
}

PathSet ColumnAccess::subfieldsOf(ColumnCP column) const {
  const auto it = byColumn_.find(column);
  if (it == byColumn_.end()) {
    return PathSet{};
  }
  PathSet paths;
  auto addPath = [&](std::span<const Step> steps) {
    std::vector<Step> prefix(
        steps.begin(), std::ranges::find_if(steps, isPositionalField));
    dropTrailingWildcards(prefix);
    paths.add(toPath(prefix)->id());
  };

  std::vector<PathCP> nullChecks;
  it->second.forEachPath([&](PathCP path) {
    if (path->isNullCheck()) {
      nullChecks.push_back(path);
    } else {
      addPath(path->steps());
    }
  });
  for (PathCP nullCheck : nullChecks) {
    if (!readsPartOf(it->second, nullCheck)) {
      addPath(
          std::span<const Step>(nullCheck->steps())
              .first(nullCheck->steps().size() - 1));
    }
  }
  Path::subfieldSkyline(paths);
  Path::dropCoveredByWildcards(paths);
  return paths;
}

std::optional<PathSet> ColumnAccess::recordedPaths(ColumnCP column) const {
  const auto it = byColumn_.find(column);
  if (it == byColumn_.end()) {
    return std::nullopt;
  }
  return it->second;
}

std::optional<folly::F14FastMap<int32_t, PathSet>> ColumnAccess::pathsByField(
    const PathSet& paths,
    const velox::RowType& rowType) {
  folly::F14FastMap<int32_t, PathSet> byField;
  bool wholeRow = false;
  paths.forEachPath([&](PathCP path) {
    const auto& steps = path->steps();
    if (steps.empty() || steps.front().kind != StepKind::kField) {
      wholeRow = true;
      return;
    }
    byField[steps.front().fieldIndex(rowType)].add(
        toPath(std::span<const Step>(steps).subspan(1))->id());
  });
  if (wholeRow) {
    return std::nullopt;
  }
  return byField;
}

void ColumnAccess::addSteps(
    ExprCP expr,
    std::vector<Step>& steps,
    const PathSet& tail) {
  if (expr->is(PlanType::kColumnExpr)) {
    addColumn(expr->as<Column>(), steps, tail);
    return;
  }

  if (!expr->is(PlanType::kCallExpr) && !expr->is(PlanType::kAggregateExpr) &&
      !expr->is(PlanType::kWindowExpr)) {
    addWhole(expr);
    return;
  }

  const auto* call = expr->as<Call>();
  if (call->isRowConstructor() && addRowConstructor(call, steps, tail)) {
    return;
  }

  if (addPathStep(call, steps, tail)) {
    return;
  }

  if (call->name() == queryCtx()->functionNames().isNull) {
    std::vector<Step> nullCheck{{.kind = StepKind::kIsNull}};
    addSteps(call->args()[0], nullCheck, PathSet{});
    return;
  }

  if (addMapOperator(call, steps, tail)) {
    return;
  }

  if (addCast(call, steps, tail)) {
    return;
  }

  addCallInputs(call);
}

namespace {

// Calls 'func' with each path read from the expression 'steps' lead to:
// 'steps' reversed, followed by each path in 'tail'.
template <typename Func>
void forEachPathRead(
    const std::vector<Step>& steps,
    const PathSet& tail,
    Func func) {
  const std::vector<Step> prefix(steps.rbegin(), steps.rend());
  auto extendedBy = [&](std::span<const Step> suffix) {
    std::vector<Step> full = prefix;
    full.insert(full.end(), suffix.begin(), suffix.end());
    dropTrailingWildcards(full);
    func(toPath(full));
  };

  if (tail.empty()) {
    extendedBy({});
    return;
  }
  tail.forEachPath([&](PathCP suffix) { extendedBy(suffix->steps()); });
}

} // namespace

void ColumnAccess::addColumn(
    ColumnCP column,
    const std::vector<Step>& steps,
    const PathSet& tail) {
  PathSet& paths = byColumn_[column];
  forEachPathRead(steps, tail, [&](PathCP path) { paths.add(path->id()); });
}

bool ColumnAccess::addRowConstructor(
    const Call* call,
    std::vector<Step>& steps,
    const PathSet& tail) {
  // Reading field 'i' of a constructed row reads the argument that supplies
  // it. The field step arrives in 'tail' when a projection produced the row,
  // and in 'steps' when the row is dereferenced where it is built.
  if (!steps.empty() && steps.back().kind == StepKind::kField) {
    const auto ordinal = steps.back().fieldIndex(call->value().type->asRow());
    Step field = steps.back();
    steps.pop_back();
    addSteps(call->args()[ordinal], steps, tail);
    steps.push_back(field);
    return true;
  }

  if (!tail.empty()) {
    // 'tail' is read from the row this call builds, so its leading field step
    // selects an argument. A path in 'steps' would sit between the two and
    // change what the field names.
    VELOX_CHECK(
        steps.empty(),
        "Row constructor reached with both a path to it and paths from it");
    forEachArgumentField(*call, tail, [&](ExprCP arg, const PathSet& rest) {
      addSteps(arg, steps, rest);
    });
    return true;
  }

  return false;
}

bool ColumnAccess::addPathStep(
    const Call* call,
    std::vector<Step>& steps,
    const PathSet& tail) {
  if (!call->isSubfieldStep()) {
    return false;
  }
  // element_at reads the same entries as a subscript, so both record a
  // subscript step.
  const bool isDereference = call->name() == SpecialFormCallNames::kDereference;

  ExprCP operand = call->args()[0];

  Step step;
  if (call->args()[1]->isLiteral()) {
    const auto& key = call->literalAt(1);
    if (isDereference) {
      step = fieldStep(operand, key);
    } else {
      step = {.kind = StepKind::kSubscript};
      setKey(step, key);
      // A non-positive array index counts from the end of the array, which no
      // prefix bound can express, and Velox rejects it outright. Reading every
      // element is the only sound answer.
      if (operand->value().type->isArray() && !step.allFields && step.id <= 0) {
        step.allFields = true;
        // The key no longer selects anything, and leaving it set would make
        // two steps that mean the same thing intern as different paths.
        step.id = 0;
      }
    }
  } else if (!isDereference) {
    // A key computed at run time selects no entry, so every entry at this
    // level is read; anything below it still prunes. The key expression is a
    // read of its own.
    step = {.kind = StepKind::kSubscript, .allFields = true};
    add(call->args()[1]);
  } else {
    return false;
  }

  steps.push_back(step);
  addSteps(operand, steps, tail);
  steps.pop_back();
  return true;
}

namespace {

using MapOperator = FunctionMetadata::MapOperator;

// A set of map keys, as the subscript steps that read them. Unset means any
// key.
using KeySet = std::optional<std::vector<Step>>;

// Adds the step reading 'key' to 'keys'. Returns false for a key a subfield
// cannot name, such as a REAL. A null key matches no entry and adds nothing.
bool addKey(const velox::Variant& key, std::vector<Step>& keys) {
  if (key.isNull()) {
    return true;
  }
  Step step{.kind = StepKind::kSubscript};
  setKey(step, key);
  if (step.allFields) {
    return false;
  }
  keys.push_back(step);
  return true;
}

KeySet keysOfArray(const velox::Variant& array) {
  std::vector<Step> keys;
  for (const auto& element : array.array()) {
    if (!addKey(element, keys)) {
      return std::nullopt;
    }
  }
  return keys;
}

// Returns the keys for which the predicate in 'lambda', which takes a map's
// key and value, can be true. Returns nothing if they are not a finite set of
// constants.
KeySet keysAccepted(const Lambda& lambda) {
  const auto domain = Domain::valuesAccepted(lambda.body(), lambda.args()[0]);
  if (!domain.has_value()) {
    return std::nullopt;
  }
  std::vector<Step> keys;
  for (const auto& range : domain->ranges()) {
    if (!range.isSingleValue() || !addKey(range.low()->value, keys)) {
      return std::nullopt;
    }
  }
  return keys;
}

// Returns the keys a filter keeps, as its argument at 'filterArg' names them.
// Returns nothing if that argument does not name a finite set of constants.
// 'keyType' is the key type of the filter's map.
KeySet boundKeys(
    const Call& call,
    const MapOperator& mapOperator,
    const velox::Type& keyType) {
  if (!mapOperator.filterArg.has_value()) {
    return std::nullopt;
  }

  ExprCP arg = call.args()[*mapOperator.filterArg];
  if (arg->is(PlanType::kLambdaExpr)) {
    return keysAccepted(*arg->as<Lambda>());
  }

  if (!arg->isLiteral()) {
    return std::nullopt;
  }
  const auto& value = arg->as<Literal>()->literal();
  if (*arg->value().type == keyType) {
    std::vector<Step> keys;
    if (!addKey(value, keys)) {
      return std::nullopt;
    }
    return keys;
  }
  return value.isNull() ? std::nullopt : keysOfArray(value);
}

// True if the lambda at 'filterArg' reads its value parameter. Only then does
// the filter need each value whole. A read of any part of a value still tells
// whether the value is null.
bool lambdaReadsValues(const Call& call, const MapOperator& mapOperator) {
  if (!mapOperator.filterArg.has_value()) {
    return false;
  }
  ExprCP arg = call.args()[*mapOperator.filterArg];
  if (!arg->is(PlanType::kLambdaExpr)) {
    return false;
  }
  const auto* lambda = arg->as<Lambda>();
  return lambda->body()->columns().contains(lambda->args()[1]);
}

} // namespace

bool ColumnAccess::addMapOperator(
    const Call* call,
    const std::vector<Step>& steps,
    const PathSet& tail) {
  const auto* metadata = call->metadata();
  if (metadata == nullptr || !metadata->mapOperator.has_value()) {
    return false;
  }
  const auto& mapOperator = metadata->mapOperator.value();

  // Handles each path read from the result once, so a subexpression shared
  // by several maps is walked once for each distinct path.
  std::vector<PathCP> newPaths;
  forEachPathRead(steps, tail, [&](PathCP path) {
    if (mapOperatorPathsAdded_.emplace(call, path).second) {
      newPaths.push_back(path);
    }
  });
  if (newPaths.empty()) {
    return true;
  }

  const auto maps = mapOperator.mapArgs(call->name(), call->argTypes());

  // Paths name keys, so an empty set of keys reads every key.
  const bool isFilter = mapOperator.kind == MapOperator::Kind::kFilter;
  KeySet bound = isFilter
      ? boundKeys(
            *call,
            mapOperator,
            *call->args()[maps.front()]->value().type->childAt(0))
      : std::nullopt;
  if (bound.has_value() && bound->empty()) {
    bound.reset();
  }

  // The paths to read from each map, as steps outermost first. A path below
  // the key is kept when the entries pass through unchanged.
  const bool keepsValues = mapOperator.kind == MapOperator::Kind::kUnion ||
      (isFilter && !lambdaReadsValues(*call, mapOperator));
  std::vector<std::vector<Step>> mapPaths;
  auto addMapPath = [&](const Step& key, std::span<const Step> below) {
    auto& mapPath = mapPaths.emplace_back();
    if (keepsValues) {
      mapPath.assign(below.rbegin(), below.rend());
    }
    mapPath.push_back(key);
  };

  for (PathCP path : newPaths) {
    std::span<const Step> pathSteps = path->steps();
    // A null check of the result reads the result whole.
    if (path->isNullCheck() && pathSteps.size() == 1) {
      pathSteps = {};
    }
    if (!pathSteps.empty() && !pathSteps.front().allFields) {
      addMapPath(pathSteps.front(), pathSteps.subspan(1));
      continue;
    }

    // A read of every key reads only the keys a filter keeps, when it
    // bounds them.
    const auto below = pathSteps.empty() ? pathSteps : pathSteps.subspan(1);
    if (bound.has_value()) {
      for (const auto& key : *bound) {
        addMapPath(key, below);
      }
    } else {
      addMapPath({.kind = StepKind::kSubscript, .allFields = true}, below);
    }
  }

  for (int32_t i = 0; i < static_cast<int32_t>(call->args().size()); ++i) {
    ExprCP arg = call->args()[i];
    if (std::find(maps.begin(), maps.end(), i) != maps.end()) {
      for (auto& mapPath : mapPaths) {
        addSteps(arg, mapPath, PathSet{});
      }
    } else {
      add(arg);
    }
  }
  return true;
}

bool ColumnAccess::addCast(
    const Call* call,
    const std::vector<Step>& steps,
    const PathSet& tail) {
  if (call->name() != SpecialFormCallNames::kCast) {
    return false;
  }

  ExprCP input = call->args()[0];
  const velox::Type& from = *input->value().type;
  const velox::Type& to = *call->value().type;

  bool keepsValues{false};
  if (from.isMap() && to.isMap()) {
    const auto& fromKey = *from.childAt(0);
    const auto& toKey = *to.childAt(0);
    if (fromKey != toKey && !(fromKey.isIntegral() && toKey.isIntegral())) {
      return false;
    }
    keepsValues = *from.childAt(1) == *to.childAt(1);
  } else if (from.isArray() && to.isArray()) {
    keepsValues = *from.childAt(0) == *to.childAt(0);
  } else {
    return false;
  }

  forEachPathRead(steps, tail, [&](PathCP path) {
    const auto& pathSteps = path->steps();
    const size_t numKept =
        pathSteps.empty() ? 0 : (keepsValues ? pathSteps.size() : 1);
    std::vector<Step> inputSteps(pathSteps.rend() - numKept, pathSteps.rend());
    addSteps(input, inputSteps, PathSet{});
  });
  return true;
}

void ColumnAccess::addCallInputs(const Call* call) {
  // The arguments are re-rooted here as whole-result reads, so what this adds
  // depends only on 'call'. A shared subexpression is reached once per path
  // through the expression, which is exponential in its depth without this.
  if (!callInputsAdded_.insert(call).second) {
    return;
  }
  ExprVector reads(call->args().begin(), call->args().end());
  if (const auto* aggregate = dynamic_cast<const optimizer::Aggregate*>(call)) {
    if (aggregate->condition() != nullptr) {
      reads.push_back(aggregate->condition());
    }
    appendAll(reads, aggregate->orderKeys());
  } else if (
      const auto* window =
          dynamic_cast<const optimizer::WindowFunction*>(call)) {
    appendAll(reads, window->partitionKeys());
    appendAll(reads, window->orderKeys());
    if (window->frame().startValue != nullptr) {
      reads.push_back(window->frame().startValue);
    }
    if (window->frame().endValue != nullptr) {
      reads.push_back(window->frame().endValue);
    }
  }

  PlanObjectSet decomposed;
  for (ExprCP read : reads) {
    decomposed.unionSet(read->columns());
    add(read);
  }

  // Every column a call reads is reached by one of the expressions above. A
  // call that holds one somewhere else must be added there; recording it here
  // instead would leave the column pruned to whatever another read recorded.
  PlanObjectSet unreached = call->columns();
  unreached.except(decomposed);
  VELOX_CHECK(
      unreached.empty(),
      "Call reads a column no walked expression reaches: {}",
      call->name());
}

void ColumnAccess::addWhole(ExprCP expr) {
  expr->columns().forEach<Column>(
      [&](ColumnCP column) { byColumn_[column].add(toPath({})->id()); });
}

namespace {

struct CollectContext : public NodeVisitorContext {
  explicit CollectContext(ColumnAccess& access) : access(access) {}

  ColumnAccess& access;
};

// Feeds `ColumnAccess` the expressions each node evaluates and the columns it
// produces from others. A node that passes columns through records nothing.
class Collector : public NodeVisitor {
 public:
  void visit(const Scan& node, NodeVisitorContext& context) const override {}

  void visit(const Filter& node, NodeVisitorContext& context) const override {
    addAll(context, node.predicates());
  }

  // Project expressions and aggregate calls are recorded by the pass, once per
  // return path, from what that path keeps: an expression it prunes must not
  // contribute the paths it reads.
  void visit(const Project& node, NodeVisitorContext& context) const override {}

  void visit(const Limit& node, NodeVisitorContext& context) const override {}

  void visit(const Sort& node, NodeVisitorContext& context) const override {
    addAll(context, node.orderKeys());
  }

  void visit(const TopN& node, NodeVisitorContext& context) const override {
    addAll(context, node.orderKeys());
  }

  // Grouping keys are never pruned, so they are recorded here.
  void visit(const Aggregation& node, NodeVisitorContext& context)
      const override {
    addAll(context, node.groupingKeys());
  }

  void visit(const GroupId& node, NodeVisitorContext& context) const override {
    addAll(context, node.groupingKeys());
    addAll(context, node.aggregationInputs());
  }

  void visit(const MarkDistinct& node, NodeVisitorContext& context)
      const override {
    addAll(context, node.distinctKeys());
  }

  void visit(const Values& node, NodeVisitorContext& context) const override {}

  void visit(const Unnest& node, NodeVisitorContext& context) const override {
    addAll(context, node.unnestExpressions());
  }

  // A leg's column feeds an output column with no expression between them, so
  // nothing else records that the leg column is read. Leaving it unrecorded
  // would be safe only while no other part of the plan narrows the same
  // `Column*`, which a rewrite that duplicates a subtree can arrange.
  void visit(const UnionAll& node, NodeVisitorContext& context) const override {
    auto& access = accessOf(context);
    for (const auto& leg : node.legColumns()) {
      for (size_t i = 0; i < leg.size(); ++i) {
        access.addProducing(leg[i], node.outputColumns()[i]);
      }
    }
  }

  void visit(const Join& node, NodeVisitorContext& context) const override {
    composeOutputs(context, node.sourceColumns(), node.outputColumns());
    addAll(context, node.leftKeys());
    addAll(context, node.rightKeys());
    addAll(context, node.filter());
  }

  void visit(const IndexLookupJoin& node, NodeVisitorContext& context)
      const override {
    addAll(context, node.probeKeys());
    addAll(context, node.filter());
  }

  void visit(const VectorSearch& node, NodeVisitorContext& context)
      const override {
    composeOutputs(context, node.sourceColumns(), node.outputColumns());
    addAll(context, node.leftKeys());
    addAll(context, node.rightKeys());
    add(context, node.embedding());
    add(context, node.index());
  }

  void visit(const Window& node, NodeVisitorContext& context) const override {
    addAll(context, node.partitionKeys());
    addAll(context, node.orderKeys());
    for (const auto& function : node.functions()) {
      add(context, function.call);
      add(context, function.frame.startValue);
      add(context, function.frame.endValue);
    }
  }

  void visit(const Inference& node, NodeVisitorContext& context)
      const override {
    add(context, node.call());
  }

  void visit(const PythonCall& node, NodeVisitorContext& context)
      const override {
    for (const auto& call : node.calls()) {
      addAll(context, call.args);
    }
  }

  void visit(const RowNumber& node, NodeVisitorContext& context)
      const override {
    addAll(context, node.partitionKeys());
  }

  void visit(const TopNRowNumber& node, NodeVisitorContext& context)
      const override {
    addAll(context, node.partitionKeys());
    addAll(context, node.orderKeys());
  }

  void visit(const Apply& node, NodeVisitorContext& context) const override {
    addAll(context, node.filter());
    add(context, node.inLhs());
    add(context, node.inBodyKey());
  }

  void visit(const EnforceSingleRow& node, NodeVisitorContext& context)
      const override {
    composeOutputs(context, node.sourceColumns(), node.outputColumns());
  }

  void visit(const AssignUniqueId& node, NodeVisitorContext& context)
      const override {}

  void visit(const EnforceDistinct& node, NodeVisitorContext& context)
      const override {
    addAll(context, node.distinctKeys());
  }

  void visit(const Observe& node, NodeVisitorContext& context) const override {
    auto& access = accessOf(context);
    for (const auto* call : node.aggregates()) {
      access.add(call);
    }
  }

  void visit(const Exchange& node, NodeVisitorContext& context) const override {
    addAll(context, node.partitioning().keys);
    addAll(context, node.partitioning().orderKeys);
  }

  void visit(const TableWrite& node, NodeVisitorContext& context)
      const override {
    addAll(context, node.columnExprs());
    for (ColumnCP column : node.rowIdColumns()) {
      add(context, column);
    }
  }

  // Each column a read presents is produced from the state column at its
  // position, so the read's paths are paths of the state's column.
  void visit(const WorkingTable& node, NodeVisitorContext& context)
      const override {
    for (size_t i = 0; i < node.outputColumns().size(); ++i) {
      accessOf(context).addProducing(
          node.presentedColumns()[i], node.outputColumns()[i]);
    }
  }

  // A read presents its input's columns as they are.
  void visit(const InvariantTable& /*node*/, NodeVisitorContext& /*context*/)
      const override {}

  void visit(const InvariantHashJoin& node, NodeVisitorContext& context)
      const override {
    composeOutputs(context, node.sourceColumns(), node.outputColumns());
    addAll(context, node.probeKeys());
    addAll(context, toExprs(node.buildKeys()));
    addAll(context, node.filter());
  }

  void visit(const FixedPoint& node, NodeVisitorContext& context)
      const override {}

  // A hop array holds one value per hop, so its paths do not apply to its
  // source. The source is read whole.
  void visit(const Repeat& node, NodeVisitorContext& context) const override {
    const auto& sources = node.effectiveSourceColumns();
    for (size_t i = 0; i < sources.size(); ++i) {
      ColumnCP output = node.outputColumns()[i];
      if (output == sources[i]) {
        continue;
      }
      if (output->value().type->equivalent(*sources[i]->value().type)) {
        accessOf(context).addProducing(sources[i], output);
      } else {
        add(context, sources[i]);
      }
    }
    addAll(context, node.startKeys());
    addAll(context, node.hopSourceKeys());
    addAll(context, node.hopDestinationKeys());
    addAll(context, node.endKeys());
  }

 protected:
  static ColumnAccess& accessOf(NodeVisitorContext& context) {
    return static_cast<CollectContext&>(context).access;
  }

  static void add(NodeVisitorContext& context, ExprCP expr) {
    if (expr != nullptr) {
      accessOf(context).add(expr);
    }
  }

  static void addAll(NodeVisitorContext& context, const ExprVector& exprs) {
    accessOf(context).addAll(exprs);
  }

  // Composes the paths read from each output onto its source column.
  static void composeOutputs(
      NodeVisitorContext& context,
      const ColumnVector& sources,
      const ColumnVector& outputs) {
    for (size_t i = 0; i < outputs.size(); ++i) {
      if (outputs[i] != sources[i]) {
        accessOf(context).addProducing(sources[i], outputs[i]);
      }
    }
  }
};

} // namespace

void ColumnAccess::add(const Node& node) {
  CollectContext context{*this};
  node.accept(Collector{}, context);
}

namespace {

// Adds what `Collector` leaves to the pass, for a subtree the pass has not
// walked yet.
class SubtreeCollector : public Collector {
 public:
  void visit(const Project& node, NodeVisitorContext& context) const override {
    auto& access = accessOf(context);
    for (size_t i = 0; i < node.exprs().size(); ++i) {
      access.addProducing(node.exprs()[i], node.outputColumns()[i]);
    }
  }

  void visit(const Aggregation& node, NodeVisitorContext& context)
      const override {
    Collector::visit(node, context);
    auto& access = accessOf(context);
    for (const auto* call : node.aggregates()) {
      access.add(call);
    }
  }
};

} // namespace

void ColumnAccess::addSubtree(const Node& node) {
  CollectContext context{*this};
  node.accept(SubtreeCollector{}, context);
  for (NodeCP input : node.inputs()) {
    addSubtree(*input);
  }
}

} // namespace facebook::axiom::optimizer

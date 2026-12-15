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

#include "axiom/optimizer/ProjectionPushdown.h"

#include <algorithm>

#include <folly/Function.h>

#include "axiom/optimizer/ExprFactory.h"
#include "axiom/optimizer/QueryGraph.h"

namespace facebook::axiom::optimizer {

namespace {

// The depth of complex types in 'type': 0 for a primitive, 1 for an array of
// primitives.
int32_t nesting(const velox::Type& type) {
  int32_t childNesting = -1;
  for (uint32_t i = 0; i < type.size(); ++i) {
    childNesting = std::max(childNesting, nesting(*type.childAt(i)));
  }
  return childNesting + 1;
}

// True when 'expr' produces a value no more nested than a complex column it
// reads.
bool isNoMoreNested(ExprCP expr) {
  int32_t inputNesting = 0;
  expr->columns().forEach<Column>([&](ColumnCP column) {
    inputNesting = std::max(inputNesting, nesting(*column->value().type));
  });
  return inputNesting > 0 && nesting(*expr->value().type) <= inputNesting;
}

const auto& widthRuleNames() {
  static const folly::
      F14FastMap<ProjectionPushdown::WidthRule, std::string_view>
          kNames = {
              {ProjectionPushdown::WidthRule::kAny, "ANY"},
              {ProjectionPushdown::WidthRule::kNoMoreNested, "NO_MORE_NESTED"},
              {ProjectionPushdown::WidthRule::kNoWider, "NO_WIDER"},
          };
  return kNames;
}

// True when 'rule' admits moving 'expr'.
bool admits(ProjectionPushdown::WidthRule rule, ExprCP expr) {
  const velox::Type& type = *expr->value().type;
  if (rule == ProjectionPushdown::WidthRule::kAny ||
      (type.isPrimitiveType() && type.isFixedWidth())) {
    return true;
  }
  return rule == ProjectionPushdown::WidthRule::kNoMoreNested
      ? isNoMoreNested(expr)
      : expr->subfieldOf() != nullptr;
}

} // namespace

AXIOM_DEFINE_EMBEDDED_ENUM_NAME(ProjectionPushdown, WidthRule, widthRuleNames);

namespace {

// Walks expressions top-down and hands each maximal part that reads only one
// input's columns, and that the width rule admits, to 'place', which returns
// what the part becomes in the expression. Hands every column read outside
// those parts to 'keep', with the input that produces it, if any.
class PartWalker {
 public:
  // Takes a part and the index of the input that supplies its columns, and
  // returns the expression to read in its place.
  using Place = folly::FunctionRef<ExprCP(ExprCP part, size_t input)>;
  // Takes a column read outside the parts and the index of the input that
  // produces it, or nullopt.
  using Keep =
      folly::FunctionRef<void(ColumnCP column, std::optional<size_t> input)>;

  PartWalker(
      const std::vector<const PlanObjectSet*>& inputs,
      Builder& builder,
      ProjectionPushdown::WidthRule widthRule,
      Place place,
      Keep keep)
      : inputs_{inputs},
        builder_{builder},
        widthRule_{widthRule},
        place_{place},
        keep_{keep} {}

  ExprVector rewrite(const ExprVector& exprs) {
    ExprVector result;
    result.reserve(exprs.size());
    for (ExprCP expr : exprs) {
      result.push_back(rewrite(expr));
    }
    return result;
  }

 private:
  ExprCP rewrite(ExprCP expr) {
    switch (expr->type()) {
      case PlanType::kCallExpr:
        return rewriteCall(expr->as<Call>());
      case PlanType::kFieldExpr:
        return rewriteField(expr->as<Field>());
      case PlanType::kColumnExpr:
        keep(expr->as<Column>());
        return expr;
      case PlanType::kLiteralExpr:
        // No columns to keep and nothing to compute.
        return expr;
      case PlanType::kLambdaExpr:
        // An aggregate's lambda argument stays with the aggregate, as a call's
        // stays with the call.
        keepAll(expr);
        return expr;
      default:
        VELOX_UNREACHABLE(
            "Unexpected expression over a join: {}", expr->toString());
    }
  }

  ExprCP rewriteCall(const Call* call) {
    if (ExprCP placed = tryPlace(call)) {
      return placed;
    }

    const Name name = call->name();

    // `try` catches the error its argument raises; an input would raise it
    // where nothing catches it.
    if (name == SpecialFormCallNames::kTry) {
      keepAll(call);
      return call;
    }

    // `if`, `switch`, `case` and `coalesce` evaluate their first argument for
    // every row and the rest only for some rows.
    if (name == SpecialFormCallNames::kIf ||
        name == SpecialFormCallNames::kSwitch ||
        name == SpecialFormCallNames::kCase ||
        name == SpecialFormCallNames::kCoalesce) {
      ExprVector newArgs = call->args();
      newArgs[0] = rewrite(newArgs[0]);
      for (size_t i = 1; i < newArgs.size(); ++i) {
        keepAll(newArgs[i]);
      }
      if (newArgs[0] == call->args()[0]) {
        return call;
      }
      return ExprFactory(builder_).rebuildCall(call, std::move(newArgs));
    }

    ExprVector newArgs;
    newArgs.reserve(call->args().size());
    bool changed = false;
    for (ExprCP arg : call->args()) {
      if (arg->is(PlanType::kLambdaExpr)) {
        // A Project cannot evaluate a Lambda on its own, so it stays with the
        // call that binds its arguments. Its columns are the outer ones the
        // body reads -- `Lambda` excludes the bound arguments from that set --
        // and those still have to reach the join.
        keepAll(arg);
        newArgs.push_back(arg);
        continue;
      }
      ExprCP newArg = rewrite(arg);
      changed |= newArg != arg;
      newArgs.push_back(newArg);
    }
    if (!changed) {
      return call;
    }
    return ExprFactory(builder_).rebuildCall(call, std::move(newArgs));
  }

  ExprCP rewriteField(const Field* field) {
    if (ExprCP placed = tryPlace(field)) {
      return placed;
    }
    ExprCP newBase = rewrite(field->base());
    if (newBase == field->base()) {
      return field;
    }
    return ExprFactory(builder_).rebuildField(field, newBase);
  }

  // Hands 'expr' to 'place_' when one input supplies all of its columns and
  // it may move, and returns what it became. Returns nullptr, leaving 'expr'
  // in place, when no single input supplies its columns, 'expr' is
  // non-deterministic, or the width rule does not admit it.
  ExprCP tryPlace(ExprCP expr) {
    // A non-deterministic expression has to produce a new value per
    // evaluation.
    if (expr->containsNonDeterministic()) {
      return nullptr;
    }
    // A constant is the same for every row; projecting it would only add a
    // column.
    if (expr->columns().empty()) {
      return nullptr;
    }
    if (!admits(widthRule_, expr)) {
      return nullptr;
    }
    for (size_t i = 0; i < inputs_.size(); ++i) {
      if (inputs_[i]->containsColumns(expr)) {
        return place_(expr, i);
      }
    }
    // 'expr' reads more than one input, or a column no input produces.
    return nullptr;
  }

  void keep(ColumnCP column) {
    for (size_t i = 0; i < inputs_.size(); ++i) {
      if (inputs_[i]->contains(column)) {
        keep_(column, i);
        return;
      }
    }
    keep_(column, std::nullopt);
  }

  void keepAll(ExprCP expr) {
    expr->columns().forEach<Column>([&](ColumnCP column) { keep(column); });
  }

  const std::vector<const PlanObjectSet*>& inputs_;
  Builder& builder_;
  const ProjectionPushdown::WidthRule widthRule_;
  const Place place_;
  const Keep keep_;
};

} // namespace

// static
ProjectionPushdown::Rewritten ProjectionPushdown::rewrite(
    const ExprVector& exprs,
    const std::vector<Input>& inputs,
    Builder& builder,
    WidthRule widthRule) {
  std::vector<const PlanObjectSet*> columns;
  columns.reserve(inputs.size());
  for (const Input& input : inputs) {
    VELOX_CHECK_NOT_NULL(input.precompute);
    columns.push_back(input.columns);
  }
  Rewritten result;
  const auto place = [&](ExprCP part, size_t input) {
    ExprCP column = inputs[input].precompute->toColumn(part);
    result.moved.addIfAbsent(part, column);
    return column;
  };
  const auto keep = [&](ColumnCP column, std::optional<size_t> input) {
    if (input.has_value()) {
      inputs[*input].precompute->toColumn(column);
    }
  };
  PartWalker walker{columns, builder, widthRule, place, keep};
  result.exprs = walker.rewrite(exprs);
  return result;
}

// static
ProjectionPushdown::Found ProjectionPushdown::find(
    const ExprVector& exprs,
    const PlanObjectSet& columns,
    Builder& builder,
    WidthRule widthRule) {
  Found found;
  const std::vector<const PlanObjectSet*> inputs{&columns};
  // Returning the part itself stops the walk from descending into it.
  const auto place = [&](ExprCP part, size_t /*input*/) {
    if (std::find(found.parts.begin(), found.parts.end(), part) ==
        found.parts.end()) {
      found.parts.push_back(part);
    }
    return part;
  };
  const auto keep = [&](ColumnCP column, std::optional<size_t> /*input*/) {
    found.keptColumns.add(column);
  };
  PartWalker walker{inputs, builder, widthRule, place, keep};
  walker.rewrite(exprs);
  return found;
}

} // namespace facebook::axiom::optimizer

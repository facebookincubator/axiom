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

#include "axiom/optimizer/ProjectionPlacement.h"

#include <algorithm>

#include <folly/container/F14Set.h>

#include "axiom/optimizer/AppendAll.h"
#include "axiom/optimizer/PlanSubstitutions.h"
#include "axiom/optimizer/ProjectionPushdown.h"

namespace facebook::axiom::optimizer {

ColumnCP ProjectionPlacement::newMintedColumn(ExprCP expr) {
  ColumnCP column = Column::create("__p", expr->value());
  mintedColumns_.add(column);
  return column;
}

void ProjectionPlacement::forwardToInput(
    NodeCP filter,
    const PlanObjectSet& required) {
  arriving_[filter->inputs()[0]] = take(filter, required);
}

std::optional<ProjectionPlacement::MovedBelow>
ProjectionPlacement::takeMovedBelow(NodeCP node) {
  const auto it = movedBelow_.find(node);
  if (it == movedBelow_.end()) {
    return std::nullopt;
  }
  MovedBelow moved = std::move(it->second);
  movedBelow_.erase(it);
  return moved;
}

ProjectionPlacement::Arriving ProjectionPlacement::take(
    NodeCP node,
    const PlanObjectSet& required) {
  const auto it = arriving_.find(node);
  if (it == arriving_.end()) {
    return Arriving{.directReads = required};
  }
  Arriving arriving = std::move(it->second);
  arriving_.erase(it);
  return arriving;
}

void ProjectionPlacement::RewriteContext::require(
    const PlanObjectSet& removed,
    const PlanObjectSet& added) const {
  for (PlanObjectSet* columns : {&required, &requiredAbove}) {
    columns->except(removed);
    columns->unionSet(added);
  }
}

namespace {

// Columns 'expr' reads whose values may be wide: anything but a fixed-width
// primitive.
PlanObjectSet wideColumns(ExprCP expr) {
  PlanObjectSet wide;
  expr->columns().forEach<Column>([&](ColumnCP column) {
    const auto& type = *column->value().type;
    if (!(type.isPrimitiveType() && type.isFixedWidth())) {
      wide.add(column);
    }
  });
  return wide;
}

using Candidate = ProjectionPlacement::Candidate;
using PassThrough = ProjectionPlacement::PassThrough;
using MovedBelow = ProjectionPlacement::MovedBelow;
using RewriteContext = ProjectionPlacement::RewriteContext;

// A narrowing part of a candidate and the column it is read as.
struct Part {
  ExprCP expr;
  ColumnCP column;
  // True when a candidate minted above already carries 'column' below the
  // node, so reading it costs nothing.
  bool reused{false};
};

// The candidates arriving at a node, split by whether they move below it.
struct Split {
  // The candidates that move into each input, rewritten over that input.
  std::vector<std::vector<Candidate>> intoInputs;
  std::vector<Candidate> stopping;
  // The columns read above the node other than through an expression that
  // moves below it: by the consumers above directly, and by the stopping
  // candidates and the conjuncts that stop at the node outside their parts
  // that move below the node.
  PlanObjectSet readAbove;
  // What moved below the node, for its rewrite to read back.
  MovedBelow movedBelow;
  // The expressions in 'movedBelow' that the consumers above the node read, as
  // they read them. The others are parts of a minted candidate that stops at
  // the node, which the Project directly above the node computes.
  folly::F14FastSet<ExprCP> forConsumers;
};

// The steps of placing the candidates that arrive at one node.
class Placer {
 public:
  Placer(Builder& builder, ExprFactory& exprs)
      : builder_{builder}, exprs_{exprs} {}

  // Splits the candidates 'arriving' at a node 'passThrough' describes.
  // 'directReads' are the columns read through the node other than by a
  // candidate. A candidate that reads only 'passThrough->columns' moves below
  // the node whole; another one stops, and its parts that do read only those
  // columns move below. When a conjunct stops at the node, the candidates stop
  // with it, and the conjunct's parts move below. 'numInputs' is the number of
  // the node's inputs.
  Split splitArriving(
      const std::optional<PassThrough>& passThrough,
      const std::vector<Candidate>& arriving,
      const PlanObjectSet& directReads,
      size_t numInputs);

  // Mints the narrowing parts of the candidates in 'movingBelow' whose
  // minting pays, at a node that holds its columns. A part pays when a column
  // drops:
  // - A fixed-width part must drop a wide column it reads.
  // - A subfield must drop the column it is a subfield of.
  // A column drops when only minted parts read it through the node. The node
  // itself reads 'nodeReads', which it holds whatever moves past it.
  // 'columns' are the columns a part may read and still move below the node.
  //
  // Rewrites the candidates and the conjuncts that stop at the node to read
  // the minted columns, and removes the dropped columns from what the node
  // reads from its input. Returns the columns nothing above the node reads
  // anymore, and the columns minted.
  std::pair<PlanObjectSet, PlanObjectSet> mint(
      std::vector<Candidate>& movingBelow,
      std::vector<Candidate>& stopping,
      const PlanObjectSet& directReads,
      const PlanObjectSet& nodeReads,
      const PlanObjectSet& columns,
      const ExprVector& stoppedConjuncts,
      RewriteContext context);

 private:
  // The narrowing parts of the unminted candidates in 'movingBelow' that read
  // only 'columns'. A part that a candidate in 'movingBelow' already carries a
  // column for reads that column, so each expression has one column below the
  // node; another part gets a new column.
  std::vector<Part> narrowingParts(
      const std::vector<Candidate>& movingBelow,
      const PlanObjectSet& columns);

  // The columns read through the node once the parts in 'minted' are minted:
  // by the unminted candidates in 'movingBelow', the stopping candidates and
  // the conjuncts that stop at the node, each reading the minted columns in
  // place of the parts.
  PlanObjectSet readThrough(
      const PlanSubstitutions& minted,
      const std::vector<Candidate>& movingBelow,
      const std::vector<Candidate>& stopping,
      const ExprVector& stoppedConjuncts);

  // Rewrites the candidates and the conjuncts that stop at a node that holds
  // its columns to read the columns 'parts' are minted as. A candidate in
  // 'movingBelow' minted whole becomes its column; the other parts move below
  // the node as candidates of their own.
  void applyMinted(
      const std::vector<Part>& parts,
      const PlanSubstitutions& substitutions,
      std::vector<Candidate>& movingBelow,
      std::vector<Candidate>& stopping,
      const ExprVector& stoppedConjuncts,
      RewriteContext context);

  Builder& builder_;
  ExprFactory& exprs_;
};

std::vector<Part> Placer::narrowingParts(
    const std::vector<Candidate>& movingBelow,
    const PlanObjectSet& columns) {
  folly::F14FastMap<ExprCP, ColumnCP> carried;
  for (const Candidate& candidate : movingBelow) {
    if (candidate.column != nullptr) {
      carried.emplace(candidate.expr, candidate.column);
    }
  }
  std::vector<Part> parts;
  folly::F14FastSet<ExprCP> seen;
  for (const Candidate& candidate : movingBelow) {
    if (candidate.column != nullptr) {
      continue;
    }
    for (ExprCP part : ProjectionPushdown::find(
                           ExprVector{candidate.expr},
                           columns,
                           builder_,
                           ProjectionPushdown::WidthRule::kNoWider)
                           .parts) {
      if (!seen.insert(part).second) {
        continue;
      }
      if (const auto it = carried.find(part); it != carried.end()) {
        parts.push_back({.expr = part, .column = it->second, .reused = true});
      } else {
        parts.push_back(
            {.expr = part, .column = Column::create("__p", part->value())});
      }
    }
  }
  return parts;
}

PlanObjectSet Placer::readThrough(
    const PlanSubstitutions& minted,
    const std::vector<Candidate>& movingBelow,
    const std::vector<Candidate>& stopping,
    const ExprVector& stoppedConjuncts) {
  PlanObjectSet read;
  for (const Candidate& candidate : movingBelow) {
    if (candidate.column == nullptr) {
      read.unionColumns(minted.apply(candidate.expr, exprs_));
    }
  }
  for (const Candidate& candidate : stopping) {
    read.unionColumns(minted.apply(candidate.expr, exprs_));
  }
  read.unionColumns(minted.apply(stoppedConjuncts, exprs_));
  return read;
}

void Placer::applyMinted(
    const std::vector<Part>& parts,
    const PlanSubstitutions& substitutions,
    std::vector<Candidate>& movingBelow,
    std::vector<Candidate>& stopping,
    const ExprVector& stoppedConjuncts,
    RewriteContext context) {
  PlanObjectSet mintedWhole;
  for (Candidate& candidate : movingBelow) {
    if (candidate.column != nullptr) {
      continue;
    }
    candidate.expr = substitutions.apply(candidate.expr, exprs_);
    if (candidate.expr->isColumn()) {
      candidate.column = candidate.expr->as<Column>();
      candidate.expr = candidate.original;
      mintedWhole.add(candidate.column);
    }
  }
  for (Candidate& candidate : stopping) {
    candidate.expr = substitutions.apply(candidate.expr, exprs_);
  }
  for (ExprCP& conjunct : context.pending) {
    if (std::ranges::find(stoppedConjuncts, conjunct) !=
        stoppedConjuncts.end()) {
      conjunct = substitutions.apply(conjunct, exprs_);
    }
  }
  for (const Part& part : parts) {
    if (!part.reused && !mintedWhole.contains(part.column)) {
      movingBelow.push_back(
          Candidate{
              .original = part.expr, .expr = part.expr, .column = part.column});
    }
  }
}

std::pair<PlanObjectSet, PlanObjectSet> Placer::mint(
    std::vector<Candidate>& movingBelow,
    std::vector<Candidate>& stopping,
    const PlanObjectSet& directReads,
    const PlanObjectSet& nodeReads,
    const PlanObjectSet& columns,
    const ExprVector& stoppedConjuncts,
    RewriteContext context) {
  std::vector<Part> parts = narrowingParts(movingBelow, columns);

  // Drops the parts whose minting would not pay, until the rest all do: a
  // fixed-width part must drop a wide column, and a subfield the column it is
  // a subfield of. Dropping a part makes its columns read again, so
  // repeat.
  PlanSubstitutions substitutions;
  PlanObjectSet readAbove;
  for (bool changed = true; changed && !parts.empty();) {
    substitutions = PlanSubstitutions{};
    for (const Part& part : parts) {
      substitutions.set(part.expr, part.column);
    }
    readAbove = directReads;
    readAbove.unionSet(
        readThrough(substitutions, movingBelow, stopping, stoppedConjuncts));
    PlanObjectSet readers = readAbove;
    readers.unionSet(nodeReads);
    changed = std::erase_if(parts, [&](const Part& part) {
                if (part.reused) {
                  return false;
                }
                const velox::Type& type = *part.expr->value().type;
                if (type.isPrimitiveType() && type.isFixedWidth()) {
                  PlanObjectSet wide = wideColumns(part.expr);
                  wide.except(readers);
                  return wide.empty();
                }
                // Any other part is a subfield, no wider than its column, so
                // it pays only when that column drops.
                const ColumnCP container = part.expr->subfieldOf();
                VELOX_CHECK_NOT_NULL(
                    container,
                    "A narrowing part must be fixed-width or a subfield: {}",
                    part.expr->toString());
                return readers.contains(container);
              }) > 0;
  }
  if (parts.empty()) {
    return {};
  }

  // Every column only the parts read drops.
  PlanObjectSet droppedAbove;
  PlanObjectSet mintedColumns;
  for (const Part& part : parts) {
    droppedAbove.unionColumns(part.expr);
    if (!part.reused) {
      mintedColumns.add(part.column);
    }
  }
  droppedAbove.except(readAbove);
  PlanObjectSet dropped = droppedAbove;
  dropped.except(nodeReads);

  applyMinted(
      parts, substitutions, movingBelow, stopping, stoppedConjuncts, context);
  context.require(dropped, {});
  return {std::move(droppedAbove), std::move(mintedColumns)};
}

// True for a column an Unnest repeats, or a GroupId passes through as an
// aggregation input, without reading it. Whether it is read depends on the
// consumers above.
bool isPassedThrough(NodeCP node, ExprCP expr) {
  if (node->is(NodeType::kUnnest)) {
    return std::ranges::find(node->as<Unnest>()->replicatedColumns(), expr) !=
        node->as<Unnest>()->replicatedColumns().end();
  }
  if (node->is(NodeType::kGroupId)) {
    return std::ranges::find(node->as<GroupId>()->aggregationInputs(), expr) !=
        node->as<GroupId>()->aggregationInputs().end();
  }
  return false;
}

// The columns of the minted candidates in 'candidates'.
PlanObjectSet mintedColumns(const std::vector<Candidate>& candidates) {
  PlanObjectSet columns;
  for (const Candidate& candidate : candidates) {
    if (candidate.column != nullptr) {
      columns.add(candidate.column);
    }
  }
  return columns;
}

// The expressions of the minted candidates in 'candidates'.
folly::F14FastSet<ExprCP> mintedExpressions(
    const std::vector<Candidate>& candidates) {
  folly::F14FastSet<ExprCP> exprs;
  for (const Candidate& candidate : candidates) {
    if (candidate.column != nullptr) {
      exprs.insert(candidate.expr);
    }
  }
  return exprs;
}

// A node's own expressions: the candidates it starts, each with the input
// whose rows it is evaluated on, and the columns it reads otherwise.
struct OwnExpressions {
  std::vector<std::pair<ExprCP, size_t>> candidates;
  PlanObjectSet reads;
};

// Collects 'node's own expressions. For a node that computes or renames its
// outputs, an expression that computes an output nothing in 'readAbove' reads
// is skipped.
OwnExpressions collectOwnExpressions(
    NodeCP node,
    const std::optional<PassThrough>& passThrough,
    const PlanObjectSet& readAbove) {
  std::optional<folly::F14FastSet<ExprCP>> live;
  if (passThrough && !passThrough->outputs.empty()) {
    live.emplace();
    for (const ExprVector& inputExpr : passThrough->inputExprs) {
      for (size_t i = 0; i < passThrough->outputs.size(); ++i) {
        if (readAbove.contains(passThrough->outputs[i])) {
          live->insert(inputExpr[i]);
        }
      }
    }
  }
  OwnExpressions own;
  folly::F14FastSet<ExprCP> isCandidate;
  ExprVector others;
  node->forEachExpression([&](ExprCP expr, std::optional<size_t> inputIndex) {
    if (live.has_value() && !live->contains(expr)) {
      return;
    }
    if (inputIndex.has_value() && !expr->isColumn() &&
        !expr->columns().empty()) {
      if (isCandidate.insert(expr).second) {
        own.candidates.emplace_back(expr, *inputIndex);
      }
    } else if (!isPassedThrough(node, expr)) {
      others.push_back(expr);
    }
  });
  for (ExprCP expr : others) {
    if (!isCandidate.contains(expr)) {
      own.reads.unionColumns(expr);
    }
  }
  return own;
}

// The columns that come up through a node for the consumers above it: the
// column of each candidate that 'arrived' minted, of each arriving candidate
// minted whole at the node, and each column 'minted' at the node that an
// unminted candidate reads. 'movingBelow' and 'stopping' are the arriving
// candidates split by the node.
PlanObjectSet exposedColumns(
    const PlanObjectSet& minted,
    const std::vector<Candidate>& arrived,
    const std::vector<Candidate>& movingBelow,
    const std::vector<Candidate>& stopping) {
  folly::F14FastSet<ExprCP> arrivingOriginals;
  for (const auto& candidate : arrived) {
    arrivingOriginals.insert(candidate.original);
  }
  PlanObjectSet exposed = mintedColumns(arrived);
  for (const auto* candidates : {&movingBelow, &stopping}) {
    for (const auto& candidate : *candidates) {
      if (candidate.column == nullptr) {
        PlanObjectSet read;
        read.unionColumns(candidate.expr);
        read.intersect(minted);
        exposed.unionSet(read);
      } else if (
          minted.contains(candidate.column) &&
          arrivingOriginals.contains(candidate.original)) {
        exposed.add(candidate.column);
      }
    }
  }
  return exposed;
}

// Moves candidates into each input of a node, rewritten over that input, and
// records each expression once for the node's rewrite to read back.
class InputMover {
 public:
  InputMover(const PassThrough& passThrough, ExprFactory& exprs, Split& split)
      : passThrough_{passThrough},
        exprs_{exprs},
        split_{split},
        movingBelowIndex_(split.intoInputs.size()) {}

  // Moves 'candidate' into each input. 'forConsumers' is true when the
  // consumers above the node read it.
  void move(const Candidate& candidate, bool forConsumers) {
    ExprVector below;
    for (size_t i = 0; i < split_.intoInputs.size(); ++i) {
      const Candidate inputCandidate = intoInput(candidate, i);
      below.push_back(inputCandidate.original);
      // Equal candidates from different consumers merge; one minted above
      // carries its single column.
      auto& moving = split_.intoInputs[i];
      const auto [it, inserted] =
          movingBelowIndex_[i].emplace(inputCandidate.original, moving.size());
      if (inserted) {
        moving.push_back(inputCandidate);
        continue;
      }
      VELOX_CHECK(
          moving[it->second].column == inputCandidate.column,
          "An expression moves below a node as two candidates with different columns: {}",
          inputCandidate.original->toString());
    }
    if (forConsumers) {
      split_.forConsumers.insert(candidate.original);
    }
    if (recorded_.insert(candidate.original).second) {
      split_.movedBelow.expressions.push_back(
          {.above = candidate.original,
           .below = std::move(below),
           .column = candidate.column});
    }
  }

 private:
  // 'candidate' as it moves into input 'i': rewritten over that input when
  // the node computes its outputs. Only below a node with one input does a
  // minted candidate keep its column.
  Candidate intoInput(const Candidate& candidate, size_t i) const {
    Candidate form = candidate;
    if (!passThrough_.inputExprs.empty()) {
      // A candidate that moves below a node that computes its outputs is its
      // consumer's expression.
      VELOX_DCHECK(candidate.original == candidate.expr);
      form.original = exprs_.substitute(
          candidate.original, passThrough_.outputs, passThrough_.inputExprs[i]);
      form.expr = form.original;
    }
    if (split_.intoInputs.size() > 1) {
      form.column = nullptr;
    }
    return form;
  }

  const PassThrough& passThrough_;
  ExprFactory& exprs_;
  Split& split_;
  // Per input, the position of each candidate in 'split_.intoInputs'.
  std::vector<folly::F14FastMap<ExprCP, size_t>> movingBelowIndex_;
  // The expressions recorded in 'split_.movedBelow', as the node above reads
  // them.
  folly::F14FastSet<ExprCP> recorded_;
};

Split Placer::splitArriving(
    const std::optional<PassThrough>& passThrough,
    const std::vector<Candidate>& arriving,
    const PlanObjectSet& directReads,
    size_t numInputs) {
  Split split{
      .intoInputs = std::vector<std::vector<Candidate>>(numInputs),
      .readAbove = directReads};
  if (!passThrough) {
    split.stopping = arriving;
    for (const Candidate& candidate : split.stopping) {
      split.readAbove.unionColumns(candidate.expr);
    }
    return split;
  }
  InputMover mover{*passThrough, exprs_, split};
  const bool conjunctsMoveBelow = passThrough->stoppedConjuncts.empty();
  // The expressions candidates minted above carry below the node. A part
  // equal to one is read through its column and does not move below again.
  folly::F14FastSet<ExprCP> carried;
  if (conjunctsMoveBelow) {
    for (const Candidate& candidate : arriving) {
      if (candidate.column != nullptr &&
          passThrough->columns.containsColumns(candidate.expr)) {
        carried.insert(candidate.expr);
      }
    }
  }
  // Stops 'exprs' at the node and moves their parts below it. 'forConsumers'
  // is false for a minted candidate, which the Project directly above the
  // node computes.
  const auto stopAndMoveParts = [&](const ExprVector& exprs,
                                    bool forConsumers) {
    auto [parts, keptColumns] = ProjectionPushdown::find(
        exprs,
        passThrough->columns,
        builder_,
        ProjectionPushdown::WidthRule::kNoWider);
    for (ExprCP part : parts) {
      if (!carried.contains(part)) {
        mover.move(Candidate{.original = part, .expr = part}, forConsumers);
      }
    }
    split.readAbove.unionSet(keptColumns);
  };
  for (const Candidate& candidate : arriving) {
    if (conjunctsMoveBelow &&
        passThrough->columns.containsColumns(candidate.expr)) {
      mover.move(candidate, /*forConsumers=*/true);
      continue;
    }
    split.stopping.push_back(candidate);
    if (conjunctsMoveBelow) {
      stopAndMoveParts({candidate.expr}, candidate.column == nullptr);
    } else {
      split.readAbove.unionColumns(candidate.expr);
    }
  }
  // The Filter above evaluates a stopped conjunct on every row it receives,
  // so the conjunct's own parts move below the node.
  stopAndMoveParts(passThrough->stoppedConjuncts, /*forConsumers=*/true);
  return split;
}

// The expressions that moved below the node unminted for the consumers above
// it. An expression minted above a node with several inputs moves into each
// input unminted, so its own column tells it apart.
ExprVector movedForConsumers(const Split& split) {
  ExprVector moved;
  // Nothing moves below a node with no inputs.
  if (split.movedBelow.expressions.empty()) {
    return moved;
  }
  folly::F14FastSet<ExprCP> unminted;
  for (const Candidate& candidate : split.intoInputs[0]) {
    if (candidate.column == nullptr) {
      unminted.insert(candidate.original);
    }
  }
  for (const auto& expression : split.movedBelow.expressions) {
    if (expression.column == nullptr &&
        unminted.contains(expression.below[0]) &&
        split.forConsumers.contains(expression.above)) {
      moved.push_back(expression.above);
    }
  }
  return moved;
}

} // namespace

void ProjectionPlacement::handOffToInputs(
    NodeCP node,
    const PlanObjectSet& readAbove,
    const std::vector<std::pair<ExprCP, size_t>>& ownCandidates,
    const PlanObjectSet& ownReads,
    std::vector<std::vector<Candidate>> movingBelow) {
  const auto inputs = node->inputs();
  std::vector<Arriving> arriving(inputs.size());
  // An own expression that a minted candidate carries into the input is read
  // through its column and starts no candidate.
  std::vector<folly::F14FastSet<ExprCP>> carried;
  for (const auto& moving : movingBelow) {
    carried.push_back(mintedExpressions(moving));
  }
  for (const auto& [expr, inputIndex] : ownCandidates) {
    if (carried[inputIndex].contains(expr)) {
      continue;
    }
    arriving[inputIndex].candidates.push_back(
        Candidate{.original = expr, .expr = expr});
  }
  for (size_t i = 0; i < inputs.size(); ++i) {
    appendAll(arriving[i].candidates, movingBelow[i]);
  }
  for (size_t i = 0; i < inputs.size(); ++i) {
    PlanObjectSet directReads = readAbove;
    directReads.unionSet(ownReads);
    directReads.intersect(
        PlanObjectSet::fromObjects(inputs[i]->outputColumns()));
    arriving[i].directReads = std::move(directReads);
    arriving_[inputs[i]] = std::move(arriving[i]);
  }
}

ProjectionPlacement::Placement ProjectionPlacement::place(
    NodeCP node,
    const std::optional<PassThrough>& passThrough,
    RewriteContext context) {
  const Arriving arriving = take(node, context.required);
  Placer placer{builder_, exprs_};
  Split split = placer.splitArriving(
      passThrough,
      arriving.candidates,
      arriving.directReads,
      node->inputs().size());
  const OwnExpressions own =
      collectOwnExpressions(node, passThrough, split.readAbove);

  Placement result;
  if (passThrough && passThrough->holds) {
    auto [dropped, minted] = placer.mint(
        split.intoInputs[0],
        split.stopping,
        arriving.directReads,
        own.reads,
        passThrough->columns,
        passThrough->stoppedConjuncts,
        context);
    result.dropped = std::move(dropped);
    mintedColumns_.unionSet(minted);
    result.minted = std::move(minted);
  }
  result.movedForConsumers = movedForConsumers(split);
  std::vector<Candidate> allMovingBelow;
  for (const auto& moving : split.intoInputs) {
    appendAll(allMovingBelow, moving);
  }
  result.exposed = exposedColumns(
      result.minted, arriving.candidates, allMovingBelow, split.stopping);

  // The minted candidates that stop here are computed above 'node' from the
  // columns they read.
  std::erase_if(split.stopping, [](const Candidate& candidate) {
    return candidate.column == nullptr;
  });
  PlanObjectSet stoppingColumns;
  PlanObjectSet stoppingReads;
  for (const Candidate& candidate : split.stopping) {
    stoppingColumns.add(candidate.column);
    stoppingReads.unionColumns(candidate.expr);
  }
  stoppingReads.except(stoppingColumns);
  context.require(stoppingColumns, stoppingReads);
  result.stopping = std::move(split.stopping);
  // 'node' outputs the column of each minted candidate that moves below it,
  // which comes up through it from where the candidate is computed.
  context.require({}, mintedColumns(allMovingBelow));

  if (!split.movedBelow.expressions.empty()) {
    split.movedBelow.readAbove = split.readAbove;
    movedBelow_[node] = std::move(split.movedBelow);
  }
  // Below a node that stops every candidate, every column its parent requires
  // may be read.
  handOffToInputs(
      node,
      passThrough ? split.readAbove : context.required,
      own.candidates,
      own.reads,
      std::move(split.intoInputs));
  return result;
}

} // namespace facebook::axiom::optimizer

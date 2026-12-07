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

#include "axiom/optimizer/LowerRepeatPass.h"

#include "axiom/optimizer/AppendAll.h"
#include "axiom/optimizer/EstimateProvider.h"
#include "axiom/optimizer/ExprFactory.h"
#include "axiom/optimizer/ExprSimplifier.h"
#include "axiom/optimizer/NodeRewriter.h"
#include "axiom/optimizer/NodeSimplifier.h"
#include "axiom/optimizer/PlanSubstitutions.h"

namespace facebook::axiom::optimizer {
namespace {

// A Repeat as seen from the side its walks leave from.
struct Walk {
  NodeCP from;
  // The Repeat's hop, without the rows that repeat an element within the hop.
  NodeCP hop;
  ExprVector fromKeys;
  // Hop keys of the vertex a hop leaves from and the vertex it reaches, in
  // the direction of the walk.
  ExprVector hopFrom;
  ExprVector hopTo;
  // Null when the walk ends at a row of 'from'.
  NodeCP to;
  ExprVector toKeys;
  // True when the walk leaves from the Repeat's end, so it meets the hops in
  // reverse order.
  bool fromEnd{false};
  // The Repeat's excluded elements, which read 'from', the start.
  ExprVector excluded;
};

// The columns of the hop the result reads: 'values' for their value on the
// walk's one hop, and 'collected' for their values on all hops, collected into
// arrays. 'arrayTypes' holds the array type of each of 'collected'.
struct HopColumns {
  ColumnVector values;
  ColumnVector collected;
  std::vector<TypeCP> arrayTypes;

  static HopColumns of(const Repeat& repeat) {
    const auto hopColumns =
        PlanObjectSet::fromObjects(repeat.hop()->outputColumns());
    const auto& sources = repeat.effectiveSourceColumns();
    HopColumns result;
    PlanObjectSet seen;
    for (size_t i = 0; i < sources.size(); ++i) {
      ColumnCP source = sources[i];
      if (!hopColumns.contains(source) || seen.contains(source)) {
        continue;
      }
      seen.add(source);
      const auto* type = repeat.outputColumns()[i]->value().type;
      if (type->equivalent(*source->value().type)) {
        result.values.push_back(source);
      } else {
        result.collected.push_back(source);
        result.arrayTypes.push_back(type);
      }
    }
    return result;
  }
};

// The walks' columns: the carried columns, the current vertex, the values of
// the hop columns the result reads, the arrays it collects, the identity of the
// vertex the walk left from and the identities it visited when the Repeat has
// a distinct of vertices, the visited identities alone for a distinct of
// edges, and the hop count, in that order. Walks of at most one hop count their
// hops only when the result reads the count; walks that loop read no hop
// values.
struct WalkState {
  ColumnVector columns;
  ColumnVector carried;
  ColumnVector vertex;
  ColumnVector hopValues;
  ColumnVector arrays;
  ColumnCP start{nullptr};
  ColumnCP visited{nullptr};
  ColumnCP hops{nullptr};

  static WalkState of(
      ColumnVector columns,
      size_t numCarried,
      size_t numKeys,
      size_t numHopValues,
      size_t numArrays,
      bool hasStart,
      bool hasVisited) {
    WalkState state;
    auto it = columns.begin();
    state.carried.assign(it, it + numCarried);
    it += numCarried;
    state.vertex.assign(it, it + numKeys);
    it += numKeys;
    state.hopValues.assign(it, it + numHopValues);
    it += numHopValues;
    state.arrays.assign(it, it + numArrays);
    it += numArrays;
    if (hasStart) {
      state.start = *it++;
    }
    if (hasVisited) {
      state.visited = *it++;
    }
    if (it != columns.end()) {
      state.hops = *it;
    }
    state.columns = std::move(columns);
    return state;
  }

  // Returns 'replacement', positionally aligned with these columns, split the
  // same way.
  WalkState withColumns(ColumnVector replacement) const {
    return of(
        std::move(replacement),
        carried.size(),
        vertex.size(),
        hopValues.size(),
        arrays.size(),
        start != nullptr,
        visited != nullptr);
  }
};

// The distinct part of the walks a step extends: the identity of the vertex
// they left from, for a distinct of vertices, the identities they visited,
// their current vertex's identity, null when they have no hops yet, and the
// identities they must not visit.
struct VisitedState {
  ExprCP start{nullptr};
  ExprCP visited{nullptr};
  ExprCP current{nullptr};
  ExprVector excluded;
};

// Appends the columns 'exprs' read that 'columns' does not hold yet.
void appendColumnsRead(const ExprVector& exprs, ColumnVector& columns) {
  auto read = PlanObjectSet::columnsOf(exprs);
  read.eraseAll(columns);
  read.forEach<Column>([&](ColumnCP column) { columns.push_back(column); });
}

// Returns a new column with an unknown value for each of 'columns'.
ColumnVector createWithUnknownValues(const ColumnVector& columns) {
  ColumnVector copies;
  copies.reserve(columns.size());
  for (ColumnCP column : columns) {
    copies.push_back(Column::createWithUnknownValue(column));
  }
  return copies;
}

class Lowering : public NodeRewriter<NoContext> {
 public:
  Lowering(
      Builder& builder,
      velox::core::ExpressionEvaluator& evaluator,
      int32_t recursionLimit)
      : NodeRewriter(builder),
        exprs_(builder),
        exprSimplifier_(builder, evaluator),
        nodeSimplifier_(builder, exprSimplifier_),
        recursionLimit_(recursionLimit) {}

  using NodeRewriter::rewrite;

 protected:
  NodeCP rewriteRepeat(const Repeat* node, NoContext& context) override {
    // Lowers the Repeats inside the inputs first.
    const auto* repeat =
        NodeRewriter::rewriteRepeat(node, context)->as<Repeat>();
    return lower(*repeat, walkOf(*repeat));
  }

 private:
  // Walks from the end when it is present and has fewer estimated rows. Walks
  // with excluded elements leave from the start, whose rows hold them: each
  // step checks them, and nothing after the Repeat does.
  Walk walkOf(const Repeat& repeat) {
    bool fromEnd{false};
    if (repeat.end() != nullptr && repeat.excluded().empty()) {
      const auto startRows = estimates_.estimate(repeat.start()).cardinality;
      const auto endRows = estimates_.estimate(repeat.end()).cardinality;
      fromEnd =
          startRows.has_value() && endRows.has_value() && *endRows < *startRows;
    }
    if (fromEnd) {
      return {
          .from = repeat.end(),
          .hop = distinctHops(repeat),
          .fromKeys = repeat.endKeys(),
          .hopFrom = repeat.hopDestinationKeys(),
          .hopTo = repeat.hopSourceKeys(),
          .to = repeat.start(),
          .toKeys = repeat.startKeys(),
          .fromEnd = true,
      };
    }
    return {
        .from = repeat.start(),
        .hop = distinctHops(repeat),
        .fromKeys = repeat.startKeys(),
        .hopFrom = repeat.hopSourceKeys(),
        .hopTo = repeat.hopDestinationKeys(),
        .to = repeat.end(),
        .toKeys = repeat.endKeys(),
        .excluded = repeat.excluded(),
    };
  }

  ExprCP bigint(int64_t value) {
    return builder().makeLiteral(
        velox::Variant(value), toType(velox::BIGINT()));
  }

  // Returns an empty array of each of 'hops.arrayTypes'.
  ExprVector emptyArrays(const HopColumns& hops) {
    ExprVector arrays;
    for (TypeCP type : hops.arrayTypes) {
      arrays.push_back(builder().makeEmptyArray(type));
    }
    return arrays;
  }

  // Returns 'repeat's hop without the rows that repeat an element within the
  // hop. The hop stays the same on every iteration, so this filters it once.
  // A walk that closes may leave from and reach one vertex in its first hop.
  NodeCP distinctHops(const Repeat& repeat) {
    const auto& distinct = repeat.distinct();
    if (!distinct.has_value()) {
      return repeat.hop();
    }
    ExprVector identities;
    if (distinct->kind == Repeat::Distinct::Kind::kVertices) {
      identities.push_back(exprs_.makeComposite(repeat.hopSourceKeys()));
    }
    appendAll(identities, distinct->hopElements);
    if (distinct->kind == Repeat::Distinct::Kind::kVertices) {
      identities.push_back(exprs_.makeComposite(repeat.hopDestinationKeys()));
    }
    ExprVector conjuncts;
    for (size_t i = 0; i < identities.size(); ++i) {
      for (size_t j = i + 1; j < identities.size(); ++j) {
        if (distinct->closes && i == 0 && j == identities.size() - 1) {
          continue;
        }
        conjuncts.push_back(
            exprs_.makeNot(exprs_.makeEq(identities[i], identities[j])));
      }
    }
    if (conjuncts.empty()) {
      return repeat.hop();
    }
    return builder().make<Filter>({repeat.hop(), std::move(conjuncts)});
  }

  // Returns the FixedPoint over 'walk' and the walks it accumulates, filtered
  // and shaped as 'repeat's output.
  NodeCP lower(const Repeat& repeat, const Walk& walk) {
    // The walks carry the columns of 'from' the result reads and the excluded
    // elements read, the current vertex, the hop columns the result reads,
    // and, when they loop or the result reads it, the number of hops so far.
    ColumnVector carried =
        walk.from->outputsAmong(repeat.effectiveSourceColumns());
    if (walk.to == nullptr) {
      appendColumnsRead(walk.toKeys, carried);
    }
    appendColumnsRead(walk.excluded, carried);
    const auto hops = HopColumns::of(repeat);
    const size_t numKeys = walk.fromKeys.size();
    const bool loops = !repeat.maxHops().has_value() || *repeat.maxHops() > 1;
    const bool counts = loops || repeat.hopCount() != nullptr;
    const auto& distinct = repeat.distinct();
    const bool hasStart = distinct.has_value() &&
        distinct->kind == Repeat::Distinct::Kind::kVertices;
    const bool hasVisited = distinct.has_value();
    NodeCP anchor = makeAnchor(repeat, walk, carried, hops, counts);
    const auto& anchorColumns = anchor->outputColumns();

    WalkState state;
    NodeCP walks{nullptr};
    if (loops) {
      state = WalkState::of(
          createWithUnknownValues(anchorColumns),
          carried.size(),
          numKeys,
          /*numHopValues=*/0,
          hops.collected.size(),
          hasStart,
          hasVisited);
      walks = makeFixedPoint(repeat, walk, anchor, anchorColumns, state, hops);
    } else {
      auto [node, columns] = makeShortWalks(
          repeat, walk, anchor, anchorColumns, carried, hops, counts);
      walks = node;
      state = WalkState::of(
          std::move(columns),
          carried.size(),
          numKeys,
          hops.values.size(),
          hops.collected.size(),
          hasStart,
          hasVisited);
    }
    return makeResult(repeat, walk, walks, state, carried, hops);
  }

  // Returns the walks of zero hops: 'carried', the vertex 'from' leaves from,
  // NULL for each of 'hops.values', an empty array for each of
  // 'hops.collected', for a distinct the start vertex's identity and no
  // visited identities, and, when 'counts', a hop count of 0.
  NodeCP makeAnchor(
      const Repeat& repeat,
      const Walk& walk,
      const ColumnVector& carried,
      const HopColumns& hops,
      bool counts) {
    ExprVector exprs = toExprs(carried);
    ColumnVector columns = carried;
    for (ExprCP key : walk.fromKeys) {
      exprs.push_back(key);
      columns.push_back(Column::create("walk_vertex", key->value()));
    }
    for (ColumnCP column : hops.values) {
      exprs.push_back(builder().makeNull(column->value().type));
      columns.push_back(Column::create("walk_hop", column->value()));
    }
    for (ExprCP array : emptyArrays(hops)) {
      exprs.push_back(array);
      columns.push_back(Column::create("walk_array", array->value()));
    }
    const auto start = startVisited(repeat, walk);
    if (start.start != nullptr) {
      exprs.push_back(start.start);
      columns.push_back(Column::create("walk_start", start.start->value()));
    }
    if (start.visited != nullptr) {
      exprs.push_back(start.visited);
      columns.push_back(Column::create("walk_visited", start.visited->value()));
    }
    if (counts) {
      exprs.push_back(bigint(0));
      columns.push_back(
          Column::create("walk_hops", Value(toType(velox::BIGINT()))));
    }
    return builder().make<Project>(
        {walk.from, std::move(exprs), std::move(columns)});
  }

  // Returns 'walks' with at least 'minHops' hops, joined with 'to' or ending
  // at 'from' when 'to' is null, shaped as 'repeat's output. 'carried' are the
  // columns of 'from' and 'hops' those of the hop that 'state' carries.
  NodeCP makeResult(
      const Repeat& repeat,
      const Walk& walk,
      NodeCP walks,
      const WalkState& state,
      const ColumnVector& carried,
      const HopColumns& hops) {
    ExprVector predicates;
    if (repeat.minHops() > 0) {
      predicates.push_back(
          exprs_.makeGreaterThanOrEqual(state.hops, bigint(repeat.minHops())));
    }
    PlanSubstitutions toState;
    for (size_t i = 0; i < carried.size(); ++i) {
      toState.add(carried[i], state.carried[i]);
    }
    for (size_t i = 0; i < hops.values.size(); ++i) {
      toState.add(hops.values[i], state.hopValues[i]);
    }
    for (size_t i = 0; i < hops.collected.size(); ++i) {
      toState.add(hops.collected[i], state.arrays[i]);
    }
    if (walk.to == nullptr) {
      for (size_t i = 0; i < state.vertex.size(); ++i) {
        predicates.push_back(exprs_.makeEq(
            state.vertex[i], toState.apply(walk.toKeys[i], exprs_)));
      }
    }
    if (!predicates.empty()) {
      walks = builder().make<Filter>({walks, std::move(predicates)});
    }

    if (walk.to != nullptr) {
      ColumnVector joined = state.carried;
      appendAll(joined, state.hopValues);
      appendAll(joined, state.arrays);
      if (repeat.hopCount() != nullptr) {
        joined.push_back(state.hops);
      }
      if (visitedOutput(repeat) != nullptr) {
        joined.push_back(state.visited);
      }
      appendAll(joined, walk.to->outputsAmong(repeat.effectiveSourceColumns()));
      walks = builder().make<Join>({
          .left = walks,
          .right = walk.to,
          .joinType = velox::core::JoinType::kInner,
          .leftKeys = toExprs(state.vertex),
          .rightKeys = walk.toKeys,
          .outputColumns = std::move(joined),
      });
    }

    ExprVector outputExprs;
    outputExprs.reserve(repeat.outputColumns().size());
    for (ColumnCP source : repeat.effectiveSourceColumns()) {
      if (source == repeat.hopCount()) {
        outputExprs.push_back(state.hops);
      } else if (source == visitedOutput(repeat)) {
        outputExprs.push_back(state.visited);
      } else {
        outputExprs.push_back(toState.apply(source, exprs_));
      }
    }
    return builder().make<Project>(
        {walks, std::move(outputExprs), repeat.outputColumns()});
  }

  // Returns the FixedPoint that accumulates the walks from 'anchor' into
  // 'state'.
  NodeCP makeFixedPoint(
      const Repeat& repeat,
      const Walk& walk,
      NodeCP anchor,
      const ColumnVector& anchorColumns,
      const WalkState& state,
      const HopColumns& hops) {
    const Name name = queryCtx()->newName("walk");
    return builder().make<FixedPoint>(FixedPoint::withInvariantInputs(
        {
            .anchor = anchor,
            .step = makeStep(repeat, walk, name, state, hops, anchorColumns),
            .name = name,
            .outputColumns = state.columns,
            .sourceColumns = anchorColumns,
            // The step adds no rows once every walk has 'maxHops' hops, which
            // the loop sees one iteration later. Without 'maxHops', the step
            // drops walks the selection does not need, or walks that repeat an
            // element, which empties it; the recursion limit guards the loop.
            .maxIterations = repeat.maxHops().has_value()
                ? *repeat.maxHops() + 1
                : recursionLimit_,
        },
        builder()));
  }

  // Returns the walks of at most one hop and their columns: 'anchor' for zero
  // hops, and 'from' joined with the hop for one. 'minHops' is 0: one hop
  // exactly is a join.
  std::pair<NodeCP, ColumnVector> makeShortWalks(
      const Repeat& repeat,
      const Walk& walk,
      NodeCP anchor,
      const ColumnVector& anchorColumns,
      const ColumnVector& carried,
      const HopColumns& hops,
      bool counts) {
    NodeVector legs{anchor};
    QGVector<ColumnVector> legColumns{anchorColumns};
    if (repeat.maxHops() == 1) {
      NodeCP hopped = extendByOneHop(
          repeat,
          walk,
          walk.from,
          walk.fromKeys,
          carried,
          hops.values,
          hops.collected,
          emptyArrays(hops),
          startVisited(repeat, walk),
          counts ? bigint(0) : nullptr,
          anchorColumns);
      legs.push_back(hopped);
      legColumns.push_back(hopped->outputColumns());
    }
    if (legs.size() == 1) {
      return {legs.front(), std::move(legColumns.front())};
    }
    ColumnVector columns = createWithUnknownValues(anchorColumns);
    return {
        builder().make<UnionAll>(
            {std::move(legs), std::move(legColumns), columns}),
        columns};
  }

  // Extends the latest walks that have fewer than 'maxHops' hops by one hop,
  // and keeps the new walks 'repeat's selection may need.
  NodeCP makeStep(
      const Repeat& repeat,
      const Walk& walk,
      Name name,
      const WalkState& state,
      const HopColumns& hops,
      const ColumnVector& anchorColumns) {
    const auto read = state.withColumns(createWithUnknownValues(state.columns));
    NodeCP latest = builder().make<WorkingTable>({
        .name = name,
        .stateColumns = state.columns,
        .presentedColumns = state.columns,
        .outputColumns = read.columns,
        .readMode = WorkingTableReadMode::kLatestDelta,
    });
    ExprVector extensible;
    if (repeat.maxHops().has_value()) {
      extensible.push_back(
          exprs_.makeLessThan(read.hops, bigint(*repeat.maxHops())));
    }
    VisitedState visited;
    if (const auto& distinct = repeat.distinct()) {
      visited.start = read.start;
      visited.visited = read.visited;
      // The anchor's columns start with the carried ones, which the excluded
      // elements read.
      PlanSubstitutions toRead;
      for (size_t i = 0; i < read.carried.size(); ++i) {
        toRead.add(anchorColumns[i], read.carried[i]);
      }
      visited.excluded = toRead.apply(walk.excluded, exprs_);
      if (distinct->kind == Repeat::Distinct::Kind::kVertices) {
        visited.current = exprs_.makeComposite(toExprs(read.vertex));
        // The current vertex joins the visited ones when the walk leaves it.
        for (ExprCP element : visited.excluded) {
          extensible.push_back(exprs_.makeOr(
              exprs_.makeEq(read.hops, bigint(0)),
              exprs_.makeNot(exprs_.makeEq(visited.current, element))));
        }
      }
      // A walk that has returned to its start ends there.
      if (distinct->closes) {
        extensible.push_back(exprs_.makeOr(
            exprs_.makeEq(read.hops, bigint(0)),
            exprs_.makeNot(exprs_.makeEq(visited.current, read.start))));
      }
    }
    NodeCP extended = extendByOneHop(
        repeat,
        walk,
        extensible.empty()
            ? latest
            : builder().make<Filter>({latest, std::move(extensible)}),
        toExprs(read.vertex),
        read.carried,
        /*hopValues=*/{},
        hops.collected,
        toExprs(read.arrays),
        visited,
        read.hops,
        anchorColumns);
    if (!repeat.selection().has_value()) {
      return extended;
    }
    return keepSelected(repeat, name, state, extended);
  }

  // A walk's search state: the columns it carries, its current vertex, and
  // min(hops, minHops). Walks with one search state extend to the same ends
  // with the same added hops, and those with at least 'minHops' hops all
  // qualify, so of the walks a state holds, the ones with the fewest hops make
  // each group of the Repeat's result complete (see Repeat::Selection).
  //
  // Returns 'walks' with a column for each part of the search state, and
  // those columns. 'walks' outputs the columns of 'state'.
  std::pair<NodeCP, ColumnVector>
  withSearchState(const Repeat& repeat, NodeCP walks, const WalkState& state) {
    ColumnVector key = state.carried;
    appendAll(key, state.vertex);
    if (repeat.minHops() == 0) {
      return {walks, std::move(key)};
    }
    ExprCP minHops = bigint(repeat.minHops());
    ColumnCP depth =
        Column::create("walk_depth", Value(toType(velox::BIGINT())));
    ExprVector exprs = toExprs(walks->outputColumns());
    exprs.push_back(exprs_.makeIf(
        exprs_.makeLessThan(state.hops, minHops), state.hops, minHops));
    ColumnVector columns = walks->outputColumns();
    columns.push_back(depth);
    key.push_back(depth);
    return {
        builder().make<Project>({walks, std::move(exprs), std::move(columns)}),
        std::move(key)};
  }

  // Returns the walks in 'extended', the new walks of one iteration of the
  // loop that accumulates 'state' under 'name', that 'repeat's selection may
  // need. With a selection of k, a new walk is kept when:
  // - kWalks: its rank among this iteration's walks with its search state,
  //   plus the number of earlier walks with that state, is at most k;
  // - kLengths: fewer than k hop counts reached its search state earlier.
  // A state then holds at most k walks, or the walks of k hop counts, so the
  // loop ends.
  NodeCP keepSelected(
      const Repeat& repeat,
      Name name,
      const WalkState& state,
      NodeCP extended) {
    const auto& selection = *repeat.selection();
    // A RowNumber limit holds an int32; no search state reaches that many walks
    // in practice.
    const auto count = static_cast<int32_t>(std::min<int64_t>(
        selection.count, std::numeric_limits<int32_t>::max()));
    auto [walks, walkKey] = withSearchState(
        repeat, extended, state.withColumns(extended->outputColumns()));
    auto [earlier, earlierKey, earlierHops] =
        earlierSearchStates(repeat, name, state);

    // The joins with the earlier walks come first: those are placed like the
    // state, so the new walks move to them, and the ranks after the joins need
    // no other placement.
    if (selection.kind == Repeat::Selection::Kind::kLengths) {
      // One row per hop count of a state, then the states with k of them.
      ColumnVector partition = earlierKey;
      partition.push_back(earlierHops);
      earlier = onePerKey(earlier, partition);
      if (count > 1) {
        earlier = keysWithAtLeast(earlier, earlierKey, count);
      }
      return withoutStates(
          walks, walkKey, earlier, earlierKey, extended->outputColumns());
    }

    if (count == 1) {
      NodeCP kept = withoutStates(
          walks, walkKey, earlier, earlierKey, walks->outputColumns());
      return narrowTo(onePerKey(kept, walkKey), extended->outputColumns());
    }

    // rank + earlier walks <= k, with no earlier walks for a state the left
    // join does not find.
    const Value bigintValue{toType(velox::BIGINT())};
    ColumnCP numEarlier = Column::create("walk_num_earlier", bigintValue);
    ColumnVector countColumns = earlierKey;
    countColumns.push_back(numEarlier);
    NodeCP counts = builder().make<Aggregation>({
        .input = earlier,
        .groupingKeys = toExprs(earlierKey),
        .aggregates = {exprs_.makeCountStar(bigintValue)},
        .outputColumns = std::move(countColumns),
    });
    ColumnCP joinedNumEarlier = Column::createForNullExtendedValue(numEarlier);
    ColumnVector joinedColumns = walks->outputColumns();
    joinedColumns.push_back(joinedNumEarlier);
    ColumnVector joinedSources = walks->outputColumns();
    joinedSources.push_back(numEarlier);
    NodeCP joined = builder().make<Join>({
        .left = walks,
        .right = counts,
        .joinType = velox::core::JoinType::kLeft,
        .leftKeys = toExprs(walkKey),
        .rightKeys = toExprs(earlierKey),
        .nullAsValue = true,
        .outputColumns = joinedColumns,
        .sourceColumns = std::move(joinedSources),
    });
    auto [ranked, rank] = withRank(joined, walkKey, count);
    NodeCP kept = builder().make<Filter>(
        {ranked,
         {exprs_.makeLessThanOrEqual(
             exprs_.makeBigintAdd(
                 rank, exprs_.makeCoalesce(joinedNumEarlier, bigint(0))),
             bigint(count))}});
    return narrowTo(kept, extended->outputColumns());
  }

  // Returns 'node' narrowed to 'columns', which it outputs.
  NodeCP narrowTo(NodeCP node, const ColumnVector& columns) {
    if (node->outputColumns() == columns) {
      return node;
    }
    return builder().make<Project>({node, toExprs(columns), columns});
  }

  // Returns the search states and hop counts of the walks the loop that
  // accumulates 'state' under 'name' holds so far. The read presents columns
  // of its own, since the joins with the new walks see both, and the states
  // keep the read's columns, so they stay placed like the state.
  std::tuple<NodeCP, ColumnVector, ColumnCP>
  earlierSearchStates(const Repeat& repeat, Name name, const WalkState& state) {
    ColumnVector readColumns;
    readColumns.reserve(state.columns.size());
    for (ColumnCP column : state.columns) {
      readColumns.push_back(
          Column::create("walk_earlier", Value(column->value().type)));
    }
    NodeCP read = builder().make<WorkingTable>({
        .name = name,
        .stateColumns = state.columns,
        .presentedColumns = state.columns,
        .outputColumns = readColumns,
        .readMode = WorkingTableReadMode::kAccumulated,
    });
    const auto readState = state.withColumns(std::move(readColumns));
    auto [keyed, key] = withSearchState(repeat, read, readState);
    ColumnVector columns = key;
    columns.push_back(readState.hops);
    return {
        builder().make<Project>({keyed, toExprs(columns), columns}),
        std::move(key),
        readState.hops};
  }

  // Returns one row of 'input' per value of 'key'.
  NodeCP onePerKey(NodeCP input, const ColumnVector& key) {
    return builder().make<RowNumber>({
        .input = input,
        .partitionKeys = toExprs(key),
        .limit = 1,
        .rankColumn = nullptr,
        .outputColumns = input->outputColumns(),
    });
  }

  // Returns up to 'count' rows of 'input' per value of 'key', each with its
  // rank among them, and the rank's column.
  std::pair<NodeCP, ColumnCP>
  withRank(NodeCP input, const ColumnVector& key, int32_t count) {
    ColumnCP rank = Column::create("walk_rank", Value(toType(velox::BIGINT())));
    ColumnVector columns = input->outputColumns();
    columns.push_back(rank);
    return {
        builder().make<RowNumber>({
            .input = input,
            .partitionKeys = toExprs(key),
            .limit = count,
            .rankColumn = rank,
            .outputColumns = std::move(columns),
        }),
        rank};
  }

  // Returns one row of 'input' for each 'key' with at least 'count' rows.
  NodeCP keysWithAtLeast(NodeCP input, const ColumnVector& key, int32_t count) {
    auto [ranked, rank] = withRank(input, key, count);
    return builder().make<Filter>(
        {ranked, {exprs_.makeEq(rank, bigint(count))}});
  }

  // Returns 'outputColumns' of the rows of 'walks' whose 'walkKey' is not
  // among the 'statesKey' of 'states'. NULL compares as a value, so a state
  // with a NULL carried column matches itself and its walks stop.
  NodeCP withoutStates(
      NodeCP walks,
      const ColumnVector& walkKey,
      NodeCP states,
      const ColumnVector& statesKey,
      ColumnVector outputColumns) {
    return builder().make<Join>({
        .left = walks,
        .right = states,
        .joinType = velox::core::JoinType::kAnti,
        .leftKeys = toExprs(walkKey),
        .rightKeys = toExprs(statesKey),
        .nullAsValue = true,
        .outputColumns = std::move(outputColumns),
    });
  }

  // Returns the walks of zero hops' part of the state for 'repeat's distinct:
  // the identity of the vertex they leave from and no visited identities.
  VisitedState startVisited(const Repeat& repeat, const Walk& walk) {
    const auto& distinct = repeat.distinct();
    if (!distinct.has_value()) {
      return {};
    }
    return {
        .start = distinct->kind == Repeat::Distinct::Kind::kVertices
            ? exprs_.makeComposite(walk.fromKeys)
            : nullptr,
        .visited = builder().makeEmptyArray(toType(
            velox::ARRAY(toTypePtr(distinct->identityType(walk.fromKeys))))),
        .excluded = walk.excluded,
    };
  }

  // Returns the output that holds 'repeat's visited identities, or null.
  static ColumnCP visitedOutput(const Repeat& repeat) {
    return repeat.distinct().has_value() ? repeat.distinct()->visited : nullptr;
  }

  // Returns the conditions for a hop to extend walks whose distinct part is
  // 'visited': the identities the hop adds are not among those the walks
  // visited, and differ from the vertex they left from, which only the vertex
  // a walk that closes reaches may equal. The elements inside the hop also
  // differ from the excluded ones; the vertex it reaches may be the walk's
  // end. Within the hop, they differ already (see distinctHops).
  ExprVector extensionChecks(
      const Repeat::Distinct& distinct,
      const Walk& walk,
      const VisitedState& visited) {
    ExprVector checks;
    const auto notVisited = [&](ExprCP identity) {
      checks.push_back(
          exprs_.makeNot(exprs_.makeArrayContains(visited.visited, identity)));
    };
    const auto notStart = [&](ExprCP identity) {
      return exprs_.makeNot(exprs_.makeEq(identity, visited.start));
    };
    for (ExprCP element : distinct.hopElements) {
      notVisited(element);
      if (distinct.kind == Repeat::Distinct::Kind::kVertices) {
        checks.push_back(notStart(element));
      }
      for (ExprCP excluded : visited.excluded) {
        checks.push_back(exprs_.makeNot(exprs_.makeEq(element, excluded)));
      }
    }
    if (distinct.kind == Repeat::Distinct::Kind::kEdges) {
      return checks;
    }
    ExprCP destination = exprs_.makeComposite(walk.hopTo);
    notVisited(destination);
    if (distinct.closes) {
      // Reaches the start, or a vertex other than the current one.
      checks.push_back(exprs_.makeOr(
          exprs_.makeEq(destination, visited.start),
          exprs_.makeNot(
              exprs_.makeEq(destination, exprs_.makeComposite(walk.hopFrom)))));
    } else {
      checks.push_back(notStart(destination));
    }
    return checks;
  }

  // Returns the identities walks whose distinct part is 'visited' have
  // visited after one more hop: their current vertex unless they have no hops
  // yet, and the identities the hop adds other than its two vertices.
  ExprCP extendVisited(
      const Repeat::Distinct& distinct,
      const VisitedState& visited,
      ExprCP hops) {
    ExprCP result = visited.visited;
    if (visited.current != nullptr) {
      result = exprs_.makeIf(
          exprs_.makeGreaterThanOrEqual(hops, bigint(1)),
          exprs_.makeArrayAppend(result, visited.current),
          result);
    }
    for (ExprCP element : distinct.hopElements) {
      result = exprs_.makeArrayAppend(result, element);
    }
    return result;
  }

  // Joins 'walks' with the hop on 'vertex' and the hop's source, keeping all of
  // the walks' columns so the join's input needs no projection, and for a
  // distinct, keeps the joined rows that repeat no element. Returns the
  // walks' 'carried' columns, the hop's destination as the current vertex,
  // 'hopValues', 'arrays' extended by the hop's value of each of
  // 'collected', the distinct part of the state after the hop, and 'hops' plus
  // one when set, as new columns named like 'anchorColumns'. 'visited' is the
  // walks' distinct part.
  NodeCP extendByOneHop(
      const Repeat& repeat,
      const Walk& walk,
      NodeCP walks,
      ExprVector vertex,
      const ColumnVector& carried,
      const ColumnVector& hopValues,
      const ColumnVector& collected,
      const ExprVector& arrays,
      const VisitedState& visited,
      ExprCP hops,
      const ColumnVector& anchorColumns) {
    const auto& distinct = repeat.distinct();
    ExprVector checks;
    ExprCP extendedVisited{nullptr};
    if (distinct.has_value()) {
      checks = extensionChecks(*distinct, walk, visited);
      extendedVisited = extendVisited(*distinct, visited, hops);
    }

    ExprVector exprs = toExprs(carried);
    appendAll(exprs, walk.hopTo);
    appendAll(exprs, toExprs(hopValues));
    // A walk from the end meets the hops in reverse, so it prepends.
    for (size_t i = 0; i < arrays.size(); ++i) {
      exprs.push_back(
          walk.fromEnd ? exprs_.makeArrayPrepend(collected[i], arrays[i])
                       : exprs_.makeArrayAppend(arrays[i], collected[i]));
    }
    if (visited.start != nullptr) {
      exprs.push_back(visited.start);
    }
    if (extendedVisited != nullptr) {
      exprs.push_back(extendedVisited);
    }
    if (hops != nullptr) {
      exprs.push_back(exprs_.makeBigintAdd(hops, bigint(1)));
    }

    ColumnVector joined = walks->outputColumns();
    appendColumnsRead(exprs, joined);
    appendColumnsRead(checks, joined);
    auto simplified = nodeSimplifier_.make(
        Join::Key{
            .left = walks,
            .right = walk.hop,
            .joinType = velox::core::JoinType::kInner,
            .leftKeys = std::move(vertex),
            .rightKeys = walk.hopFrom,
            .outputColumns = std::move(joined),
        },
        {walks, {}},
        {walk.hop, {}});
    NodeCP extended = nodeSimplifier_.materialize(simplified);
    // What reads the join reads its substitutions: the walks' vertex for the
    // hop's keys, which the join makes equal.
    checks = simplified.substitutions.apply(checks, exprs_);
    exprs = simplified.substitutions.apply(exprs, exprs_);
    if (!checks.empty()) {
      extended = builder().make<Filter>({extended, std::move(checks)});
    }
    return builder().make<Project>(
        {extended, std::move(exprs), createWithUnknownValues(anchorColumns)});
  }

  ExprFactory exprs_;
  ExprSimplifier exprSimplifier_;
  NodeSimplifier nodeSimplifier_;
  EstimateProvider estimates_;
  // Bound on the iterations of a walk without 'maxHops'.
  const int32_t recursionLimit_;
};

} // namespace

NodeCP LowerRepeatPass::run(
    NodeCP root,
    Builder& builder,
    velox::core::ExpressionEvaluator& evaluator,
    int32_t recursionLimit) {
  return Lowering(builder, evaluator, recursionLimit).rewrite(root);
}

} // namespace facebook::axiom::optimizer

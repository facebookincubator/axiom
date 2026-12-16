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

#include "axiom/optimizer/GraphMatchLowering.h"

#include <algorithm>
#include <array>
#include <limits>
#include <numeric>

#include "axiom/optimizer/AppendAll.h"

namespace facebook::axiom::optimizer {

namespace lp = logical_plan;

namespace {

using Scope = Translator::Scope;
using Translated = Translator::Translated;

// Fails for a pattern name used in a predicate other than to read a property,
// such as a = b, which compares elements, and for a subquery. 'lambdaNames'
// are the parameters of the lambdas around 'expr', which are not pattern names.
void checkPropertyReads(
    const lp::Expr& expr,
    const folly::F14FastSet<std::string>& lambdaNames) {
  if (expr.isSpecialForm() &&
      expr.as<lp::SpecialFormExpr>()->form() == lp::SpecialForm::kDereference &&
      expr.inputAt(0)->isInputReference()) {
    return;
  }
  VELOX_NYI_CHECK(
      !expr.isInputReference() ||
          lambdaNames.contains(expr.as<lp::InputReferenceExpr>()->name()),
      "Graph pattern name outside a property reference is not supported "
      "yet: {}",
      expr.as<lp::InputReferenceExpr>()->name());
  VELOX_NYI_CHECK(
      !expr.isSubquery(),
      "Subquery in a graph pattern predicate is not supported yet");
  if (expr.isLambda()) {
    const auto* lambda = expr.as<lp::LambdaExpr>();
    auto names = lambdaNames;
    names.insert(
        lambda->signature()->names().begin(),
        lambda->signature()->names().end());
    checkPropertyReads(*lambda->body(), names);
    return;
  }
  for (const auto& input : expr.inputs()) {
    checkPropertyReads(*input, lambdaNames);
  }
}

void checkPropertyReads(const lp::Expr& expr) {
  checkPropertyReads(expr, {});
}

// Returns the repetition of 'term' if it is an edge pattern or a subpath that
// repeats other than exactly once, or null. A pattern repeated exactly once
// matches like one without repetition.
const lp::GraphRepetition* walkRepetitionOf(const lp::GraphPatternTerm& term) {
  const auto& repetition = term.repetition();
  if (repetition.has_value() &&
      (repetition->min != 1 || repetition->max != 1)) {
    return &*repetition;
  }
  return nullptr;
}

// Returns 'bound', a number of hops of a repetition, as a loop counts them.
int32_t toHops(int64_t bound) {
  VELOX_USER_CHECK_LT(
      bound,
      std::numeric_limits<int32_t>::max(),
      "Graph repetition bound is too large: {}",
      bound);
  return static_cast<int32_t>(bound);
}

// Returns the upper bound of 'repetition', or nullopt for none.
std::optional<int32_t> maxHopsOf(const lp::GraphRepetition& repetition) {
  if (!repetition.max.has_value()) {
    return std::nullopt;
  }
  return toHops(*repetition.max);
}

// Returns which walks of a repetition 'selector' needs, or nullopt for all.
// The selector partitions a path's matches by its endpoints and orders them by
// length. The walks of one group (see Repeat::Selection) extend to paths that
// differ only in the walk, and whose lengths order as the walks' hop counts,
// so the paths the selector keeps go through walks the Repeat returns. Nothing
// between the two reads a walk's hops: term predicates outside a repetition
// cannot read its names, and path lengths are read only in COLUMNS.
std::optional<Repeat::Selection> selectionOf(
    const lp::GraphPathSelector& selector) {
  using Kind = lp::GraphPathSelector::Kind;
  using SelectionKind = Repeat::Selection::Kind;
  const int64_t count = selector.count.value_or(1);
  switch (selector.kind) {
    case Kind::kAll:
      return std::nullopt;
    case Kind::kAny:
    case Kind::kAnyShortest:
    case Kind::kShortest:
      return Repeat::Selection{.kind = SelectionKind::kWalks, .count = count};
    case Kind::kAllShortest:
    case Kind::kShortestGroups:
      return Repeat::Selection{.kind = SelectionKind::kLengths, .count = count};
  }
  VELOX_UNREACHABLE();
}

// True if 'selector' drops matches of a path, which holds a repetition or an
// optional subpath when 'repeats'. Without one, every match has one length, so
// only the selectors that keep up to k matches drop any.
bool selectorLimits(const lp::GraphPathSelector& selector, bool repeats) {
  const auto selection = selectionOf(selector);
  return selection.has_value() &&
      (repeats || selection->kind == Repeat::Selection::Kind::kWalks);
}

// Returns true if 'term' is an optional subpath, '( ... )?'.
bool isOptional(const lp::GraphPatternTerm& term) {
  return term.is(lp::GraphPatternTerm::Kind::kSubpath) &&
      term.as<lp::GraphSubpathPattern>()->optional();
}

// Returns true if 'terms', or a plain subpath among them, hold a repetition or
// an optional subpath, so their matches vary in length.
bool hasWalkRepetition(const std::vector<lp::GraphPatternTermPtr>& terms) {
  return std::any_of(terms.begin(), terms.end(), [](const auto& term) {
    if (walkRepetitionOf(*term) != nullptr || isOptional(*term)) {
      return true;
    }
    return term->is(lp::GraphPatternTerm::Kind::kSubpath) &&
        hasWalkRepetition(
               term->template as<lp::GraphSubpathPattern>()->terms());
  });
}

// Returns true if 'terms', or a subpath among them, hold a repetition with no
// upper bound.
bool hasUnboundedRepetition(const std::vector<lp::GraphPatternTermPtr>& terms) {
  return std::any_of(terms.begin(), terms.end(), [](const auto& term) {
    const auto& repetition = term->repetition();
    if (repetition.has_value() && !repetition->max.has_value()) {
      return true;
    }
    return term->is(lp::GraphPatternTerm::Kind::kSubpath) &&
        hasUnboundedRepetition(
               term->template as<lp::GraphSubpathPattern>()->terms());
  });
}

[[noreturn]] void failGroupRead(std::string_view name) {
  VELOX_NYI(
      "Reading a repeated graph pattern outside its own pattern is not "
      "supported yet: {}",
      name);
}

// Fails if 'expr' reads a pattern name in 'names'.
void checkNoGroupReads(
    const lp::Expr& expr,
    const folly::F14FastSet<std::string>& names) {
  if (expr.isInputReference()) {
    const auto& name = expr.as<lp::InputReferenceExpr>()->name();
    if (names.contains(name)) {
      failGroupRead(name);
    }
  }
  for (const auto& input : expr.inputs()) {
    checkNoGroupReads(*input, names);
  }
  if (expr.isLambda()) {
    checkNoGroupReads(*expr.as<lp::LambdaExpr>()->body(), names);
  }
}

} // namespace

std::optional<Translated> Translator::GraphMatchLowering::lower(
    const LpNameSet& required) {
  recordPropertyReads(required);
  const auto& paths = match_.paths();
  for (size_t i = 0; i < paths.size(); ++i) {
    addPath(paths[i], i);
  }
  recordPathLengths();
  for (auto& element : elements_) {
    element.properties = lp::PropertyGraph::properties(element.labelTables);
  }
  if (match_.predicate() != nullptr) {
    checkPropertyReads(*match_.predicate());
  }
  checkGroupReads();
  if (!narrow()) {
    return std::nullopt;
  }

  copySharedElements();
  const auto foldedEnds = fold();
  bindZeroHopNames();
  for (size_t i = 0; i < elements_.size(); ++i) {
    if (elements_[i].isVertex() && !elements_[i].folds() &&
        !elements_[i].inZeroHops) {
      buildVertex(elements_[i]);
    }
  }
  for (size_t i = 0; i < elements_.size(); ++i) {
    if (elements_[i].isEdge() && !elements_[i].inZeroHops) {
      buildEdge(i, foldedEnds[i]);
    }
  }
  bindPatternNames();
  connect();
  walked_.assign(repetitions_.size(), false);
  hopCounts_.assign(repetitions_.size(), nullptr);
  visited_.assign(repetitions_.size(), nullptr);
  checkedAfter_.assign(repetitions_.size(), {});
  buildHops();

  // Paths that share no name join with a cross product: no connection links
  // two components.
  const auto groups = components();
  std::vector<NodeCP> nodes;
  for (const auto& component : groups) {
    nodes.push_back(lowerComponent(component));
  }
  NodeCP node = join(groups, std::move(nodes));
  bindSingleRepetitionNames();

  ExprVector conjuncts;
  if (match_.predicate() != nullptr) {
    conjuncts =
        translatePredicates({match_.predicate().get()}, /*path=*/std::nullopt);
  }
  Scope scope = outputs(required);
  if (conjuncts.empty()) {
    return Translated{node, std::move(scope)};
  }
  return translator_.simplifyFilter(
      node,
      std::move(conjuncts),
      std::move(scope),
      /*propagateConstants=*/true);
}

void Translator::GraphMatchLowering::recordPropertyReads(
    const LpNameSet& required) {
  for (size_t i = 0; i < match_.outputs().size(); ++i) {
    const auto& output = *match_.outputs()[i];
    if (output.is(lp::GraphMatchOutput::Kind::kProperty) &&
        required.contains(match_.outputNames()[i])) {
      propertyReads_[output.pattern()].insert(
          output.as<lp::GraphPropertyOutput>()->property());
    }
  }
  if (match_.predicate() != nullptr) {
    recordPredicateReads(*match_.predicate());
  }
}

void Translator::GraphMatchLowering::recordPredicateReads(
    const lp::Expr& expr) {
  if (expr.isSpecialForm() &&
      expr.as<lp::SpecialFormExpr>()->form() == lp::SpecialForm::kDereference &&
      expr.inputAt(0)->isInputReference()) {
    const auto& pattern = *expr.inputAt(0)->as<lp::InputReferenceExpr>();
    const auto& field = expr.inputAt(1)->as<lp::ConstantExpr>()->value();
    const auto& row = pattern.type()->asRow();
    propertyReads_[pattern.name()].insert(
        field->kind() == velox::TypeKind::VARCHAR
            ? field->value<velox::TypeKind::VARCHAR>()
            : row.nameOf(field->value<velox::TypeKind::INTEGER>()));
    return;
  }
  for (const auto& input : expr.inputs()) {
    recordPredicateReads(*input);
  }
  if (expr.isLambda()) {
    recordPredicateReads(*expr.as<lp::LambdaExpr>()->body());
  }
}

void Translator::GraphMatchLowering::recordPathLengths() {
  for (size_t i = 0; i < repetitions_.size(); ++i) {
    for (const auto& name : repetitions_[i].lengthNames) {
      pathLengths_.at(name).repetitions.push_back(i);
    }
    paths_[repetitions_[i].path].length.repetitions.push_back(i);
  }
  for (size_t i = 0; i < paths_.size(); ++i) {
    if (const auto& name = match_.paths()[i].name; !name.empty()) {
      pathLengths_.emplace(name, paths_[i].length);
    }
  }
}

folly::F14FastSet<std::string> Translator::GraphMatchLowering::groupNames()
    const {
  folly::F14FastSet<std::string> names;
  for (const auto& path : match_.paths()) {
    lp::GraphPatternTerm::collectGroupNames(path.terms, names);
  }
  return names;
}

void Translator::GraphMatchLowering::checkGroupReads() const {
  const auto names = groupNames();
  if (names.empty()) {
    return;
  }
  // A repeated pattern's own predicates read its names once per repetition,
  // and the match predicate reads them as arrays.
  std::function<void(const std::vector<lp::GraphPatternTermPtr>&)> checkTerms =
      [&](const auto& terms) {
        for (const auto& term : terms) {
          if (term->repetition().has_value()) {
            continue;
          }
          if (term->predicate() != nullptr) {
            checkNoGroupReads(*term->predicate(), names);
          }
          if (term->is(lp::GraphPatternTerm::Kind::kSubpath)) {
            checkTerms(term->template as<lp::GraphSubpathPattern>()->terms());
          }
        }
      };
  for (const auto& path : match_.paths()) {
    checkTerms(path.terms);
  }
}

void Translator::GraphMatchLowering::copySharedElements() {
  const auto numElements = elements_.size();
  for (size_t original = 0; original < numElements; ++original) {
    bool limited = false;
    // Copy the set: the loop moves paths from the original to its copies.
    const auto paths = elements_[original].paths;
    for (const auto path : paths) {
      if (!selectorLimits(paths_[path].selector, paths_[path].repeats)) {
        continue;
      }
      if (!limited) {
        limited = true;
        continue;
      }
      // A name under a repetition is bound in one path only, so a repetition's
      // elements are never copied and need no remapping below.
      VELOX_CHECK(
          !elements_[original].inRepetition,
          "Element in a repetition is shared by several paths: {}",
          elements_[original].name);
      Element copy = elements_[original];
      copy.paths = {path};
      elements_[original].paths.erase(path);
      const auto index = elements_.size();
      elements_.push_back(std::move(copy));
      elements_[original].needsIdentity = true;
      elements_[index].needsIdentity = true;
      copies_.push_back({original, index, path});

      for (auto& occurrence : occurrences_) {
        if (occurrence.path != path) {
          continue;
        }
        for (auto* element :
             {&occurrence.edge, &occurrence.from, &occurrence.to}) {
          if (*element == original) {
            *element = index;
          }
        }
      }
      for (auto& repetition : repetitions_) {
        if (repetition.path != path) {
          continue;
        }
        for (auto* element : {&repetition.from, &repetition.to}) {
          if (*element == original) {
            *element = index;
          }
        }
      }
      auto& pathInfo = paths_[path];
      if (pathInfo.first == original) {
        pathInfo.first = index;
      }
      if (pathInfo.last == original) {
        pathInfo.last = index;
      }
      // The mode compares the elements this path binds, so its own copy.
      std::ranges::replace(pathInfo.vertices, original, index);
      std::ranges::replace(pathInfo.edges, original, index);
    }
  }
}

std::vector<std::vector<Translator::GraphMatchLowering::EdgeEnd>>
Translator::GraphMatchLowering::fold() {
  // A selector partitions a path's matches by its endpoints' identities, and
  // a mode compares the identities of the path's vertices or edges.
  for (const auto& path : paths_) {
    if (selectorLimits(path.selector, path.repeats)) {
      elements_[path.first].needsIdentity = true;
      elements_[path.last].needsIdentity = true;
    }
    for (const auto element : path.comparedElements()) {
      elements_[element].needsIdentity = true;
    }
  }
  // A walk joins its ends, and the hops of a repeated subpath, on their
  // identities.
  for (const auto& repetition : repetitions_) {
    elements_[repetition.from].needsIdentity = true;
    elements_[repetition.to].needsIdentity = true;
    if (!repetition.edge.has_value()) {
      elements_[repetition.first].needsIdentity = true;
      elements_[repetition.last].needsIdentity = true;
    }
    // A trail's walks visit their edges' identities.
    if (repetition.edge.has_value() &&
        paths_[repetition.path].comparesEdges()) {
      elements_[*repetition.edge].needsIdentity = true;
    }
  }
  // The edges at each vertex's ends, one entry per end.
  std::vector<std::vector<size_t>> edgesAt(elements_.size());
  for (const auto& occurrence : occurrences_) {
    for (const auto& end : occurrence.ends()) {
      ++vertexAt(end.vertex).numEdgeEnds;
      edgesAt.at(end.vertex).push_back(occurrence.edge);
    }
  }
  const auto betweenEdges = [&](size_t vertex) {
    const auto& edges = edgesAt[vertex];
    return edges.size() == 2 && edges[0] != edges[1] &&
        !elements_[edges[0]].inZeroHops && !elements_[edges[1]].inZeroHops;
  };
  std::vector<std::vector<EdgeEnd>> foldedEnds(elements_.size());
  for (const auto& occurrence : occurrences_) {
    for (const auto& end : occurrence.ends()) {
      auto& vertex = vertexAt(end.vertex);
      if (vertex.folded ||
          !(vertex.numEdgeEnds == 1 ||
            (betweenEdges(end.vertex) && isEdgeRow(occurrence.edge, end)))) {
        continue;
      }
      vertex.folded = true;
      vertex.foldedEdge = occurrence.edge;
      vertex.foldedAtSource = end.source;
      foldedEnds.at(occurrence.edge).push_back(end);
    }
  }
  return foldedEnds;
}

size_t Translator::GraphMatchLowering::bind(
    const lp::GraphElementPattern& pattern) {
  const bool edge = pattern.is(lp::GraphPatternTerm::Kind::kEdge);
  const auto tables = pattern.matchingTables(graph_);
  const auto& name = pattern.name();

  // A name bound before matches only the tables every pattern with the name
  // matches.
  if (const auto it = elementByName_.find(name); it != elementByName_.end()) {
    lp::PropertyGraph::intersectTables(
        elements_[it->second].labelTables, tables);
    return it->second;
  }

  if (!name.empty()) {
    elementByName_.emplace(name, elements_.size());
  }
  using State = decltype(Element::state);
  elements_.push_back(
      {.name = name,
       .labelTables = tables,
       .state = edge ? State{EdgeState{}} : State{VertexState{}}});
  return elements_.size() - 1;
}

void Translator::GraphMatchLowering::bindAdjacent(
    const lp::GraphVertexPattern& pattern,
    size_t index) {
  auto& element = elements_[index];
  lp::PropertyGraph::intersectTables(
      element.labelTables, pattern.matchingTables(graph_));

  const auto& name = pattern.name();
  if (name.empty()) {
    return;
  }
  const auto [it, inserted] = elementByName_.emplace(name, index);
  VELOX_NYI_CHECK(
      inserted || it->second == index,
      "Adjacent graph vertex patterns whose names bind different vertices "
      "are not supported yet: {}",
      name);
  if (element.name.empty()) {
    element.name = name;
  }
}

void Translator::GraphMatchLowering::addPath(
    const lp::GraphPathPattern& path,
    size_t pathIndex) {
  Path& pathInfo = paths_.emplace_back();
  pathInfo.selector = path.selector;
  pathInfo.repeats = hasWalkRepetition(path.terms);
  VELOX_USER_CHECK(
      !hasUnboundedRepetition(path.terms) ||
          selectionOf(path.selector).has_value() ||
          path.mode != lp::GraphPathMode::kWalk,
      "Graph repetition without an upper bound must be under a selector "
      "other than ALL or a path mode other than WALK");
  pathInfo.mode = path.mode;

  TermCursor cursor{.path = pathIndex, .predicates = &pathInfo.predicates};
  addTerms(path.terms, cursor);
  VELOX_NYI_CHECK(
      !cursor.pendingEdge.has_value(),
      "Graph edge pattern without a vertex pattern after it is not "
      "supported yet");
  VELOX_NYI_CHECK(
      !cursor.pendingRepetition.has_value(),
      "Graph edge pattern without a vertex pattern after it is not "
      "supported yet");
  pathInfo.length.edges = cursor.numEdges;
  pathInfo.first = cursor.first.value();
  pathInfo.last = cursor.vertex.value();
}

void Translator::GraphMatchLowering::addTerms(
    const std::vector<lp::GraphPatternTermPtr>& terms,
    TermCursor& cursor) {
  for (const auto& term : terms) {
    const auto* repetition = walkRepetitionOf(*term);
    if (term->predicate() != nullptr) {
      checkPropertyReads(*term->predicate());
      // A repeated pattern's predicate applies to each hop, and an optional
      // subpath's to its one hop.
      if (repetition == nullptr && !isOptional(*term)) {
        cursor.predicates->push_back(term->predicate().get());
      }
    }
    switch (term->kind()) {
      case lp::GraphPatternTerm::Kind::kVertex:
        addVertex(*term->as<lp::GraphVertexPattern>(), cursor);
        break;
      case lp::GraphPatternTerm::Kind::kEdge:
        addEdge(*term->as<lp::GraphEdgePattern>(), repetition, cursor);
        break;
      case lp::GraphPatternTerm::Kind::kSubpath:
        addSubpath(*term->as<lp::GraphSubpathPattern>(), repetition, cursor);
        break;
    }
  }
}

void Translator::GraphMatchLowering::addVertex(
    const lp::GraphVertexPattern& pattern,
    TermCursor& cursor) {
  if (cursor.atVertex()) {
    bindAdjacent(pattern, *cursor.vertex);
    return;
  }

  const auto index = bind(pattern);
  elements_[index].paths.insert(cursor.path);
  paths_[cursor.path].vertices.push_back(index);
  if (!cursor.vertex.has_value()) {
    cursor.first = index;
  }
  if (cursor.pendingEdge.has_value()) {
    cursor.pendingEdge->to = index;
    occurrences_.push_back(*cursor.pendingEdge);
    cursor.pendingEdge.reset();
  }
  if (cursor.pendingRepetition.has_value()) {
    cursor.pendingRepetition->to = index;
    VELOX_CHECK_EQ(
        cursor.pendingRepetition->verticesEnd,
        paths_[cursor.path].vertices.size() - 1);
    repetitions_.push_back(std::move(*cursor.pendingRepetition));
    cursor.pendingRepetition.reset();
  }
  cursor.vertex = index;
}

void Translator::GraphMatchLowering::addEdge(
    const lp::GraphEdgePattern& edge,
    const lp::GraphRepetition* repetition,
    TermCursor& cursor) {
  using Direction = lp::GraphEdgePattern::Direction;

  VELOX_NYI_CHECK(
      cursor.atVertex(),
      "Graph edge pattern without a vertex pattern before it is not "
      "supported yet");

  const bool undirected = edge.direction() == Direction::kAnyDirection;
  const bool reused = elementByName_.contains(edge.name());
  const auto index = bind(edge);
  elements_[index].paths.insert(cursor.path);

  VELOX_NYI_CHECK(
      !reused || (!undirected && !edgeAt(index).undirected),
      "Undirected graph edge pattern with a reused name is not supported "
      "yet: {}",
      edge.name());

  edgeAt(index).undirected = undirected;
  const bool pointsRight = edge.direction() != Direction::kLeft;
  if (repetition == nullptr) {
    paths_[cursor.path].edges.push_back(index);
    cursor.pendingEdge = EdgeOccurrence{
        .edge = index,
        .from = *cursor.vertex,
        .pointsRight = pointsRight,
        .path = cursor.path};
    ++cursor.numEdges;
    return;
  }

  edgeAt(index).repeated = true;
  elements_[index].inRepetition = true;
  const auto& path = paths_[cursor.path];
  cursor.pendingRepetition = Repetition{
      .from = *cursor.vertex,
      .edge = index,
      .pointsRight = pointsRight,
      .minHops = toHops(repetition->min),
      .maxHops = maxHopsOf(*repetition),
      .path = cursor.path,
      .lengthNames = cursor.lengthNames,
      .verticesBegin = path.vertices.size(),
      .verticesEnd = path.vertices.size(),
      .edgesBegin = path.edges.size(),
      .edgesEnd = path.edges.size()};
  if (edge.predicate() != nullptr) {
    cursor.pendingRepetition->predicates.push_back(edge.predicate().get());
  }
}

void Translator::GraphMatchLowering::addSubpath(
    const lp::GraphSubpathPattern& subpath,
    const lp::GraphRepetition* repetition,
    TermCursor& cursor) {
  VELOX_NYI_CHECK(
      subpath.mode() == lp::GraphPathMode::kWalk,
      "Graph subpath mode is not supported yet: {}",
      lp::GraphPathModeName::toName(subpath.mode()));

  // An optional subpath walks zero or one hop.
  if (subpath.optional()) {
    addRepeatedSubpath(
        subpath, lp::GraphRepetition{.min = 0, .max = 1}, cursor);
    cursor.pendingRepetition->optional = true;
    return;
  }
  if (repetition != nullptr) {
    addRepeatedSubpath(subpath, *repetition, cursor);
    return;
  }

  const auto numEdges = cursor.numEdges;
  if (!subpath.name().empty()) {
    cursor.lengthNames.push_back(subpath.name());
  }
  addTerms(subpath.terms(), cursor);
  if (!subpath.name().empty()) {
    cursor.lengthNames.pop_back();
    pathLengths_.emplace(
        subpath.name(), PathLength{.edges = cursor.numEdges - numEdges});
  }
}

void Translator::GraphMatchLowering::addRepeatedSubpath(
    const lp::GraphSubpathPattern& subpath,
    const lp::GraphRepetition& repetition,
    TermCursor& cursor) {
  const auto& terms = subpath.terms();
  const std::string_view kind = subpath.optional() ? "Optional" : "Repeated";
  VELOX_NYI_CHECK(
      cursor.atVertex(),
      "{} graph subpath pattern without a vertex pattern before it is not "
      "supported yet",
      kind);
  VELOX_NYI_CHECK(
      terms.front()->is(lp::GraphPatternTerm::Kind::kVertex),
      "{} graph subpath pattern that starts or ends with an edge pattern is "
      "not supported yet",
      kind);
  VELOX_NYI_CHECK(
      terms.back()->is(lp::GraphPatternTerm::Kind::kVertex),
      "{} graph subpath pattern that starts or ends with an edge pattern is "
      "not supported yet",
      kind);
  VELOX_NYI_CHECK(
      !hasWalkRepetition(terms),
      "{} graph subpath pattern that holds a repetition or an optional "
      "subpath is not supported yet",
      kind);
  // The patterns inside appear once in the match, so they bind new elements.
  Repetition pending{
      .from = *cursor.vertex,
      .minHops = toHops(repetition.min),
      .maxHops = maxHopsOf(repetition),
      .path = cursor.path};
  if (subpath.predicate() != nullptr) {
    pending.predicates.push_back(subpath.predicate().get());
  }
  const auto numElements = elements_.size();
  const auto& path = paths_[cursor.path];
  pending.verticesBegin = path.vertices.size();
  pending.edgesBegin = path.edges.size();
  TermCursor inner{.path = cursor.path, .predicates = &pending.predicates};
  addTerms(terms, inner);
  pending.verticesEnd = path.vertices.size();
  pending.edgesEnd = path.edges.size();
  pending.first = inner.first.value();
  pending.last = inner.vertex.value();
  pending.edgesPerHop = inner.numEdges;
  pending.lengthNames = cursor.lengthNames;
  for (auto i = numElements; i < elements_.size(); ++i) {
    elements_[i].inRepetition = true;
    pending.elements.push_back(i);
  }
  cursor.pendingRepetition = std::move(pending);
}

bool Translator::GraphMatchLowering::narrow() {
  for (auto& element : elements_) {
    for (const auto* table : element.labelTables) {
      element.legs.push_back({table});
      if (const auto* edge = std::get_if<EdgeState>(&element.state);
          edge != nullptr && edge->undirected) {
        element.legs.push_back({table, /*reversed=*/true});
      }
    }
  }

  bool changed{true};
  while (changed) {
    changed = false;
    for (const auto& occurrence : occurrences_) {
      changed = narrowAtEdge(occurrence) || changed;
    }
    for (const auto& repetition : repetitions_) {
      changed = narrowAtRepetition(repetition) || changed;
    }
  }

  // A repetition that may walk zero hops and whose hop matches no table walks
  // only zero hops.
  for (auto& repetition : repetitions_) {
    const auto hopElements = repetition.hopElements();
    if (repetition.minHops == 0 &&
        std::any_of(hopElements.begin(), hopElements.end(), [&](size_t i) {
          return elements_[i].legs.empty();
        })) {
      repetition.maxHops = 0;
    }
    if (repetition.maxHops == 0) {
      for (const auto i : hopElements) {
        elements_[i].inZeroHops = true;
      }
    }
  }

  return std::none_of(
      elements_.begin(), elements_.end(), [](const Element& element) {
        return element.legs.empty() && !element.inZeroHops;
      });
}

bool Translator::GraphMatchLowering::narrowAtEdge(
    const EdgeOccurrence& occurrence) {
  auto& edge = elements_[occurrence.edge];
  auto& from = elements_[occurrence.from];
  auto& to = elements_[occurrence.to];
  folly::F14FastSet<int32_t> fromIds;
  from.collectTableIds(fromIds);
  folly::F14FastSet<int32_t> toIds;
  to.collectTableIds(toIds);

  // The vertex tables the remaining edge legs leave from and reach.
  folly::F14FastSet<int32_t> fromReferenced;
  folly::F14FastSet<int32_t> toReferenced;
  const auto numEdgeLegs = edge.legs.size();
  std::erase_if(edge.legs, [&](const Leg& leg) {
    const auto fromId = leg.tableId(occurrence.pointsRight);
    const auto toId = leg.tableId(!occurrence.pointsRight);
    if (!fromIds.contains(fromId) || !toIds.contains(toId)) {
      return true;
    }
    fromReferenced.insert(fromId);
    toReferenced.insert(toId);
    return false;
  });

  const bool fromChanged = from.keepLegsOf(fromReferenced);
  const bool toChanged = to.keepLegsOf(toReferenced);
  return edge.legs.size() != numEdgeLegs || fromChanged || toChanged;
}

bool Translator::GraphMatchLowering::narrowAtRepetition(
    const Repetition& repetition) {
  // A walk leaves from a table a hop leaves from and reaches a table a hop
  // reaches. The hops between visit any table. A walk of zero hops leaves from
  // and reaches one vertex, so either end may also match the other's tables.
  folly::F14FastSet<int32_t> fromReferenced;
  folly::F14FastSet<int32_t> toReferenced;
  if (repetition.maxHops != 0) {
    collectHopTableIds(repetition, fromReferenced, toReferenced);
  }
  if (repetition.minHops == 0) {
    elements_[repetition.to].collectTableIds(fromReferenced);
    elements_[repetition.from].collectTableIds(toReferenced);
  }
  const bool fromChanged =
      elements_[repetition.from].keepLegsOf(fromReferenced);
  const bool toChanged = elements_[repetition.to].keepLegsOf(toReferenced);
  return fromChanged || toChanged;
}

namespace {

// Names of the columns of an element's relation other than its properties.
// Each starts with '$', which no property name does.
class ColumnNames {
 public:
  // Table ID and key column 'i' of the identity 'end' selects (see
  // Leg::tableId).
  static std::string tableId(std::optional<bool> end) {
    if (!end.has_value()) {
      return "$table";
    }
    return *end ? "$source_table" : "$destination_table";
  }

  static std::string key(std::optional<bool> end, size_t i) {
    if (!end.has_value()) {
      return fmt::format("$key{}", i);
    }
    return fmt::format("{}{}", *end ? "$source" : "$destination", i);
  }

  // Property 'property' of the vertex at index 'vertex', which joins inside an
  // edge's legs.
  static std::string foldedProperty(size_t vertex, std::string_view property) {
    return fmt::format("${}.{}", vertex, property);
  }
};

// Returns the data type of column 'name' of the plan of 'table'.
velox::TypePtr columnType(
    const lp::PropertyGraph::ElementTable& table,
    std::string_view name) {
  return table.plan->outputType()->findChild(name);
}

} // namespace

int32_t Translator::GraphMatchLowering::Leg::tableId(
    std::optional<bool> end) const {
  if (!end.has_value()) {
    return table->id;
  }
  const auto* edgeTable = static_cast<const EdgeTable*>(table);
  return *end != reversed ? edgeTable->sourceTableId
                          : edgeTable->destinationTableId;
}

const std::vector<std::string>& Translator::GraphMatchLowering::Leg::keyColumns(
    std::optional<bool> end) const {
  if (!end.has_value()) {
    return table->keyColumns;
  }
  const auto* edgeTable = static_cast<const EdgeTable*>(table);
  return *end != reversed ? edgeTable->sourceColumns
                          : edgeTable->destinationColumns;
}

bool Translator::GraphMatchLowering::Element::keepLegsOf(
    const folly::F14FastSet<int32_t>& tableIds) {
  const auto numLegs = legs.size();
  std::erase_if(
      legs, [&](const Leg& leg) { return !tableIds.contains(leg.table->id); });
  return legs.size() != numLegs;
}

void Translator::GraphMatchLowering::Element::collectTableIds(
    folly::F14FastSet<int32_t>& ids) const {
  for (const auto& leg : legs) {
    ids.insert(leg.table->id);
  }
}

bool Translator::GraphMatchLowering::Element::hasSeveralTables(
    std::optional<bool> end) const {
  return std::any_of(legs.begin(), legs.end(), [&](const Leg& leg) {
    return leg.tableId(end) != legs[0].tableId(end);
  });
}

ExprVector Translator::GraphMatchLowering::Element::identity(
    std::optional<bool> end) const {
  ExprVector exprs;
  if (auto it = scope.find(ColumnNames::tableId(end)); it != scope.end()) {
    exprs.push_back(it->second);
  }
  for (size_t i = 0; i < legs[0].keyColumns(end).size(); ++i) {
    exprs.push_back(scope.at(ColumnNames::key(end, i)));
  }
  return exprs;
}

namespace {

// Appends the names and types of the columns that hold the identity 'end'
// selects (see Leg::tableId): the table ID when it has several tables, then the
// key.
template <typename Element>
void appendIdentitySchema(
    const Element& element,
    std::optional<bool> end,
    std::vector<std::string>& names,
    std::vector<velox::TypePtr>& types) {
  if (element.hasSeveralTables(end)) {
    names.push_back(ColumnNames::tableId(end));
    types.push_back(velox::INTEGER());
  }
  const auto& first = element.legs[0];
  const auto& firstColumns = first.keyColumns(end);
  for (size_t i = 0; i < firstColumns.size(); ++i) {
    const auto type = columnType(*first.table, firstColumns[i]);
    for (const auto& leg : element.legs) {
      const auto& columns = leg.keyColumns(end);
      VELOX_NYI_CHECK_EQ(
          columns.size(),
          firstColumns.size(),
          "Graph pattern whose identity is compared and that matches tables "
          "with keys of different types is not supported yet: {}",
          element.name);
      VELOX_NYI_CHECK(
          columnType(*leg.table, columns[i])->equivalent(*type),
          "Graph pattern whose identity is compared and that matches tables "
          "with keys of different types is not supported yet: {}",
          element.name);
    }
    names.push_back(ColumnNames::key(end, i));
    types.push_back(type);
  }
}

// Appends the values of the identity 'end' selects for a row of 'leg' of
// 'element', whose table columns 'scope' holds.
template <typename Element, typename Leg>
void appendIdentityValues(
    const Element& element,
    std::optional<bool> end,
    const Leg& leg,
    const Scope& scope,
    ExprFactory& factory,
    ExprVector& exprs) {
  if (element.hasSeveralTables(end)) {
    exprs.push_back(factory.makeLiteral(
        velox::Variant(leg.tableId(end)), toType(velox::INTEGER())));
  }
  for (const auto& name : leg.keyColumns(end)) {
    exprs.push_back(scope.at(name));
  }
}

} // namespace

namespace {

// An element table whose plan is a Project directly over a TableScan, which
// lets the lowering read the element table as columns of the scanned table.
class ScannedTable {
 public:
  // Returns nullopt when the plan of 'table' has another shape.
  static std::optional<ScannedTable> of(
      const lp::PropertyGraph::ElementTable& table) {
    const auto& plan = table.plan;
    if (!plan->is(lp::NodeKind::kProject) ||
        !plan->onlyInput()->is(lp::NodeKind::kTableScan)) {
      return std::nullopt;
    }
    return ScannedTable{
        *plan->as<lp::ProjectNode>(),
        *plan->onlyInput()->as<lp::TableScanNode>()};
  }

  const lp::ProjectNode& project() const {
    return *project_;
  }

  const lp::TableScanNode& scan() const {
    return *scan_;
  }

  // True if 'other' scans the same table.
  bool sameTable(const ScannedTable& other) const {
    return scan_->connectorId() == other.scan_->connectorId() &&
        scan_->tableName() == other.scan_->tableName();
  }

  // Returns the schema name of the column the element table outputs unchanged
  // as 'name', or nullopt when the Project computes 'name' from an expression.
  std::optional<std::string> schemaName(std::string_view name) const {
    const auto& names = project_->names();
    const auto it = std::find(names.begin(), names.end(), name);
    VELOX_CHECK(it != names.end());
    const auto& expr = *project_->expressions()[it - names.begin()];
    if (!expr.isInputReference()) {
      return std::nullopt;
    }
    return scan_->columnNames()[scan_->outputType()->getChildIdx(
        expr.as<lp::InputReferenceExpr>()->name())];
  }

 private:
  ScannedTable(const lp::ProjectNode& project, const lp::TableScanNode& scan)
      : project_{&project}, scan_{&scan} {}

  const lp::ProjectNode* project_;
  const lp::TableScanNode* scan_;
};

// True if each row of 'edge' is the row of 'vertex' that the edge's
// 'endColumns' reference: the two scan one table, and the end columns are the
// columns of 'vertexKey'. The key is unique, so the referenced row is the
// edge's own.
bool sameRow(
    const ScannedTable& edge,
    const std::vector<std::string>& endColumns,
    const ScannedTable& vertex,
    const std::vector<std::string>& vertexKey) {
  if (!edge.sameTable(vertex)) {
    return false;
  }
  for (size_t i = 0; i < endColumns.size(); ++i) {
    const auto column = edge.schemaName(endColumns[i]);
    if (!column.has_value() || column != vertex.schemaName(vertexKey[i])) {
      return false;
    }
  }
  return true;
}

} // namespace

bool Translator::GraphMatchLowering::isEdgeRow(size_t edge, const EdgeEnd& end)
    const {
  const auto& edgeLegs = elements_[edge].legs;
  const auto& vertexLegs = elements_[end.vertex].legs;
  if (edgeLegs.size() != 1 || vertexLegs.size() != 1) {
    return false;
  }
  const auto& leg = edgeLegs[0];
  const auto& vertexTable = *vertexLegs[0].table;
  const auto edgeScanned = ScannedTable::of(*leg.table);
  const auto vertexScanned = ScannedTable::of(vertexTable);
  return edgeScanned.has_value() && vertexScanned.has_value() &&
      leg.tableId(end.source) == vertexTable.id &&
      sameRow(
             *edgeScanned,
             leg.keyColumns(end.source),
             *vertexScanned,
             vertexTable.keyColumns);
}

Translated Translator::GraphMatchLowering::translateTable(
    const ElementTable& table) {
  auto planGuard = translator_.translatingPlan(*table.plan);
  return translator_.translateNode(*table.plan);
}

void Translator::GraphMatchLowering::buildVertex(Element& vertex) {
  const auto& properties = vertex.properties;

  // Edges join a shared vertex on its identity. A vertex at no edge end is
  // compared with nothing unless it needs its identity.
  const bool shared = std::get<VertexState>(vertex.state).numEdgeEnds > 1 ||
      vertex.needsIdentity;

  std::vector<std::string> names;
  std::vector<velox::TypePtr> types;
  if (shared) {
    appendIdentitySchema(vertex, /*end=*/std::nullopt, names, types);
  }
  appendAll(names, properties->names());
  appendAll(types, properties->children());

  std::vector<NodeCP> legNodes;
  std::vector<ExprVector> legExprs;
  for (const auto& leg : vertex.legs) {
    Translated translated = translateTable(*leg.table);
    ExprVector exprs;
    if (shared) {
      appendIdentityValues(
          vertex,
          /*end=*/std::nullopt,
          leg,
          translated.scope,
          translator_.exprFactory_,
          exprs);
    }
    appendProperties(*properties, *leg.table, translated.scope, exprs);
    legNodes.push_back(translated.node);
    legExprs.push_back(std::move(exprs));
  }
  unionLegs(vertex, std::move(legNodes), legExprs, names, types);
}

void Translator::GraphMatchLowering::buildEdge(
    size_t edgeIndex,
    const std::vector<EdgeEnd>& foldedEnds) {
  auto& edge = elements_[edgeIndex];
  const auto& properties = edge.properties;

  // The ends a shared vertex joins on, which the relation outputs, by source.
  // A walk's hops join on both.
  const bool repeated = std::get<EdgeState>(edge.state).repeated;
  std::array<bool, 2> keepEnd{repeated, repeated};
  for (const auto& occurrence : occurrences_) {
    if (occurrence.edge != edgeIndex) {
      continue;
    }
    for (const auto& end : occurrence.ends()) {
      // A vertex that joins inside this edge alone reads nothing from the end
      // unless it needs its identity.
      const auto& vertex = elements_[end.vertex];
      const auto& state = std::get<VertexState>(vertex.state);
      if (!vertex.folds() || state.numEdgeEnds > 1 || vertex.needsIdentity) {
        keepEnd[end.source] = true;
      }
    }
  }

  std::vector<std::string> names;
  std::vector<velox::TypePtr> types;
  if (edge.needsIdentity) {
    appendIdentitySchema(edge, /*end=*/std::nullopt, names, types);
  }
  for (const bool source : {true, false}) {
    if (keepEnd[source]) {
      appendIdentitySchema(edge, source, names, types);
    }
  }
  appendAll(names, properties->names());
  appendAll(types, properties->children());

  // Properties of the vertices that join inside the legs.
  for (const auto& end : foldedEnds) {
    const auto& vertexProperties = *elements_[end.vertex].properties;
    for (size_t i = 0; i < vertexProperties.size(); ++i) {
      names.push_back(
          ColumnNames::foldedProperty(end.vertex, vertexProperties.nameOf(i)));
      types.push_back(vertexProperties.childAt(i));
    }
  }

  std::vector<NodeCP> legNodes;
  std::vector<ExprVector> legExprs;
  for (const auto& leg : edge.legs) {
    auto rows = translateLeg(leg, foldedEnds);
    const Scope& edgeScope = rows.edgeScope;

    ExprVector exprs;
    if (edge.needsIdentity) {
      appendIdentityValues(
          edge,
          /*end=*/std::nullopt,
          leg,
          edgeScope,
          translator_.exprFactory_,
          exprs);
    }
    for (const bool source : {true, false}) {
      if (keepEnd[source]) {
        appendIdentityValues(
            edge, source, leg, edgeScope, translator_.exprFactory_, exprs);
      }
    }
    appendProperties(*properties, *leg.table, edgeScope, exprs);
    for (size_t k = 0; k < foldedEnds.size(); ++k) {
      appendProperties(
          *elements_[foldedEnds[k].vertex].properties,
          *rows.foldedVertices[k].table,
          rows.foldedVertices[k].scope,
          exprs);
    }
    legNodes.push_back(rows.node);
    legExprs.push_back(std::move(exprs));
  }
  unionLegs(edge, std::move(legNodes), legExprs, names, types);

  // A folded vertex reads its properties from the edge's relation.
  for (const auto& end : foldedEnds) {
    auto& vertex = elements_[end.vertex];
    for (const auto& name : vertex.properties->names()) {
      vertex.scope[name] =
          edge.scope.at(ColumnNames::foldedProperty(end.vertex, name));
    }
  }
}

Translated Translator::GraphMatchLowering::dropSelfLoops(
    Translated translated,
    const EdgeTable& table) {
  // The other orientation reads each self-loop.
  ExprVector equalities;
  for (size_t i = 0; i < table.sourceColumns.size(); ++i) {
    equalities.push_back(translator_.exprFactory_.makeEq(
        translated.scope.at(table.sourceColumns[i]),
        translated.scope.at(table.destinationColumns[i])));
  }
  return translator_.simplifyFilter(
      translated.node,
      {translator_.exprFactory_.makeNot(
          translator_.exprFactory_.andAll(equalities))},
      std::move(translated.scope),
      /*propagateConstants=*/false);
}

Translator::GraphMatchLowering::LegRows
Translator::GraphMatchLowering::translateLeg(
    const Leg& leg,
    const std::vector<EdgeEnd>& foldedEnds) {
  const auto& table = *static_cast<const EdgeTable*>(leg.table);
  const auto edgeScanned = ScannedTable::of(table);

  // The vertex table at each folded end, and whether its row is the edge's.
  std::vector<const ElementTable*> vertexTables;
  std::vector<bool> sameRowEnds;
  for (const auto& end : foldedEnds) {
    const auto vertexTableId = leg.tableId(end.source);
    const auto& vertexLegs = elements_[end.vertex].legs;
    const auto it = std::find_if(
        vertexLegs.begin(), vertexLegs.end(), [&](const Leg& vertexLeg) {
          return vertexLeg.table->id == vertexTableId;
        });
    VELOX_CHECK(it != vertexLegs.end());
    vertexTables.push_back(it->table);
    const auto vertexScanned = ScannedTable::of(*it->table);
    sameRowEnds.push_back(
        edgeScanned.has_value() && vertexScanned.has_value() &&
        sameRow(
            *edgeScanned,
            leg.keyColumns(end.source),
            *vertexScanned,
            it->table->keyColumns));
  }

  LegRows rows;
  rows.foldedVertices.resize(foldedEnds.size());
  Translated translated;
  if (std::find(sameRowEnds.begin(), sameRowEnds.end(), true) !=
      sameRowEnds.end()) {
    std::vector<const ElementTable*> tables{&table};
    for (size_t k = 0; k < foldedEnds.size(); ++k) {
      if (sameRowEnds[k]) {
        tables.push_back(vertexTables[k]);
      }
    }
    auto translations = translateOverOneScan(tables);
    translated = std::move(translations[0]);
    size_t next = 1;
    for (size_t k = 0; k < foldedEnds.size(); ++k) {
      if (sameRowEnds[k]) {
        rows.foldedVertices[k] = {
            vertexTables[k], std::move(translations[next++].scope)};
      }
    }
  } else {
    translated = translateTable(table);
  }
  if (leg.reversed && table.sourceTableId == table.destinationTableId) {
    translated = dropSelfLoops(std::move(translated), table);
  }
  rows.node = translated.node;
  rows.edgeScope = std::move(translated.scope);

  for (size_t k = 0; k < foldedEnds.size(); ++k) {
    if (!sameRowEnds[k]) {
      rows.foldedVertices[k] = {
          vertexTables[k],
          joinVertexTable(
              rows, leg.keyColumns(foldedEnds[k].source), *vertexTables[k])};
    }
  }
  return rows;
}

std::vector<Translator::Translated>
Translator::GraphMatchLowering::translateOverOneScan(
    const std::vector<const ElementTable*>& tables) {
  std::vector<ScannedTable> scanned;
  for (const auto* table : tables) {
    scanned.push_back(ScannedTable::of(*table).value());
  }

  // Each column of the table the tables read, under the output name of the
  // first table's scan that reads it.
  std::vector<ScanColumn> columns;
  folly::F14FastMap<std::string, std::string> outputNames;
  for (const auto& table : scanned) {
    const auto& scanNode = table.scan();
    for (size_t i = 0; i < scanNode.columnNames().size(); ++i) {
      const auto& column = scanNode.columnNames()[i];
      const auto& name = scanNode.outputType()->nameOf(i);
      if (outputNames.emplace(column, name).second) {
        columns.push_back({.schemaName = column, .outputName = name});
      }
    }
  }
  Translated scan = [&] {
    auto planGuard = translator_.translatingPlan(*tables[0]->plan);
    return translator_.translateScan(
        scanned[0].scan().connectorId(),
        scanned[0].scan().tableName(),
        columns);
  }();

  std::vector<Translated> translations;
  for (const auto& table : scanned) {
    Translated input{.node = scan.node};
    const auto& scanNode = table.scan();
    for (size_t i = 0; i < scanNode.columnNames().size(); ++i) {
      input.scope[scanNode.outputType()->nameOf(i)] =
          scan.scope.at(outputNames.at(scanNode.columnNames()[i]));
    }
    const auto& names = table.project().names();
    translations.push_back(translator_.translateProject(
        table.project(),
        LpNameSet(names.begin(), names.end()),
        std::move(input)));
  }
  return translations;
}

Translator::Scope Translator::GraphMatchLowering::joinVertexTable(
    LegRows& rows,
    const std::vector<std::string>& endColumns,
    const ElementTable& vertexTable) {
  auto columns = [](const Scope& scope,
                    const std::vector<std::string>& columnNames) {
    ExprVector exprs;
    for (const auto& name : columnNames) {
      exprs.push_back(scope.at(name));
    }
    return exprs;
  };
  Translated vertex = translateTable(vertexTable);
  auto joined = translator_.innerJoin(
      rows.node,
      vertex.node,
      columns(rows.edgeScope, endColumns),
      columns(vertex.scope, vertexTable.keyColumns));
  rows.node = translator_.nodeSimplifier_.materialize(joined);
  translator_.applySubstitutions(joined.substitutions, rows.edgeScope);
  translator_.applySubstitutions(joined.substitutions, vertex.scope);
  for (auto& folded : rows.foldedVertices) {
    translator_.applySubstitutions(joined.substitutions, folded.scope);
  }
  return std::move(vertex.scope);
}

void Translator::GraphMatchLowering::appendProperties(
    const velox::RowType& properties,
    const ElementTable& table,
    const Scope& scope,
    ExprVector& exprs) {
  for (size_t i = 0; i < properties.size(); ++i) {
    const auto it = table.properties.find(properties.nameOf(i));
    exprs.push_back(
        it != table.properties.end()
            ? translator_.translateExpr(
                  *it->second, scope, /*liftTarget=*/nullptr)
            : translator_.exprFactory_.makeNull(toType(properties.childAt(i))));
  }
}

void Translator::GraphMatchLowering::unionLegs(
    Element& element,
    std::vector<NodeCP> legNodes,
    const std::vector<ExprVector>& legExprs,
    const std::vector<std::string>& names,
    const std::vector<velox::TypePtr>& types) {
  for (const auto& exprs : legExprs) {
    VELOX_CHECK_EQ(exprs.size(), names.size());
  }
  if (legNodes.size() == 1) {
    element.node = legNodes[0];
    for (size_t i = 0; i < names.size(); ++i) {
      element.scope[names[i]] = legExprs[0][i];
    }
    return;
  }
  // Every leg names its columns as the relation does.
  const std::vector<std::vector<std::string>> legNames(legNodes.size(), names);
  auto relation = translator_.makeUnionAll(
      std::move(legNodes),
      legExprs,
      legNames,
      names,
      types,
      [](std::string_view name, const Value& value) {
        return Column::create(name, value);
      });
  element.node = relation.node;
  element.scope = std::move(relation.scope);
}

void Translator::GraphMatchLowering::bindZeroHopNames() {
  for (const auto& repetition : repetitions_) {
    if (repetition.maxHops != 0) {
      continue;
    }
    const auto hopElements = repetition.hopElements();
    // An optional subpath's names are NULL; a repeated pattern's names stand
    // for no elements, so their properties are empty arrays.
    for (const auto i : hopElements) {
      auto& element = elements_[i];
      const auto& properties = *element.properties;
      for (size_t j = 0; j < properties.size(); ++j) {
        const auto& type = properties.childAt(j);
        element.scope[properties.nameOf(j)] = repetition.optional
            ? translator_.exprFactory_.makeNull(toType(type))
            : translator_.builder_.makeEmptyArray(toType(velox::ARRAY(type)));
      }
    }
  }
}

void Translator::GraphMatchLowering::bindSingleRepetitionNames() {
  folly::F14FastSet<size_t> walked;
  for (const auto& repetition : repetitions_) {
    for (const auto i : repetition.hopElements()) {
      walked.insert(i);
    }
  }
  for (const auto& name : groupNames()) {
    const auto index = elementByName_.at(name);
    const auto reads = propertyReads_.find(name);
    if (walked.contains(index) || reads == propertyReads_.end()) {
      continue;
    }
    auto& element = elements_[index];
    for (const auto& property : reads->second) {
      ExprCP value = element.scope.at(property);
      element.scope[property] = translator_.exprFactory_.makeArrayAppend(
          translator_.builder_.makeEmptyArray(
              toType(velox::ARRAY(toTypePtr(value->value().type)))),
          value);
    }
    element.row = groupRow(element, reads->second);
  }
}

void Translator::GraphMatchLowering::bindPatternNames() {
  for (auto& element : elements_) {
    const auto& properties = element.properties;
    if (element.name.empty() || properties->size() == 0) {
      continue;
    }
    // A repeated pattern that walks zero hops reads each property as an empty
    // array, so the ROW takes the types of its fields.
    ExprVector fields;
    std::vector<velox::TypePtr> types;
    for (size_t i = 0; i < properties->size(); ++i) {
      fields.push_back(element.scope.at(properties->nameOf(i)));
      types.push_back(toTypePtr(fields.back()->value().type));
    }
    element.row = translator_.exprFactory_.makeRowConstructor(
        std::move(fields), toType(velox::ROW(properties->names(), types)));
  }
}

void Translator::GraphMatchLowering::connect() {
  // A table ID column is on both sides of a connection or on neither: after
  // narrowing, a shared vertex has several legs exactly when the edge end
  // references several vertex tables.
  for (const auto& occurrence : occurrences_) {
    const auto& edge = elements_[occurrence.edge];
    if (edge.inZeroHops) {
      continue;
    }
    // A folded vertex's rows are in the edge it joins inside, where the other
    // edges at it join its identity.
    for (const auto& end : occurrence.ends()) {
      const auto holder = holderOf(end.vertex);
      if (holder == occurrence.edge) {
        continue;
      }
      connections_.push_back(
          {holder,
           identityOf(end.vertex, /*withTableId=*/false),
           occurrence.edge,
           edge.identity(end.source)});
    }
  }
  for (const auto& copy : copies_) {
    connections_.push_back(
        {holderOf(copy.original),
         identityOf(copy.original, /*withTableId=*/false),
         holderOf(copy.copy),
         identityOf(copy.copy, /*withTableId=*/false)});
  }
  for (const auto& connection : connections_) {
    VELOX_CHECK_EQ(connection.leftKeys.size(), connection.rightKeys.size());
  }
}

size_t Translator::GraphMatchLowering::holderOf(size_t element) const {
  return elements_[element].folds()
      ? std::get<VertexState>(elements_[element].state).foldedEdge
      : element;
}

std::vector<std::vector<size_t>> Translator::GraphMatchLowering::components()
    const {
  // Union-find over the connections.
  std::vector<size_t> parent(elements_.size());
  std::iota(parent.begin(), parent.end(), 0);
  std::function<size_t(size_t)> root = [&](size_t i) {
    return parent[i] == i ? i : parent[i] = root(parent[i]);
  };
  for (const auto& connection : connections_) {
    parent[root(connection.leftElement)] = root(connection.rightElement);
  }
  for (const auto& repetition : repetitions_) {
    parent[root(holderOf(repetition.from))] = root(holderOf(repetition.to));
  }

  // A walk's hops join inside the walk.
  std::vector<std::vector<size_t>> components;
  folly::F14FastMap<size_t, size_t> componentByRoot;
  for (size_t i = 0; i < elements_.size(); ++i) {
    if (elements_[i].node == nullptr || elements_[i].inRepetition) {
      continue;
    }
    const auto [it, inserted] =
        componentByRoot.emplace(root(i), components.size());
    if (inserted) {
      components.emplace_back();
    }
    components[it->second].push_back(i);
  }
  return components;
}

ExprVector Translator::GraphMatchLowering::identityOf(
    size_t element,
    bool withTableId) const {
  const auto& target = elements_[element];
  if (target.folds()) {
    const auto& vertex = std::get<VertexState>(target.state);
    return identity(
        elements_[vertex.foldedEdge], vertex.foldedAtSource, withTableId);
  }
  return identity(target, /*end=*/std::nullopt, withTableId);
}

ExprVector Translator::GraphMatchLowering::identity(
    const Element& element,
    std::optional<bool> end,
    bool withTableId) const {
  ExprVector exprs = element.identity(end);
  if (withTableId && !element.hasSeveralTables(end)) {
    exprs.insert(
        exprs.begin(),
        translator_.exprFactory_.makeLiteral(
            velox::Variant(element.legs[0].tableId(end)),
            toType(velox::INTEGER())));
  }
  return exprs;
}

std::set<size_t> Translator::GraphMatchLowering::componentPaths(
    const std::vector<size_t>& component) const {
  std::set<size_t> paths;
  auto addPaths = [&](size_t element) {
    paths.insert(
        elements_[element].paths.begin(), elements_[element].paths.end());
  };
  for (const auto element : component) {
    addPaths(element);
  }
  for (const auto& occurrence : occurrences_) {
    if (std::find(component.begin(), component.end(), occurrence.edge) ==
        component.end()) {
      continue;
    }
    for (const auto& end : occurrence.ends()) {
      if (elements_[end.vertex].folds()) {
        addPaths(end.vertex);
      }
    }
  }
  return paths;
}

std::span<const size_t> Translator::GraphMatchLowering::Path::comparedElements()
    const {
  if (comparesEdges()) {
    return edges;
  }
  if (comparesVertices()) {
    return vertices;
  }
  return {};
}

ExprVector Translator::GraphMatchLowering::modePredicates(
    size_t pathIndex) const {
  const auto& path = paths_[pathIndex];
  const auto elements = path.comparedElements();
  const bool comparesVertices = path.comparesVertices();
  std::vector<size_t> walks;
  for (size_t i = 0; i < repetitions_.size(); ++i) {
    if (repetitions_[i].path == pathIndex) {
      walks.push_back(i);
    }
  }
  // Returns the walks that link the vertices at positions 'i' and 'j' with
  // nothing else between them, or nullopt if anything else is between.
  const auto walksBetween =
      [&](size_t i, size_t j) -> std::optional<std::vector<size_t>> {
    std::vector<size_t> between;
    auto position = i;
    while (position < j) {
      const auto it =
          std::find_if(walks.begin(), walks.end(), [&](size_t walk) {
            return repetitions_[walk].verticesBegin == position + 1;
          });
      if (it == walks.end()) {
        return std::nullopt;
      }
      between.push_back(*it);
      position = repetitions_[*it].verticesEnd;
    }
    return between;
  };

  auto& factory = translator_.exprFactory_;
  ExprVector conjuncts;
  for (size_t i = 0; i < elements.size(); ++i) {
    if (elements_[elements[i]].inRepetition) {
      continue;
    }
    for (size_t j = i + 1; j < elements.size(); ++j) {
      if (elements_[elements[j]].inRepetition ||
          (path.mode == lp::GraphPathMode::kSimple && i == 0 &&
           j == elements.size() - 1)) {
        continue;
      }
      ExprCP distinct = makeDistinct(elements[i], elements[j]);
      if (distinct == nullptr) {
        continue;
      }
      // Vertices linked only by walks are one vertex when every walk between
      // them has zero hops. A walk with hops keeps its own ends apart.
      const auto between = comparesVertices
          ? walksBetween(i, j)
          : std::optional<std::vector<size_t>>{};
      if (between.has_value() && between->size() == 1) {
        continue;
      }
      if (between.has_value()) {
        ExprVector zeroHops;
        for (const auto walk : *between) {
          VELOX_CHECK_NOT_NULL(hopCounts_[walk]);
          zeroHops.push_back(factory.makeEq(hopCounts_[walk], bigint(0)));
        }
        distinct = factory.makeOr(distinct, factory.andAll(zeroHops));
      }
      conjuncts.push_back(distinct);
    }
  }

  const bool withTableId = !walks.empty() && modeComparesTableIds(pathIndex);
  for (size_t i = 0; i < walks.size(); ++i) {
    ExprCP visited = visited_[walks[i]];
    if (visited == nullptr) {
      continue;
    }
    for (const auto element : checkedAfter_[walks[i]]) {
      conjuncts.push_back(factory.makeNot(factory.makeArrayContains(
          visited, modeIdentity(element, withTableId))));
    }
    const auto& visitedType = *visited->value().type;
    for (size_t j = i + 1; j < walks.size(); ++j) {
      ExprCP other = visited_[walks[j]];
      if (other != nullptr && other->value().type->equivalent(visitedType)) {
        conjuncts.push_back(
            factory.makeNot(factory.makeArraysOverlap(visited, other)));
      }
    }
  }
  return conjuncts;
}

bool Translator::GraphMatchLowering::modeComparesTableIds(
    size_t pathIndex) const {
  const auto& path = paths_[pathIndex];
  folly::F14FastSet<int32_t> tableIds;
  for (const auto element : path.comparedElements()) {
    elements_[element].collectTableIds(tableIds);
  }
  for (const auto& repetition : repetitions_) {
    if (repetition.path != pathIndex || repetition.maxHops == 0) {
      continue;
    }
    if (path.comparesEdges()) {
      if (repetition.edge.has_value()) {
        elements_[*repetition.edge].collectTableIds(tableIds);
      }
    } else {
      collectHopTableIds(repetition, tableIds, tableIds);
    }
  }
  return tableIds.size() > 1;
}

ExprCP Translator::GraphMatchLowering::modeIdentity(
    size_t element,
    bool withTableId) const {
  return translator_.exprFactory_.makeComposite(
      identityOf(element, withTableId));
}

bool Translator::GraphMatchLowering::selectsUnderMode(
    const Repetition& repetition) const {
  const auto& path = paths_[repetition.path];
  const auto selection = selectionOf(path.selector);
  if (!selection.has_value() || selection->count != 1 ||
      repetition.minHops > 1 || repetition.edgesPerHop != 1) {
    return false;
  }
  // The walk is the whole path, so the selector's groups are the walk's.
  if (repetition.verticesBegin != 1 ||
      repetition.verticesEnd + 1 != path.vertices.size()) {
    return false;
  }
  // A simple path's walk may close, and a trail's hop must lead one way.
  if (path.comparesVertices()) {
    return path.mode == lp::GraphPathMode::kAcyclic;
  }
  const auto edge = repetition.edge.has_value()
      ? *repetition.edge
      : path.edges[repetition.edgesBegin];
  return !std::get<EdgeState>(elements_[edge].state).undirected;
}

std::vector<size_t> Translator::GraphMatchLowering::elementsOutsideWalk(
    size_t index) const {
  const auto& walk = repetitions_[index];
  const auto& path = paths_[walk.path];
  const auto elements = path.comparedElements();
  const bool comparesVertices = path.comparesVertices();
  std::vector<size_t> outside;
  for (size_t k = 0; k < elements.size(); ++k) {
    // The walk itself visits neither of its ends. A vertex a path names twice
    // is one element.
    if (!elements_[elements[k]].inRepetition &&
        !(comparesVertices &&
          (k + 1 == walk.verticesBegin || k == walk.verticesEnd)) &&
        std::find(outside.begin(), outside.end(), elements[k]) ==
            outside.end()) {
      outside.push_back(elements[k]);
    }
  }
  return outside;
}

std::optional<Repeat::Distinct> Translator::GraphMatchLowering::distinctOf(
    const Repetition& repetition) const {
  const auto& path = paths_[repetition.path];
  const bool withTableId = modeComparesTableIds(repetition.path);
  Repeat::Distinct distinct;
  switch (path.mode) {
    case lp::GraphPathMode::kWalk:
      return std::nullopt;
    case lp::GraphPathMode::kTrail:
      distinct.kind = Repeat::Distinct::Kind::kEdges;
      if (repetition.edge.has_value()) {
        distinct.hopElements.push_back(
            modeIdentity(*repetition.edge, withTableId));
      }
      for (auto i = repetition.edgesBegin; i < repetition.edgesEnd; ++i) {
        distinct.hopElements.push_back(
            modeIdentity(path.edges[i], withTableId));
      }
      return distinct;
    case lp::GraphPathMode::kAcyclic:
    case lp::GraphPathMode::kSimple:
      distinct.kind = Repeat::Distinct::Kind::kVertices;
      // The subpath's first and last vertices are the hop's ends.
      for (auto i = repetition.verticesBegin + 1;
           i + 1 < repetition.verticesEnd;
           ++i) {
        distinct.hopElements.push_back(
            modeIdentity(path.vertices[i], withTableId));
      }
      distinct.closes = path.mode == lp::GraphPathMode::kSimple &&
          repetition.verticesBegin == 1 &&
          repetition.verticesEnd == path.vertices.size() - 1;
      return distinct;
  }
  VELOX_UNREACHABLE();
}

ExprCP FOLLY_NULLABLE
Translator::GraphMatchLowering::makeDistinct(size_t lhs, size_t rhs) const {
  if (lhs == rhs) {
    return translator_.builder_.makeBoolean(false);
  }
  const auto tableIds = [&](size_t element) {
    folly::F14FastSet<int32_t> ids;
    for (const auto& leg : elements_[element].legs) {
      ids.insert(leg.table->id);
    }
    return ids;
  };
  const auto lhsIds = tableIds(lhs);
  const auto rhsIds = tableIds(rhs);
  if (std::none_of(lhsIds.begin(), lhsIds.end(), [&](int32_t id) {
        return rhsIds.contains(id);
      })) {
    return nullptr;
  }
  const bool withTableId = lhsIds.size() > 1 || rhsIds.size() > 1;
  const auto lhsIdentity = identityOf(lhs, withTableId);
  const auto rhsIdentity = identityOf(rhs, withTableId);
  VELOX_CHECK_EQ(lhsIdentity.size(), rhsIdentity.size());
  auto& factory = translator_.exprFactory_;
  ExprVector equalities;
  for (size_t i = 0; i < lhsIdentity.size(); ++i) {
    equalities.push_back(factory.makeEq(lhsIdentity[i], rhsIdentity[i]));
  }
  return factory.makeNot(factory.andAll(equalities));
}

NodeCP Translator::GraphMatchLowering::limitMatches(
    NodeCP node,
    size_t pathIndex) {
  using Kind = lp::GraphPathSelector::Kind;
  const auto& path = paths_[pathIndex];
  const auto& selector = path.selector;
  ExprVector partitionKeys = identityOf(path.first, /*withTableId=*/false);
  appendAll(partitionKeys, identityOf(path.last, /*withTableId=*/false));

  // Matches of one length need no order. ANY keeps any matches.
  auto& factory = translator_.exprFactory_;
  ExprCP rankFunction = factory.makeRowNumber();
  ExprVector orderKeys;
  OrderTypeVector orderTypes;
  if (path.repeats && selector.kind != Kind::kAny) {
    orderKeys.push_back(pathLength(path.length));
    orderTypes.push_back(OrderType::kAscNullsLast);
    if (selector.kind == Kind::kAllShortest) {
      rankFunction = factory.makeRank();
    } else if (selector.kind == Kind::kShortestGroups) {
      rankFunction = factory.makeDenseRank();
    }
  }

  ColumnCP rank = Column::create("$rank", Value(toType(velox::BIGINT())));
  ColumnVector outputColumns = node->outputColumns();
  outputColumns.push_back(rank);
  auto ranked = translator_.nodeSimplifier_.make(
      Window::Key{
          .input = node,
          .functions = {Window::Function{
              rankFunction, Frame::toCurrentRow(), /*ignoreNulls=*/false}},
          .partitionKeys = std::move(partitionKeys),
          .orderKeys = std::move(orderKeys),
          .orderTypes = std::move(orderTypes),
          .outputColumns = std::move(outputColumns),
      },
      {node, {}});
  node = translator_.nodeSimplifier_.materialize(ranked);
  substitute(ranked.substitutions);
  return filter(
      node,
      {factory.makeLessThanOrEqual(rank, bigint(selector.count.value_or(1)))});
}

NodeCP Translator::GraphMatchLowering::lowerComponent(
    const std::vector<size_t>& component) {
  auto pathPredicates = [&](size_t path) {
    auto conjuncts = translatePredicates(paths_[path].predicates, path);
    appendAll(conjuncts, modePredicates(path));
    return conjuncts;
  };

  // Each path with a selector joins, filters and limits its own elements.
  // After copying, no element is in two of them.
  std::vector<std::vector<size_t>> groups;
  std::vector<NodeCP> nodes;
  std::vector<bool> grouped(elements_.size(), false);
  std::vector<size_t> unlimitedPaths;
  for (const auto path : componentPaths(component)) {
    if (!selectorLimits(paths_[path].selector, paths_[path].repeats)) {
      unlimitedPaths.push_back(path);
      continue;
    }
    std::vector<size_t> members;
    std::vector<std::vector<size_t>> singletons;
    std::vector<NodeCP> memberNodes;
    for (const auto element : component) {
      if (elements_[element].paths.contains(path)) {
        members.push_back(element);
        singletons.push_back({element});
        memberNodes.push_back(elements_[element].node);
        VELOX_CHECK(!grouped[element]);
        grouped[element] = true;
      }
    }
    NodeCP node = join(singletons, std::move(memberNodes));
    if (auto conjuncts = pathPredicates(path); !conjuncts.empty()) {
      node = filter(node, std::move(conjuncts));
    }
    groups.push_back(std::move(members));
    nodes.push_back(limitMatches(node, path));
  }
  for (const auto element : component) {
    if (!grouped[element]) {
      groups.push_back({element});
      nodes.push_back(elements_[element].node);
    }
  }

  NodeCP node = join(groups, std::move(nodes));
  ExprVector conjuncts;
  for (const auto path : unlimitedPaths) {
    appendAll(conjuncts, pathPredicates(path));
  }
  return conjuncts.empty() ? node : filter(node, std::move(conjuncts));
}

NodeCP Translator::GraphMatchLowering::join(
    const std::vector<std::vector<size_t>>& groups,
    std::vector<NodeCP> nodes) {
  // The group of each element, or nullopt for one in no group.
  std::vector<std::optional<size_t>> groupOf(elements_.size());
  for (size_t i = 0; i < groups.size(); ++i) {
    for (const auto element : groups[i]) {
      groupOf[element] = i;
    }
  }
  std::vector<bool> joined(groups.size(), false);
  // True if the connection links a joined group to one not joined yet.
  auto crosses = [&](const Connection& connection) {
    const auto left = groupOf[connection.leftElement];
    const auto right = groupOf[connection.rightElement];
    return left.has_value() && right.has_value() &&
        joined[*left] != joined[*right];
  };

  NodeCP node = nodes[0];
  joined[0] = true;
  node = walkWithin(node, groupOf, joined);
  for (size_t step = 1; step < groups.size(); ++step) {
    // The first group not joined yet, preferring one connected to the groups
    // joined so far, then one a walk reaches.
    std::optional<size_t> next;
    for (const auto& connection : connections_) {
      if (crosses(connection)) {
        const auto left = *groupOf[connection.leftElement];
        next = joined[left] ? *groupOf[connection.rightElement] : left;
        break;
      }
    }
    if (!next.has_value()) {
      if (auto walked = walkToUnjoined(node, groupOf, joined, nodes)) {
        joined[walked->second] = true;
        node = walkWithin(walked->first, groupOf, joined);
        continue;
      }
      next = std::find(joined.begin(), joined.end(), false) - joined.begin();
    }

    ExprVector leftKeys;
    ExprVector rightKeys;
    for (const auto& connection : connections_) {
      if (!crosses(connection)) {
        continue;
      }
      if (groupOf[connection.rightElement] == next) {
        appendAll(leftKeys, connection.leftKeys);
        appendAll(rightKeys, connection.rightKeys);
      } else if (groupOf[connection.leftElement] == next) {
        appendAll(leftKeys, connection.rightKeys);
        appendAll(rightKeys, connection.leftKeys);
      }
    }
    auto simplified = translator_.innerJoin(
        node, nodes[*next], std::move(leftKeys), std::move(rightKeys));
    node = translator_.nodeSimplifier_.materialize(simplified);
    joined[*next] = true;

    // The join may replace columns of its inputs, such as a key with the key
    // it equals. Later joins and outputs read the replacements.
    substitute(simplified.substitutions);
    node = walkWithin(node, groupOf, joined);
  }
  return node;
}

std::optional<std::pair<NodeCP, size_t>>
Translator::GraphMatchLowering::walkToUnjoined(
    NodeCP node,
    const std::vector<std::optional<size_t>>& groupOf,
    const std::vector<bool>& joined,
    const std::vector<NodeCP>& nodes) {
  for (size_t i = 0; i < repetitions_.size(); ++i) {
    const auto& repetition = repetitions_[i];
    const auto from = groupOf[holderOf(repetition.from)];
    const auto to = groupOf[holderOf(repetition.to)];
    if (walked_[i] || !from.has_value() || !to.has_value() ||
        joined[*from] == joined[*to]) {
      continue;
    }
    walked_[i] = true;
    if (joined[*from]) {
      return std::pair{walk(i, node, nodes[*to]), *to};
    }
    return std::pair{walk(i, nodes[*from], node), *from};
  }
  return std::nullopt;
}

NodeCP Translator::GraphMatchLowering::walkWithin(
    NodeCP node,
    const std::vector<std::optional<size_t>>& groupOf,
    const std::vector<bool>& joined) {
  for (size_t i = 0; i < repetitions_.size(); ++i) {
    const auto& repetition = repetitions_[i];
    const auto from = groupOf[holderOf(repetition.from)];
    const auto to = groupOf[holderOf(repetition.to)];
    if (!walked_[i] && from.has_value() && to.has_value() && joined[*from] &&
        joined[*to]) {
      node = walk(i, node, /*end=*/nullptr);
      walked_[i] = true;
    }
  }
  return node;
}

NodeCP
Translator::GraphMatchLowering::walk(size_t index, NodeCP start, NodeCP end) {
  const auto& repetition = repetitions_[index];
  auto keys = walkKeys(repetition);
  if (repetition.maxHops == 0) {
    hopCounts_[index] = bigint(0);
    return walkZeroHops(std::move(keys), start, end);
  }
  ColumnVector outputColumns = start->outputColumns();
  if (end != nullptr) {
    appendAll(outputColumns, end->outputColumns());
  }
  ColumnVector sourceColumns = outputColumns;

  ColumnCP hopCount = Column::create("hops", Value(toType(velox::BIGINT())));
  sourceColumns.push_back(hopCount);
  outputColumns.push_back(hopCount);
  hopCounts_[index] = hopCount;

  auto distinct = distinctOf(repetition);
  if (distinct.has_value()) {
    TypeCP identityType = distinct->identityType(keys.start);
    for (ExprCP element : distinct->hopElements) {
      VELOX_NYI_CHECK(
          element->value().type->equivalent(*identityType),
          "Graph path mode over a repeated pattern whose vertices or edges "
          "have keys of different types is not supported yet");
    }
    distinct->visited = Column::create(
        "visited", Value(toType(velox::ARRAY(toTypePtr(identityType)))));
    sourceColumns.push_back(distinct->visited);
    outputColumns.push_back(distinct->visited);
    visited_[index] = distinct->visited;

    // The walk stops at the elements outside it that 'start' holds already;
    // the path checks the others after it. Identities of different types come
    // from different tables, so they differ.
    const bool withTableId = modeComparesTableIds(repetition.path);
    const auto startColumns =
        PlanObjectSet::fromObjects(start->outputColumns());
    for (const auto element : elementsOutsideWalk(index)) {
      ExprCP identity = modeIdentity(element, withTableId);
      if (!identity->value().type->equivalent(*identityType)) {
        continue;
      }
      if (identity->columns().isSubset(startColumns)) {
        distinct->excluded.push_back(identity);
      } else {
        checkedAfter_[index].push_back(element);
      }
    }
  }

  if (repetition.optional) {
    addHopValues(repetition, sourceColumns, outputColumns);
  } else {
    addHopLists(repetition, sourceColumns, outputColumns);
  }
  translator_.hasRepeat_ = true;
  return translator_.builder_.make<Repeat>({
      .start = start,
      .hop = repetition.hop,
      .end = end,
      .startKeys = std::move(keys.start),
      .hopSourceKeys = std::move(keys.hopSource),
      .hopDestinationKeys = std::move(keys.hopDestination),
      .endKeys = std::move(keys.end),
      .minHops = repetition.minHops,
      .maxHops = repetition.maxHops,
      .outputColumns = std::move(outputColumns),
      .sourceColumns = std::move(sourceColumns),
      .hopCount = hopCount,
      .selection = !distinct.has_value() || selectsUnderMode(repetition)
          ? selectionOf(paths_[repetition.path].selector)
          : std::nullopt,
      .distinct = std::move(distinct),
  });
}

NodeCP Translator::GraphMatchLowering::walkZeroHops(
    WalkKeys keys,
    NodeCP start,
    NodeCP end) {
  // A walk of zero hops ends at the vertex it starts from.
  if (end == nullptr) {
    ExprVector equalities;
    for (size_t i = 0; i < keys.start.size(); ++i) {
      equalities.push_back(
          translator_.exprFactory_.makeEq(keys.start[i], keys.end[i]));
    }
    return filter(start, std::move(equalities));
  }
  auto simplified = translator_.innerJoin(
      start, end, std::move(keys.start), std::move(keys.end));
  NodeCP node = translator_.nodeSimplifier_.materialize(simplified);
  substitute(simplified.substitutions);
  return node;
}

void Translator::GraphMatchLowering::addHopValues(
    const Repetition& repetition,
    ColumnVector& sourceColumns,
    ColumnVector& outputColumns) {
  PlanSubstitutions hopOutputs;
  for (ColumnCP column : repetition.hop->outputColumns()) {
    ColumnCP output = Column::createForNullExtendedValue(column);
    sourceColumns.push_back(column);
    outputColumns.push_back(output);
    hopOutputs.add(column, output);
  }
  substitute(hopOutputs);
}

void Translator::GraphMatchLowering::addHopLists(
    const Repetition& repetition,
    ColumnVector& sourceColumns,
    ColumnVector& outputColumns) {
  for (const auto i : repetition.hopElements()) {
    auto& element = elements_[i];
    const auto reads = propertyReads_.find(element.name);
    if (element.name.empty() || reads == propertyReads_.end()) {
      continue;
    }
    const auto& properties = *element.properties;
    for (size_t j = 0; j < properties.size(); ++j) {
      const auto& name = properties.nameOf(j);
      if (!reads->second.contains(name)) {
        continue;
      }
      // A named element's properties are columns of its rows, which the hop
      // outputs.
      ExprCP value = element.scope.at(name);
      VELOX_CHECK(value->isColumn(), "Property is not a column: {}", name);
      ColumnCP output = Column::create(
          name, Value(toType(velox::ARRAY(properties.childAt(j)))));
      sourceColumns.push_back(value->as<Column>());
      outputColumns.push_back(output);
      element.scope[name] = output;
    }
    element.row = groupRow(element, reads->second);
  }
}

ExprCP Translator::GraphMatchLowering::groupRow(
    const Element& element,
    const folly::F14FastSet<std::string>& reads) const {
  const auto type = lp::PropertyGraph::repeatedProperties(*element.properties);
  ExprVector fields;
  for (size_t i = 0; i < type->size(); ++i) {
    // A property nothing reads stays a column of the hop: NULL fills it.
    fields.push_back(
        reads.contains(type->nameOf(i))
            ? element.scope.at(type->nameOf(i))
            : translator_.exprFactory_.makeNull(toType(type->childAt(i))));
  }
  return translator_.exprFactory_.makeRowConstructor(
      std::move(fields), toType(type));
}

ExprCP Translator::GraphMatchLowering::bigint(int64_t value) const {
  return translator_.exprFactory_.makeLiteral(
      velox::Variant(value), toType(velox::BIGINT()));
}

ExprCP Translator::GraphMatchLowering::pathLength(const PathLength& length) {
  auto& factory = translator_.exprFactory_;
  ExprVector terms;
  if (length.edges != 0) {
    terms.push_back(bigint(length.edges));
  }
  for (const auto i : length.repetitions) {
    VELOX_CHECK_NOT_NULL(hopCounts_[i]);
    // A hop of a subpath crosses each of its edges.
    for (int64_t edge = 0; edge < repetitions_[i].edgesPerHop; ++edge) {
      terms.push_back(hopCounts_[i]);
    }
  }
  if (terms.empty()) {
    return bigint(0);
  }
  ExprCP sum = terms.front();
  for (size_t i = 1; i < terms.size(); ++i) {
    sum = factory.makeBigintAdd(sum, terms[i]);
  }
  return sum;
}

Translator::GraphMatchLowering::WalkKeys
Translator::GraphMatchLowering::walkKeys(const Repetition& repetition) const {
  // Two vertex tables can hold the same key, so the identity a walk follows
  // includes the table ID wherever the walk's vertices can come from more than
  // one table: the tables a hop leaves from or reaches, and the ends' tables,
  // which a walk of zero hops compares directly. Under a mode that compares
  // vertices, the walk visits identities the mode compares, so they include the
  // table ID when the mode's do.
  folly::F14FastSet<int32_t> tableIds;
  if (repetition.maxHops != 0) {
    collectHopTableIds(repetition, tableIds, tableIds);
  }
  for (size_t vertex : {repetition.from, repetition.to}) {
    elements_[vertex].collectTableIds(tableIds);
  }
  const bool withTableId = tableIds.size() > 1 ||
      (paths_[repetition.path].comparesVertices() &&
       modeComparesTableIds(repetition.path));
  WalkKeys keys{
      .start = identityOf(repetition.from, withTableId),
      .end = identityOf(repetition.to, withTableId),
  };
  // A walk of zero hops reads no hop.
  if (repetition.maxHops != 0 && repetition.edge.has_value()) {
    const auto& edge = elements_[*repetition.edge];
    keys.hopSource = identity(edge, repetition.pointsRight, withTableId);
    keys.hopDestination = identity(edge, !repetition.pointsRight, withTableId);
  } else if (repetition.maxHops != 0) {
    keys.hopSource = identityOf(repetition.first, withTableId);
    keys.hopDestination = identityOf(repetition.last, withTableId);
  }
  for (const ExprVector* other :
       {&keys.end, &keys.hopSource, &keys.hopDestination}) {
    if (other->empty()) {
      continue;
    }
    VELOX_CHECK_EQ(other->size(), keys.start.size());
    for (size_t i = 0; i < keys.start.size(); ++i) {
      VELOX_NYI_CHECK(
          (*other)[i]->value().type->equivalent(*keys.start[i]->value().type),
          "Repeated graph pattern whose vertices have keys of different "
          "types is not supported yet");
    }
  }
  return keys;
}

void Translator::GraphMatchLowering::collectHopTableIds(
    const Repetition& repetition,
    folly::F14FastSet<int32_t>& sources,
    folly::F14FastSet<int32_t>& destinations) const {
  if (repetition.edge.has_value()) {
    for (const auto& leg : elements_[*repetition.edge].legs) {
      sources.insert(leg.tableId(repetition.pointsRight));
      destinations.insert(leg.tableId(!repetition.pointsRight));
    }
    return;
  }
  elements_[repetition.first].collectTableIds(sources);
  elements_[repetition.last].collectTableIds(destinations);
}

void Translator::GraphMatchLowering::buildHops() {
  for (auto& repetition : repetitions_) {
    if (repetition.maxHops == 0) {
      continue;
    }
    NodeCP hop{nullptr};
    if (repetition.edge.has_value()) {
      hop = elements_[*repetition.edge].node;
    } else {
      std::vector<std::vector<size_t>> groups;
      std::vector<NodeCP> nodes;
      for (const auto element : repetition.elements) {
        if (elements_[element].node != nullptr) {
          groups.push_back({element});
          nodes.push_back(elements_[element].node);
        }
      }
      hop = join(groups, std::move(nodes));
    }
    if (!repetition.predicates.empty()) {
      auto conjuncts =
          translatePredicates(repetition.predicates, repetition.path);
      // A pattern's predicate reads only the names inside the pattern, so the
      // hop holds every column its conditions read.
      const auto hopColumns = PlanObjectSet::fromObjects(hop->outputColumns());
      for (ExprCP conjunct : conjuncts) {
        VELOX_CHECK(
            conjunct->columns().isSubset(hopColumns),
            "Repeated pattern's predicate reads outside the hop: {}",
            conjunct->toString());
      }
      hop = filter(hop, std::move(conjuncts));
    }
    repetition.hop = hop;
  }
}

NodeCP Translator::GraphMatchLowering::filter(
    NodeCP node,
    ExprVector conjuncts) {
  auto simplified = translator_.nodeSimplifier_.make(
      Filter::Key{node, std::move(conjuncts)}, {node, {}});
  substitute(simplified.substitutions);
  if (simplified.empty()) {
    return translator_.builder_.makeEmptyValues(node->outputColumns());
  }
  return simplified.node;
}

void Translator::GraphMatchLowering::substitute(
    const PlanSubstitutions& substitutions) {
  for (auto& element : elements_) {
    translator_.applySubstitutions(substitutions, element.scope);
    if (element.row != nullptr) {
      element.row = translator_.substitute(substitutions, element.row);
    }
  }
  for (auto& connection : connections_) {
    translator_.applySubstitutions(substitutions, connection.leftKeys);
    translator_.applySubstitutions(substitutions, connection.rightKeys);
  }
  for (auto* exprs : {&hopCounts_, &visited_}) {
    for (auto& expr : *exprs) {
      if (expr != nullptr) {
        expr = translator_.substitute(substitutions, expr);
      }
    }
  }
}

ExprVector Translator::GraphMatchLowering::translatePredicates(
    const std::vector<const lp::Expr*>& predicates,
    std::optional<size_t> path) const {
  Scope scope;
  for (const auto& [name, index] : elementByName_) {
    auto element = index;
    for (const auto& copy : copies_) {
      if (copy.original == index && copy.path == path) {
        element = copy.copy;
      }
    }
    if (elements_[element].row != nullptr) {
      scope[name] = elements_[element].row;
    }
  }
  ExprVector conjuncts;
  conjuncts.reserve(predicates.size());
  for (const auto* predicate : predicates) {
    conjuncts.push_back(
        translator_.translateExpr(*predicate, scope, /*liftTarget=*/nullptr));
  }
  return conjuncts;
}

Scope Translator::GraphMatchLowering::outputs(const LpNameSet& required) {
  Scope scope;
  const auto& outputs = match_.outputs();
  const auto& names = match_.outputNames();
  for (size_t i = 0; i < outputs.size(); ++i) {
    if (!required.contains(names[i])) {
      continue;
    }
    const auto& output = *outputs[i];
    if (output.is(lp::GraphMatchOutput::Kind::kPathLength)) {
      const auto length = pathLengths_.find(output.pattern());
      VELOX_NYI_CHECK(
          length != pathLengths_.end(),
          "Path length of an optional subpath is not supported yet: {}",
          output.pattern());
      scope[names[i]] = pathLength(length->second);
      continue;
    }
    const auto& element = elements_[elementByName_.at(output.pattern())];
    scope[names[i]] =
        element.scope.at(output.as<lp::GraphPropertyOutput>()->property());
  }
  return scope;
}

Translated Translator::translateGraphMatch(
    const lp::GraphMatchNode& match,
    const LpNameSet& required) {
  auto lowered = GraphMatchLowering(*this, match).lower(required);
  return lowered.has_value() ? std::move(*lowered)
                             : makeEmptyResult(*match.outputType());
}

} // namespace facebook::axiom::optimizer

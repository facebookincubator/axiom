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

#include "axiom/optimizer/tests/QueryTestBase.h"

namespace facebook::axiom::optimizer {
namespace {

// Nations and regions, with an edge from each nation to its region.
constexpr std::string_view kNationGraph =
    "GRAPH g AS ("
    "  VERTEX TABLES ("
    "    nation KEY (n_nationkey) LABEL Nation PROPERTIES (n_name),"
    "    region KEY (r_regionkey) LABEL Region PROPERTIES (r_name))"
    "  EDGE TABLES ("
    "    nation AS in_region KEY (n_nationkey)"
    "      SOURCE KEY (n_nationkey) REFERENCES nation (n_nationkey)"
    "      DESTINATION KEY (n_regionkey) REFERENCES region (r_regionkey)"
    "      LABEL InRegion))";

// People and who knows whom.
constexpr std::string_view kPeopleGraph =
    "GRAPH g AS ("
    "  VERTEX TABLES (person KEY (id) LABEL Person PROPERTIES (id, name))"
    "  EDGE TABLES (knows KEY (src, dst)"
    "    SOURCE KEY (src) REFERENCES person (id)"
    "    DESTINATION KEY (dst) REFERENCES person (id) LABEL Knows))";

// Employees, with an edge from each employee to their manager that is the
// employee's own row.
constexpr std::string_view kManagerGraph =
    "GRAPH g AS ("
    "  VERTEX TABLES (employee KEY (id) LABEL Employee PROPERTIES (name))"
    "  EDGE TABLES ("
    "    employee AS reports_to KEY (id)"
    "      SOURCE KEY (id) REFERENCES employee (id)"
    "      DESTINATION KEY (manager) REFERENCES employee (id)"
    "      LABEL ReportsTo))";

class GraphTableTest : public test::QueryTestBase {
 protected:
  // Parses a query that returns every column of 'match' over 'graph'.
  logical_plan::LogicalPlanNodePtr parseGraphQuery(
      std::string_view graph,
      std::string_view match) {
    return parseSelect(
        fmt::format("WITH {} SELECT * FROM GRAPH_TABLE (g {})", graph, match));
  }

  // Matches a scan of kPeopleGraph's person table with 'aliases' for its
  // columns.
  static velox::core::PlanMatcherBuilder matchPerson(
      const std::vector<std::optional<std::string>>& aliases = {}) {
    return matchScan("person").aliases(aliases);
  }

  // Matches the walks of no hops, one per person: its name, the vertex the walk
  // is at, and the hop count.
  static velox::core::PlanMatcherBuilder matchWalkStarts() {
    return matchPerson().project({"name", "id AS vertex", "0 AS hops"});
  }

  // Adds the tables of kPeopleGraph next to TPC-H: 1'000 people, each knowing
  // ten others.
  void configureTestConnector() override {
    testConnector_->addTpchTables();
    testConnector_
        ->addTable(
            "person",
            velox::ROW({{"id", velox::BIGINT()}, {"name", velox::VARCHAR()}}))
        ->setStats(1'000, {{"name", {.numDistinct = 1'000}}});
    testConnector_
        ->addTable("knows", velox::ROW({"src", "dst"}, velox::BIGINT()))
        ->setStats(10'000, {});
    testConnector_
        ->addTable(
            "employee",
            velox::ROW(
                {{"id", velox::BIGINT()},
                 {"manager", velox::BIGINT()},
                 {"name", velox::VARCHAR()}}))
        ->setStats(1'000, {});
  }
};

// ANY keeps one match per pair of endpoints: a RowNumber partitioned by both
// endpoints' keys with a limit of one. Each nation row is both a Nation vertex
// and its InRegion edge, so nation is read once.
TEST_F(GraphTableTest, selector) {
  auto plan = toSingleNodePlan(parseGraphQuery(
      kNationGraph,
      "MATCH ANY (n IS Nation) -[IS InRegion]-> (r IS Region) "
      "COLUMNS (n.n_name AS nation, r.r_name AS region)"));
  auto matcher =
      matchScan("nation")
          .aliases({"n_nationkey", "n_name", "n_regionkey"})
          .hashJoinInner(
              matchScan("region"), {.keys = {{"n_regionkey = r_regionkey"}}})
          .rowNumber({"n_nationkey", "n_regionkey"}, 1)
          .project({"n_name", "r_name"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// A repeated edge walks from the start: the anchor reads the start's rows, and
// each step probes a hash table of the edges, built once for the loop. The
// walks with at least one hop then join the end.
TEST_F(GraphTableTest, repetition) {
  auto plan = toSingleNodePlan(parseGraphQuery(
      kPeopleGraph,
      "MATCH (a IS Person) -[IS Knows]->{1,2} (b IS Person) "
      "COLUMNS (a.name AS a, b.name AS b)"));
  auto matcher =
      matchFixedPoint(
          startFixedPoint("walk")
              .outputState(
                  /*append=*/true, matchWalkStarts())
              .hashTableState(matchScan("knows"))
              .plan(matchDelta("walk", {"name", "vertex", "hops"})
                        .filter("hops < 2")
                        .stateHashJoin({"vertex"})
                        .project({"name", "dst", "axiom_bigint_add(hops, 1)"}))
              .convergeOnEmpty({.maxIterations = 3}))
          .aliases({"name", "vertex", "hops"})
          .filter("hops >= 1")
          .hashJoinInner(
              matchPerson({"id", "b_name"}), {.keys = {{"vertex = id"}}})
          .project({"name", "b_name"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// A selector over an unbounded repetition: each step drops the new walks the
// selection cannot need, by comparing each walk's search state (the columns it
// carries, its current vertex, and its hop count up to the minimum) with the
// walks accumulated so far. The selector then keeps its walks per pair of
// endpoints, ordered by length.
TEST_F(GraphTableTest, shortestPath) {
  const auto parse = [&](std::string_view selector) {
    return parseGraphQuery(
        kPeopleGraph,
        fmt::format(
            "MATCH {} (a IS Person) -[IS Knows]->+ (b IS Person) "
            "COLUMNS (a.name AS a, b.name AS b)",
            selector));
  };

  // The walks' columns after one hop, with their search state's depth.
  const auto newWalks = [] {
    return matchDelta("walk", {"id", "name", "vertex", "hops"})
        .stateHashJoin({"vertex"})
        .project(
            {"id",
             "name",
             "dst AS reached",
             "axiom_bigint_add(hops, 1) AS reached_hops",
             "if(axiom_bigint_add(hops, 1) < 1, "
             "axiom_bigint_add(hops, 1), 1) AS depth"});
  };

  // The search states of the walks accumulated so far, as 's_id', 's_name',
  // 's_vertex' and 's_depth', with their hop counts as 's_hops'.
  const auto matchEarlierStates = [] {
    return velox::core::PlanMatcherBuilder()
        .stateSource("walk", /*delta=*/false)
        .aliases({"s_id", "s_name", "s_vertex", "s_hops"})
        .project(
            {"s_id",
             "s_name",
             "s_vertex",
             "if(s_hops < 1, s_hops, 1) AS s_depth",
             "s_hops"});
  };

  const std::vector<std::string> walkKey{"id", "name", "reached", "depth"};

  const std::vector<std::string> searchStateKeys{
      "id = s_id", "name = s_name", "reached = s_vertex", "depth = s_depth"};

  // A loop that keeps the walks 'step' does, and the selector above it.
  const auto matchSelected = [&](velox::core::PlanMatcherBuilder step) {
    return matchFixedPoint(
               startFixedPoint("walk")
                   .outputState(
                       /*append=*/true,
                       matchPerson().project(
                           {"id", "name", "id AS vertex", "0 AS hops"}))
                   .hashTableState(matchScan("knows"))
                   .plan(std::move(step))
                   .convergeOnEmpty({.maxIterations = 1'000}))
        .aliases({"id", "name", "vertex", "hops"})
        .filter("hops >= 1")
        .hashJoinInner(
            matchPerson({"b_id", "b_name"}), {.keys = {{"vertex = b_id"}}})
        .project({"id", "name", "b_id", "b_name", "hops"});
  };

  {
    SCOPED_TRACE("ANY SHORTEST: one walk per search state");
    auto matcher =
        matchSelected(
            newWalks()
                .hashJoinAnti(matchEarlierStates(), {.keys = searchStateKeys})
                .rowNumber(walkKey, 1)
                .project({"id", "name", "reached", "reached_hops"}))
            .topNRowNumber({"id", "b_id"}, {"hops"}, 1, /*rankColumn=*/false)
            .project({"name", "b_name"})
            .build();
    const auto logicalPlan = parse("ANY SHORTEST");
    AXIOM_ASSERT_PLAN(toSingleNodePlan(logicalPlan), matcher);

    // With several workers, the loop is partitioned on the walk's current
    // vertex: each step moves the new walks to the vertex they reach, where
    // the earlier walks with that vertex already are.
    auto distributedMatcher =
        matchFixedPoint(
            startFixedPoint("walk")
                .outputState(
                    /*append=*/true,
                    matchPerson()
                        .project({"id", "name", "id AS vertex", "0 AS hops"})
                        .shuffle({"vertex"}))
                .hashTableState(matchScan("knows").shuffle({"src"}))
                .plan(
                    newWalks()
                        .shuffle({"reached"})
                        .hashJoinAnti(
                            matchEarlierStates(), {.keys = searchStateKeys})
                        .localPartition({"reached"})
                        .rowNumber(walkKey, 1)
                        .project({"id", "name", "reached", "reached_hops"}))
                .convergeOnEmptyEverywhere({.maxIterations = 1'000}))
            .aliases({"id", "name", "vertex", "hops"})
            .filter("hops >= 1")
            .hashJoinInner(
                matchPerson({"b_id", "b_name"}).shuffle({"b_id"}),
                {.keys = {{"vertex = b_id"}}})
            .project({"id", "name", "b_id", "b_name", "hops"})
            .partialTopNRowNumber({"id", "b_id"}, {"hops"}, 1)
            .localPartition({"id", "b_id"})
            .topNRowNumber({"id", "b_id"}, {"hops"}, 1, /*rankColumn=*/false)
            .project({"name", "b_name"})
            .gather()
            .build();
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        planVelox(logicalPlan).plan, distributedMatcher);
  }
  {
    SCOPED_TRACE("SHORTEST 2: two walks per search state, earlier included");
    auto matcher =
        matchSelected(
            newWalks()
                .hashJoinLeft(
                    matchEarlierStates().singleAggregation(
                        {"s_id", "s_name", "s_vertex", "s_depth"},
                        {"count(*) AS num_earlier"}),
                    {.keys = searchStateKeys})
                .rowNumber(walkKey, 2)
                .aliases(
                    {"id",
                     "name",
                     "reached",
                     "reached_hops",
                     "depth",
                     "joined_num_earlier",
                     "rank"})
                .filter(
                    "axiom_bigint_add(rank, coalesce(joined_num_earlier, 0)) <= 2")
                .project({"id", "name", "reached", "reached_hops"}))
            .topNRowNumber({"id", "b_id"}, {"hops"}, 2, /*rankColumn=*/false)
            .project({"name", "b_name"})
            .build();
    AXIOM_ASSERT_PLAN(toSingleNodePlan(parse("SHORTEST 2")), matcher);
  }
  {
    SCOPED_TRACE("SHORTEST 2 GROUPS: states two earlier hop counts reached");
    auto matcher =
        matchSelected(
            newWalks().hashJoinAnti(
                matchEarlierStates()
                    .rowNumber(
                        {"s_id", "s_name", "s_vertex", "s_depth", "s_hops"}, 1)
                    .rowNumber({"s_id", "s_name", "s_vertex", "s_depth"}, 2)
                    .aliases(
                        {"s_id",
                         "s_name",
                         "s_vertex",
                         "s_depth",
                         "s_hops",
                         "s_rank"})
                    .filter("s_rank = 2"),
                {.keys = searchStateKeys}))
            .topNRank(
                {"id", "b_id"},
                {"hops"},
                2,
                velox::core::TopNRowNumberNode::RankFunction::kDenseRank,
                /*rankColumn=*/false)
            .project({"name", "b_name"})
            .build();
    AXIOM_ASSERT_PLAN(toSingleNodePlan(parse("SHORTEST 2 GROUPS")), matcher);
  }
}

// An acyclic path's walk carries the vertex it left from and the vertices it
// visited between its ends. The edges that loop are dropped once, and each
// step keeps the hops that reach neither a visited vertex nor the start, then
// adds the vertex the walk was at to the visited ones.
TEST_F(GraphTableTest, acyclicRepetition) {
  auto plan = toSingleNodePlan(parseGraphQuery(
      kPeopleGraph,
      "MATCH ACYCLIC (a IS Person) -[IS Knows]->+ (b IS Person) "
      "COLUMNS (a.name AS a, b.name AS b)"));
  auto matcher =
      matchFixedPoint(
          startFixedPoint("walk")
              .outputState(
                  /*append=*/true,
                  matchPerson().project(
                      {"name",
                       "id AS vertex",
                       "id AS start",
                       "array[] AS visited",
                       "0 AS hops"}))
              .hashTableState(matchScan("knows").filter("not(eq(src, dst))"))
              .plan(matchDelta(
                        "walk", {"name", "vertex", "start", "visited", "hops"})
                        .stateHashJoin({"vertex"})
                        .filter(
                            "not(axiom_array_contains(visited, dst)) "
                            "AND not(eq(dst, start))")
                        .project(
                            {"name",
                             "dst",
                             "start",
                             "if(hops >= 1, "
                             "axiom_array_append(visited, vertex), visited)",
                             "axiom_bigint_add(hops, 1)"}))
              .convergeOnEmpty({.maxIterations = 1'000}))
          .aliases({"name", "vertex", "start", "visited", "hops"})
          .filter("hops >= 1")
          .hashJoinInner(
              matchPerson({"id", "b_name"}), {.keys = {{"vertex = id"}}})
          .project({"name", "b_name"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);

  // A vertex of the path before the walk is one no walk leaves: the step drops
  // a walk at it, and the path's only condition after the walk is that its
  // last vertex differs from its first.
  plan = toSingleNodePlan(parseGraphQuery(
      kPeopleGraph,
      "MATCH ACYCLIC (a IS Person) -[IS Knows]-> (b IS Person) "
      "-[IS Knows]->+ (c IS Person) "
      "COLUMNS (a.name AS a, c.name AS c)"));
  matcher =
      matchFixedPoint(
          startFixedPoint("walk")
              .outputState(
                  /*append=*/true,
                  matchScan("knows")
                      .filter("not(eq(src, dst))")
                      .hashJoinInner(
                          matchPerson({"a_id", "a_name"}),
                          {.keys = {{"src = a_id"}}})
                      .hashJoinInner(
                          matchPerson({"b_id"}), {.keys = {{"dst = b_id"}}})
                      .project(
                          {"src",
                           "a_name",
                           "dst AS vertex",
                           "dst AS start",
                           "array[] AS visited",
                           "0 AS hops"}))
              .hashTableState(matchScan("knows")
                                  .aliases({"k_src", "k_dst"})
                                  .filter("not(eq(k_src, k_dst))"))
              .plan(matchDelta(
                        "walk",
                        {"src AS a_id",
                         "a_name",
                         "vertex",
                         "start",
                         "visited",
                         "hops"})
                        .filter("eq(hops, 0) OR not(eq(a_id, vertex))")
                        .stateHashJoin({"vertex"})
                        .aliases(
                            {"a_id",
                             "a_name",
                             "vertex",
                             "start",
                             "visited",
                             "hops",
                             "k_dst"})
                        .filter(
                            "not(axiom_array_contains(visited, k_dst)) "
                            "AND not(eq(k_dst, start))")
                        .project(
                            {"a_id",
                             "a_name",
                             "k_dst",
                             "start",
                             "if(hops >= 1, "
                             "axiom_array_append(visited, vertex), visited)",
                             "axiom_bigint_add(hops, 1)"}))
              .convergeOnEmpty({.maxIterations = 1'000}))
          .aliases({"a_id", "a_name", "vertex", "start", "visited", "hops"})
          .filter("hops >= 1")
          .hashJoinInner(
              matchPerson({"c_id", "c_name"}), {.keys = {{"vertex = c_id"}}})
          .project({"a_id", "a_name", "c_id", "c_name"})
          .filter("not(eq(c_id, a_id))")
          .project({"a_name", "c_name"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// A trail's walk stops at the hop that would cross an edge of the path before
// it: the step drops hops that cross 'e', and no condition on 'e' remains after
// the walk.
TEST_F(GraphTableTest, trailExcluded) {
  auto plan = toSingleNodePlan(parseGraphQuery(
      kPeopleGraph,
      "MATCH TRAIL (a IS Person) -[e IS Knows]-> (b IS Person) "
      "-[IS Knows]->+ (c IS Person) "
      "COLUMNS (a.name AS a, c.name AS c)"));
  auto matcher =
      matchFixedPoint(
          startFixedPoint("walk")
              .outputState(
                  /*append=*/true,
                  matchScan("knows")
                      .hashJoinInner(
                          matchPerson({"a_id", "a_name"}),
                          {.keys = {{"src = a_id"}}})
                      .hashJoinInner(
                          matchPerson({"b_id"}), {.keys = {{"dst = b_id"}}})
                      .project(
                          {"a_name",
                           "src",
                           "dst",
                           "dst AS vertex",
                           "array[] AS visited",
                           "0 AS hops"}))
              .hashTableState(matchScan("knows"))
              .plan(
                  matchDelta(
                      "walk",
                      {"a_name",
                       "src AS e_src",
                       "dst AS e_dst",
                       "vertex",
                       "visited",
                       "hops"})
                      .stateHashJoin({"vertex"})
                      .aliases(
                          {"a_name",
                           "e_src",
                           "e_dst",
                           "vertex",
                           "visited",
                           "hops",
                           "k_dst"})
                      .filter(
                          "not(axiom_array_contains(visited, row_constructor(vertex, k_dst))) "
                          "AND not(eq(row_constructor(e_src, e_dst), row_constructor(vertex, k_dst)))")
                      .project(
                          {"a_name",
                           "e_src",
                           "e_dst",
                           "k_dst",
                           "axiom_array_append(visited, "
                           "row_constructor(vertex, k_dst))",
                           "axiom_bigint_add(hops, 1)"}))
              .convergeOnEmpty({.maxIterations = 1'000}))
          .aliases({"a_name", "e_src", "e_dst", "vertex", "visited", "hops"})
          .filter("hops >= 1")
          .hashJoinInner(
              matchPerson({"c_id", "c_name"}), {.keys = {{"vertex = c_id"}}})
          .project({"a_name", "c_name"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// ANY SHORTEST over an acyclic walk that is the whole path keeps both the
// walk's checks and the shortest-walk pruning: a shortest walk that repeats no
// vertex reaches each search state first.
TEST_F(GraphTableTest, acyclicShortestPath) {
  auto plan = toSingleNodePlan(parseGraphQuery(
      kPeopleGraph,
      "MATCH ANY SHORTEST ACYCLIC (a IS Person) -[IS Knows]->+ (b IS Person) "
      "COLUMNS (a.name AS a, b.name AS b)"));
  auto earlierStates =
      velox::core::PlanMatcherBuilder()
          .stateSource("walk", /*delta=*/false)
          .aliases(
              {"s_id", "s_name", "s_vertex", "s_start", "s_visited", "s_hops"})
          .project(
              {"s_id",
               "s_name",
               "s_vertex",
               "if(s_hops < 1, s_hops, 1) AS s_depth",
               "s_hops"});
  auto step =
      matchDelta("walk", {"id", "name", "vertex", "start", "visited", "hops"})
          .stateHashJoin({"vertex"})
          .filter(
              "not(axiom_array_contains(visited, dst)) "
              "AND not(eq(dst, start))")
          .project(
              {"id",
               "name",
               "dst AS reached",
               "start",
               "if(hops >= 1, axiom_array_append(visited, vertex), visited) "
               "AS reached_visited",
               "axiom_bigint_add(hops, 1) AS reached_hops",
               "if(axiom_bigint_add(hops, 1) < 1, "
               "axiom_bigint_add(hops, 1), 1) AS depth"})
          .hashJoinAnti(
              std::move(earlierStates),
              {.keys =
                   std::vector<std::string>{
                       "id = s_id",
                       "name = s_name",
                       "reached = s_vertex",
                       "depth = s_depth"}})
          .rowNumber({"id", "name", "reached", "depth"}, 1)
          .project(
              {"id",
               "name",
               "reached",
               "start",
               "reached_visited",
               "reached_hops"});
  auto matcher =
      matchFixedPoint(
          startFixedPoint("walk")
              .outputState(
                  /*append=*/true,
                  matchPerson().project(
                      {"id",
                       "name",
                       "id AS vertex",
                       "id AS start",
                       "array[] AS visited",
                       "0 AS hops"}))
              .hashTableState(matchScan("knows").filter("not(eq(src, dst))"))
              .plan(std::move(step))
              .convergeOnEmpty({.maxIterations = 1'000}))
          .aliases({"id", "name", "vertex", "start", "visited", "hops"})
          .filter("hops >= 1")
          .hashJoinInner(
              matchPerson({"b_id", "b_name"}), {.keys = {{"vertex = b_id"}}})
          .project({"id", "name", "b_id", "b_name", "hops"})
          .topNRowNumber({"id", "b_id"}, {"hops"}, 1, /*rankColumn=*/false)
          .project({"name", "b_name"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// With several workers and edges too large to broadcast, the walks run as one
// loop spread over the workers by the vertex each walk has reached: the edges
// are repartitioned on their source, and each step repartitions the walks on
// the vertex they reach. The end joins the walks where they are.
TEST_F(GraphTableTest, partitionedRepetition) {
  optimizerOptions_.broadcastSizeLimit = 0;
  auto logicalPlan = parseGraphQuery(
      kPeopleGraph,
      "MATCH (a IS Person) -[IS Knows]->{1,2} (b IS Person) "
      "COLUMNS (a.name AS a, b.name AS b)");
  auto matcher =
      matchFixedPoint(
          startFixedPoint("walk")
              .outputState(
                  /*append=*/true, matchWalkStarts().shuffle({"vertex"}))
              .hashTableState(matchScan("knows").shuffle({"src"}))
              .plan(matchDelta("walk", {"name", "vertex", "hops"})
                        .filter("hops < 2")
                        .stateHashJoin({"vertex"})
                        .project(
                            {"name",
                             "dst AS reached",
                             "axiom_bigint_add(hops, 1)"})
                        .shuffle({"reached"}))
              .convergeOnEmptyEverywhere({.maxIterations = 3}))
          .aliases({"name", "vertex", "hops"})
          .filter("hops >= 1")
          .hashJoinInner(
              matchPerson({"id", "b_name"}).shuffle({"id"}),
              {.keys = {{"vertex = id"}}})
          .project({"name", "b_name"})
          .gather()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN(planVelox(logicalPlan).plan, matcher);
}

// A repeated subpath's hops are one repetition of its pattern, built once as
// the loop's hash table: the edges joined with the persons at both ends and
// filtered with the subpath's condition.
TEST_F(GraphTableTest, repeatedSubpath) {
  auto plan = toSingleNodePlan(parseGraphQuery(
      kPeopleGraph,
      "MATCH "
      "     (a IS Person) "
      "     ((x IS Person) -[IS Knows]-> (y IS Person) WHERE x.id < y.id){1,2} "
      "     (b IS Person) "
      "COLUMNS (a.name AS a, b.name AS b)"));
  auto matcher =
      matchFixedPoint(
          startFixedPoint("walk")
              .outputState(
                  /*append=*/true, matchWalkStarts())
              .hashTableState(
                  matchScan("knows")
                      .filter("src < dst")
                      .hashJoinInner(
                          matchPerson({"x_id"}), {.keys = {{"src = x_id"}}})
                      .hashJoinInner(
                          matchPerson({"y_id"}), {.keys = {{"dst = y_id"}}}))
              .plan(matchDelta("walk", {"name", "vertex", "hops"})
                        .filter("hops < 2")
                        .stateHashJoin({"vertex"})
                        .project({"name", "dst", "axiom_bigint_add(hops, 1)"}))
              .convergeOnEmpty({.maxIterations = 3}))
          .aliases({"name", "vertex", "hops"})
          .filter("hops >= 1")
          .hashJoinInner(
              matchPerson({"id", "b_name"}), {.keys = {{"vertex = id"}}})
          .project({"name", "b_name"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// Walks of at most one hop need no loop: the start's rows for zero hops, and
// the start joined with the edges for one.
TEST_F(GraphTableTest, upToOneHop) {
  auto plan = toSingleNodePlan(parseGraphQuery(
      kPeopleGraph,
      "MATCH (a IS Person) -[IS Knows]->{0,1} (b IS Person) "
      "COLUMNS (a.name AS a, b.name AS b)"));
  auto matcher =
      matchPerson()
          .project({"name", "id"})
          .localPartition(
              {matchScan("knows")
                   .hashJoinInner(matchPerson(), {.keys = {{"src = id"}}})
                   .project({"name", "dst"})})
          .aliases({"name", "vertex"})
          .hashJoinInner(
              matchPerson({"id", "b_name"}), {.keys = {{"vertex = id"}}})
          .project({"name", "b_name"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// An optional subpath walks zero or one hop, as {0,1} does, and the walks
// also carry its names: NULL for zero hops.
TEST_F(GraphTableTest, optionalSubpath) {
  auto plan = toSingleNodePlan(parseGraphQuery(
      kPeopleGraph,
      "MATCH (a IS Person) ((x IS Person) -[IS Knows]-> (m IS Person))? (b IS Person) "
      "COLUMNS (b.name AS b, m.name AS via)"));
  auto matcher =
      matchPerson()
          .project({"id", "null"})
          .localPartition({
              matchPerson({"a_id"})
                  .hashJoinInner(
                      matchScan("knows")
                          .hashJoinInner(
                              matchPerson({"x_id"}), {.keys = {{"src = x_id"}}})
                          .hashJoinInner(
                              matchPerson({"m_id", "m_name"}),
                              {.keys = {{"dst = m_id"}}}),
                      {.keys = {{"a_id = x_id"}}})
                  .project({"dst", "m_name"}),
          })
          .aliases({"vertex", "via"})
          .hashJoinInner(
              matchPerson({"b_id", "b_name"}), {.keys = {{"vertex = b_id"}}})
          .project({"b_name", "via"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// The end has fewer rows than the start, so the walk leaves from the end and
// reads each hop from its destination to its source.
TEST_F(GraphTableTest, repetitionFromEnd) {
  auto plan = toSingleNodePlan(parseGraphQuery(
      kPeopleGraph,
      "MATCH (a IS Person) -[k IS Knows]->{1,2} (b IS Person WHERE b.name = 'Dave') "
      "COLUMNS (a.name AS a, k.src AS sources)"));
  auto matcher =
      matchFixedPoint(
          startFixedPoint("walk")
              .outputState(
                  /*append=*/true,
                  matchPerson({"id", "name"})
                      .filter("name = 'Dave'")
                      .project({"id AS vertex", "[] AS sources", "0 AS hops"}))
              .hashTableState(matchScan("knows").project({"dst", "src"}))
              .plan(matchDelta("walk", {"vertex", "sources", "hops"})
                        .filter("hops < 2")
                        .stateHashJoin({"vertex"})
                        .project(
                            {"src",
                             "axiom_array_prepend(src, sources)",
                             "axiom_bigint_add(hops, 1)"}))
              .convergeOnEmpty({.maxIterations = 3}))
          .aliases({"vertex", "sources", "hops"})
          .filter("hops >= 1")
          .hashJoinInner(
              matchPerson({"id", "a_name"}), {.keys = {{"vertex = id"}}})
          .project({"a_name", "sources"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// A vertex keeps only the tables that can connect to its edges. InRegion
// reaches only regions, so the vertex between the two edges reads region alone,
// with no union over nation and region and no table ID column.
TEST_F(GraphTableTest, narrowing) {
  auto plan = toSingleNodePlan(parseGraphQuery(
      kNationGraph,
      "MATCH (a IS Nation) -[IS InRegion]-> (y IS Nation | Region) <-[IS InRegion]- (b IS Nation) "
      "COLUMNS (a.n_name AS a, y.r_name AS y, b.n_name AS b)"));
  auto matcher =
      matchScan("nation")
          .aliases({"a_name", "a_regionkey"})
          .hashJoinInner(
              matchScan("region"), {.keys = {{"a_regionkey = r_regionkey"}}})
          .hashJoinInner(
              matchScan("nation").aliases({"b_name", "b_regionkey"}),
              {.keys = {{"a_regionkey = b_regionkey"}}})
          .project({"a_name", "r_name", "b_name"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// A vertex between two edges reads its row from an edge whose rows are its
// rows. Each ReportsTo edge is its employee's row, so the manager between two
// hops is the second hop's row: employee is read once per hop and once for the
// top manager, and m's name comes from the second read.
TEST_F(GraphTableTest, edgeRows) {
  auto plan = toSingleNodePlan(parseGraphQuery(
      kManagerGraph,
      "MATCH (a IS Employee) -[IS ReportsTo]-> (m IS Employee) "
      "-[IS ReportsTo]-> (b IS Employee) "
      "COLUMNS (a.name AS a, m.name AS m, b.name AS b)"));
  auto matcher =
      matchScan("employee")
          .aliases({"a_manager", "a_name"})
          .hashJoinInner(
              matchScan("employee")
                  .aliases({"m_id", "m_manager", "m_name"})
                  .hashJoinInner(
                      matchScan("employee").aliases({"b_id", "b_name"}),
                      {.keys = {{"m_manager = b_id"}}}),
              {.keys = {{"a_manager = m_id"}}})
          .project({"a_name", "m_name", "b_name"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

} // namespace
} // namespace facebook::axiom::optimizer

# Copyright (c) Meta Platforms, Inc. and its affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

add_library(axiom_logical_plan_matcher ExprMatcher.cpp LogicalPlanMatcher.cpp)

target_link_libraries(
  axiom_logical_plan_matcher
  axiom_logical_plan
  axiom_logical_plan_builder
  GTest::gtest
)

if(AXIOM_BUILD_TESTING)
  add_executable(
    axiom_sql_presto_test
    AggregationParserTest.cpp
    CallParserTest.cpp
    ColumnFilteringTest.cpp
    DdlParserTest.cpp
    EnumLiteralTest.cpp
    ExprMatcherTest.cpp
    ExpressionParserTest.cpp
    IntervalParserTest.cpp
    PrestoSqlErrorTest.cpp
    PrestoParserTest.cpp
    PrestoParserTestBase.cpp
    ReferencedTablesTest.cpp
    GraphParserTest.cpp
    SortParserTest.cpp
    SplitStatementsTest.cpp
    SqlFunctionTest.cpp
    WithRecursiveTest.cpp
  )

  add_test(axiom_sql_presto_test axiom_sql_presto_test)

  target_link_libraries(
    axiom_sql_presto_test
    axiom_functions_prestosql
    axiom_logical_plan_matcher
    axiom_logical_plan_builder
    axiom_logical_plan_test_table_functions
    axiom_sql_presto_parser
    axiom_system_connector
    axiom_test_connector
    GTest::gmock
    glog::glog
    GTest::gtest
    GTest::gtest_main
  )
endif()

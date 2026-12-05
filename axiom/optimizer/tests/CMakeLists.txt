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

add_library(axiom_optimizer_tests_tpch_data_generator TpchDataGenerator.cpp)

target_link_libraries(
  axiom_optimizer_tests_tpch_data_generator
  axiom_cli
  axiom_logical_plan_builder
  axiom_optimizer_core
  velox_tpch_gen
  axiom_tpch_connector_metadata
  axiom_hive_connector_metadata
  axiom_runner_tests_utils
  velox_exec_test_lib
  velox_dwio_parquet_reader
  velox_dwio_parquet_writer
  velox_dwio_native_parquet_reader
  velox_dwio_dwrf_writer
  GTest::gtest
  GTest::gtest_main
)

add_library(axiom_optimizer_tests_query_test_base QueryTestBase.cpp)

target_link_libraries(
  axiom_optimizer_tests_query_test_base
  axiom_logical_plan_test_table_functions
  axiom_optimizer_core
  axiom_optimizer_v1
  velox_functions_axiom
  axiom_functions_prestosql
  axiom_optimizer
  axiom_sql_presto_parser
  axiom_test_connector
  velox_tpch_gen
  axiom_hive_connector_metadata
  axiom_runner_tests_utils
  velox_exec_test_lib
  velox_dwio_parquet_reader
  velox_dwio_native_parquet_reader
  GTest::gtest
  GTest::gtest_main
)

add_library(axiom_optimizer_tests_plan_matcher ExprMatcher.cpp PlanMatcher.cpp)

target_link_libraries(
  axiom_optimizer_tests_plan_matcher
  velox_hive_connector
  velox_parse_parser
  velox_exec_test_lib
  GTest::gmock
  glog::glog
  GTest::gtest
  GTest::gtest_main
)

add_library(axiom_optimizer_tests_hive_queries_test_base HiveQueriesTestBase.cpp)

target_link_libraries(
  axiom_optimizer_tests_hive_queries_test_base
  axiom_optimizer_tests_tpch_data_generator
  axiom_optimizer_tests_plan_matcher
  axiom_optimizer_tests_query_test_base
  axiom_sql_presto_parser
  axiom_optimizer_multifragment_plan
  axiom_runner_tests_utils
)

add_library(axiom_optimizer_tests_tpch_queries TpchQueries.cpp)

target_link_libraries(
  axiom_optimizer_tests_tpch_queries
  velox_dwio_common_test_utils
  Boost::headers
)

# Holds a support library and no suite, so it follows the libraries above.
add_subdirectory(utils)

if(AXIOM_BUILD_TESTING)
  add_executable(axiom_optimizer_tpch_plan_test TpchPlanTest.cpp TpchResultTest.cpp)

  add_test(
    NAME axiom_optimizer_tpch_plan_test
    COMMAND axiom_optimizer_tpch_plan_test
    WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
  )

  target_link_libraries(
    axiom_optimizer_tpch_plan_test
    velox_dwio_common_test_utils
    velox_exec_test_lib
    axiom_optimizer_tests_tpch_data_generator
    axiom_optimizer_tests_tpch_queries
    axiom_optimizer_tests_query_test_base
    axiom_optimizer_tests_hive_queries_test_base
    axiom_runner_tests_utils
    GTest::gtest
  )

  add_executable(
    axiom_optimizer_tests
    AggregationTest.cpp
    BitSetTest.cpp
    DistinctAggregationTest.cpp
    OutputNodeTest.cpp
    ConnectorPushdownPassTest.cpp
    ConnectorPushdownTest.cpp
    CsvReadWriteTest.cpp
    DeleteTest.cpp
    DomainTest.cpp
    ExchangeSerdeTest.cpp
    ExprMatcherTest.cpp
    ExistencePushdownTest.cpp
    FilterPushdownTest.cpp
    FilteredTableStatsTest.cpp
    FiltersTest.cpp
    FixedPointTest.cpp
    HiveRowIdentityTest.cpp
    InferenceTest.cpp
    JoinFilterPropagationTest.cpp
    JoinFilterProjectionTest.cpp
    JoinTest.cpp
    LimitTest.cpp
    MetadataCountsTest.cpp
    MultiFragmentPlanTest.cpp
    OptimizerOptionsTest.cpp
    OrderByTest.cpp
    TpchDataGenerator.cpp
    PlaceholderTest.cpp
    PlanTest.cpp
    ObserveTest.cpp
    PythonCallTest.cpp
    RemoteOutputTest.cpp
    QueryGraphContextTest.cpp
    QueryWidthTest.cpp
    RankingTest.cpp
    RowLevelDeleteTest.cpp
    SetTest.cpp
    SubfieldTest.cpp
    SubqueryTest.cpp
    SubqueryFoldTest.cpp
    SyntacticJoinOrderTest.cpp
    TableFunctionTest.cpp
    TableSampleTest.cpp
    FeatureGen.cpp
    GraphTableTest.cpp
    Genies.cpp
    BucketedExecutionTest.cpp
    ConstantExprEvaluatorTest.cpp
    HiveBucketedExecutionTest.cpp
    TestConnectorQueryTest.cpp
    TpchConnectorQueryTest.cpp
    UnionAllTest.cpp
    UnnestTest.cpp
    UnknownStatsJoinTest.cpp
    ValuesTest.cpp
    VectorSearchTest.cpp
    WindowTest.cpp
    WriteTest.cpp
    AlgebraicPropertiesTest.cpp
    EstimateProviderTest.cpp
    FilterSimplificationTest.cpp
    JoinHypergraphTest.cpp
    NodePrinterTest.cpp
    RelationSetTest.cpp
    RelationalPropertiesTest.cpp
    VeloxExprImporterTest.cpp
  )

  add_test(
    NAME axiom_optimizer_tests
    COMMAND axiom_optimizer_tests
    WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
  )

  target_link_libraries(
    axiom_optimizer_tests
    axiom_optimizer_test_utils
    axiom_optimizer
    axiom_optimizer_core
    axiom_logical_plan_builder
    axiom_optimizer_tests_hive_queries_test_base
    axiom_optimizer_tests_tpch_data_generator
    axiom_optimizer_tests_plan_matcher
    axiom_optimizer_tests_query_test_base
    axiom_runner_tests_utils
    axiom_test_connector
    velox_async_rpc_function_registry
    velox_dwio_text_reader_register
    velox_dwio_text_writer_register
    GTest::gmock
    glog::glog
    GTest::gtest
    GTest::gtest_main
  )
endif()

add_library(axiom_optimizer_tests_sql_file SqlFile.cpp)

target_link_libraries(axiom_optimizer_tests_sql_file velox_exception)

if(AXIOM_BUILD_TESTING)
  add_executable(axiom_optimizer_sql_file_test SqlFileTest.cpp)

  add_test(NAME axiom_optimizer_sql_file_test COMMAND axiom_optimizer_sql_file_test)

  target_link_libraries(
    axiom_optimizer_sql_file_test
    axiom_optimizer_tests_sql_file
    GTest::gmock
    GTest::gtest
    GTest::gtest_main
  )
endif()

add_library(axiom_optimizer_tests_sql_test_base SqlTestBase.cpp)

target_link_libraries(
  axiom_optimizer_tests_sql_test_base
  axiom_application
  axiom_logical_plan_test_table_functions
  axiom_common
  axiom_optimizer_core
  axiom_optimizer_v1
  axiom_functions_prestosql
  axiom_optimizer
  axiom_runner_local_runner
  axiom_sql_presto_parser
  axiom_test_connector
  velox_connector_registry
  velox_exec_test_lib
  velox_expression
  velox_functions_axiom
  velox_presto_query_config
  velox_query_config_provider
)

if(AXIOM_BUILD_TESTING)
  add_executable(axiom_optimizer_sql_test SqlTest.cpp)

  # One ctest entry per (optimizer version, query .sql file) so ctest runs the
  # files in parallel. Each .sql file has its own heavy per-file SetUpTestCase
  # (DuckDB runner + reference tables), so per-file is the right granularity:
  # gtest_discover_tests or gtest sharding would re-run that setup per test/shard.
  # The registerQueryFile<> list in SqlTest.cpp's main() remains the source of
  # truth for which files are registered. Deleting a registered file makes
  # registration throw, but adding a .sql file without a registerQueryFile<> call
  # is NOT caught here: its ctest entry matches no tests and gtest still exits 0.
  # Keep main()'s list in sync when adding query files.
  file(
    GLOB _sql_files
    CONFIGURE_DEPENDS
    RELATIVE ${CMAKE_CURRENT_SOURCE_DIR}/sql
    ${CMAKE_CURRENT_SOURCE_DIR}/sql/*.sql
  )
  # Setup fragments (e.g. common_setup.sql) are not query files.
  list(FILTER _sql_files EXCLUDE REGEX "_setup\\.sql$")
  foreach(_ver V1 V2)
    string(TOLOWER ${_ver} _vlower)
    foreach(_f ${_sql_files})
      get_filename_component(_name ${_f} NAME_WE)
      add_test(
        NAME axiom_optimizer_sql_test_${_vlower}_${_name}
        COMMAND axiom_optimizer_sql_test --gtest_filter=${_ver}/SqlTest_${_name}.*
        WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
      )
    endforeach()
  endforeach()

  target_link_libraries(
    axiom_optimizer_sql_test
    axiom_optimizer_tests_sql_test_base
    axiom_optimizer_tests_sql_file
    velox_connector_registry
    velox_dwio_common_test_utils
    velox_presto_types
    GTest::gtest
  )
endif()

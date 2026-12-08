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
#pragma once

#include <memory>
#include <string>
#include <utility>

#include "axiom/logical_plan/ExprResolver.h"
#include "axiom/session/BaseSession.h"
#include "axiom/sql/presto/ParserOptions.h"

namespace facebook::axiom::logical_plan {
class TableFunctionRegistry;
} // namespace facebook::axiom::logical_plan

namespace axiom::sql::presto {

class VectorIndexCodecTrainer;

/// What the parser is given for one query: the query's context and its writer,
/// plus the typed ParserOptions parsed from the parser's slice of the query's
/// session properties, the engine's vector index codec trainer, the table
/// functions the query can call, and the evaluator that folds constant
/// expressions.
class ParserSession final : public facebook::axiom::BaseSession {
 public:
  ParserSession(
      facebook::axiom::connector::ConnectorContextPtr context,
      std::shared_ptr<facebook::velox::BaseRuntimeStatWriter> statsWriter,
      facebook::axiom::connector::Properties properties,
      ParserOptions options,
      std::shared_ptr<const VectorIndexCodecTrainer> vectorIndexCodecTrainer,
      std::shared_ptr<
          const facebook::axiom::logical_plan::TableFunctionRegistry>
          tableFunctions,
      facebook::axiom::logical_plan::ExprResolver::ConstantEvaluator
          constantEvaluator)
      : BaseSession(
            std::move(context),
            std::move(statsWriter),
            std::move(properties)),
        options_{std::move(options)},
        vectorIndexCodecTrainer_{std::move(vectorIndexCodecTrainer)},
        tableFunctions_{std::move(tableFunctions)},
        constantEvaluator_{std::move(constantEvaluator)} {}

  const ParserOptions& options() const {
    return options_;
  }

  /// The engine's trainer of REFRESH VECTOR INDEX's codecs, or null to train
  /// each codec with vector_index_train (see VectorIndexCodecTrainer).
  const std::shared_ptr<const VectorIndexCodecTrainer>&
  vectorIndexCodecTrainer() const {
    return vectorIndexCodecTrainer_;
  }

  /// The table functions a query can call besides vector_search, or null for
  /// none.
  const std::shared_ptr<
      const facebook::axiom::logical_plan::TableFunctionRegistry>&
  tableFunctions() const {
    return tableFunctions_;
  }

  /// Folds the constant expressions of the query, including table function
  /// arguments, or null to leave them unfolded. A query that calls a table
  /// function requires it.
  const facebook::axiom::logical_plan::ExprResolver::ConstantEvaluator&
  constantEvaluator() const {
    return constantEvaluator_;
  }

 private:
  const ParserOptions options_;
  const std::shared_ptr<const VectorIndexCodecTrainer> vectorIndexCodecTrainer_;
  const std::shared_ptr<
      const facebook::axiom::logical_plan::TableFunctionRegistry>
      tableFunctions_;
  const facebook::axiom::logical_plan::ExprResolver::ConstantEvaluator
      constantEvaluator_;
};

using ParserSessionPtr = std::shared_ptr<ParserSession>;

} // namespace axiom::sql::presto

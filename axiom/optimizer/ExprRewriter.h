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

#include <type_traits>

#include <folly/container/F14Map.h>

#include "axiom/optimizer/ExprFactory.h"
#include "axiom/optimizer/NoContext.h"
#include "axiom/optimizer/QueryGraph.h"
#include "velox/common/base/Exceptions.h"

namespace facebook::axiom::optimizer {

/// Base for expression rewrites, the expression counterpart of NodeRewriter.
/// Default implementations rewrite the children and rebuild an expression only
/// when a child changed (identity-equal pointer comparison). Subclasses
/// override the per-kind hooks they transform.
///
/// Expressions are interned, so one subexpression can be an argument of many
/// calls, and a chain of n expressions that each read the previous one twice
/// has 2^n paths. A rewriter without a context caches the result of each
/// subexpression and visits it once. Its hooks must therefore return the same
/// result for an expression wherever it is reached, and any state they update
/// must tolerate being updated once per distinct expression. A rewriter whose
/// result depends on a `TContext` passed down from the parent does not cache;
/// it can cache in an override of rewriteExpr() when that is safe.
///
/// Example: a rewriter that replaces column `a` with column `b`.
///
///   class ReplaceA : public ExprRewriter<> {
///    public:
///     using ExprRewriter::ExprRewriter;
///
///    protected:
///     ExprCP rewriteColumn(ColumnCP column, NoContext&) override {
///       return column == a ? b : column;
///     }
///   };
///
///   ExprCP rewritten = ReplaceA{builder}.rewrite(expr);
template <typename TContext = NoContext>
class ExprRewriter {
 public:
  explicit ExprRewriter(Builder& builder)
      : builder_{builder}, factory_{builder} {}

  virtual ~ExprRewriter() = default;

  /// Returns the rewritten 'expr'. Without a context, returns the cached
  /// result when 'expr' was rewritten before.
  ExprCP rewrite(ExprCP expr, TContext& context) {
    if constexpr (kCachingEnabled) {
      if (const auto it = cache_.find(expr); it != cache_.end()) {
        return it->second;
      }
      ExprCP result = rewriteExpr(expr, context);
      cache_.emplace(expr, result);
      return result;
    } else {
      return rewriteExpr(expr, context);
    }
  }

  /// Convenience overload available when `TContext` is `NoContext`.
  ExprCP rewrite(ExprCP expr)
    requires std::is_same_v<TContext, NoContext>
  {
    NoContext empty{};
    return rewrite(expr, empty);
  }

  /// Rewrites each of 'exprs', in order.
  ExprVector rewrite(const ExprVector& exprs, TContext& context) {
    ExprVector result;
    result.reserve(exprs.size());
    for (ExprCP expr : exprs) {
      result.push_back(rewrite(expr, context));
    }
    return result;
  }

  /// Convenience overload available when `TContext` is `NoContext`.
  ExprVector rewrite(const ExprVector& exprs)
    requires std::is_same_v<TContext, NoContext>
  {
    NoContext empty{};
    return rewrite(exprs, empty);
  }

 protected:
  /// Dispatches by `expr->type()` to the matching `rewriteX` hook. An override
  /// sees every expression before its hook, for example to replace whole
  /// subexpressions.
  virtual ExprCP rewriteExpr(ExprCP expr, TContext& context) {
    switch (expr->type()) {
      case PlanType::kColumnExpr:
        return rewriteColumn(expr->as<Column>(), context);
      case PlanType::kLiteralExpr:
        return rewriteLiteral(expr->as<Literal>(), context);
      case PlanType::kCallExpr:
        return rewriteCall(expr->as<Call>(), context);
      case PlanType::kFieldExpr:
        return rewriteField(expr->as<Field>(), context);
      case PlanType::kLambdaExpr:
        return rewriteLambda(expr->as<Lambda>(), context);
      default:
        VELOX_NYI("Cannot rewrite {}: {}", expr->typeName(), expr->toString());
    }
  }

  virtual ExprCP rewriteColumn(ColumnCP column, TContext& /*context*/) {
    return column;
  }

  virtual ExprCP rewriteLiteral(LiteralCP literal, TContext& /*context*/) {
    return literal;
  }

  virtual ExprCP rewriteCall(CallCP call, TContext& context) {
    ExprVector args;
    args.reserve(call->args().size());
    bool changed = false;
    for (ExprCP arg : call->args()) {
      ExprCP newArg = rewrite(arg, context);
      changed |= newArg != arg;
      args.push_back(newArg);
    }
    if (!changed) {
      return call;
    }
    return factory_.rebuildCall(call, std::move(args));
  }

  virtual ExprCP rewriteField(const Field* field, TContext& context) {
    ExprCP base = rewrite(field->base(), context);
    if (base == field->base()) {
      return field;
    }
    return factory_.rebuildField(field, base);
  }

  virtual ExprCP rewriteLambda(const Lambda* lambda, TContext& context) {
    ExprCP body = rewrite(lambda->body(), context);
    if (body == lambda->body()) {
      return lambda;
    }
    return factory_.rebuildLambda(lambda, body);
  }

  Builder& builder() {
    return builder_;
  }

  const ExprFactory& factory() const {
    return factory_;
  }

 private:
  static constexpr bool kCachingEnabled = std::is_same_v<TContext, NoContext>;

  Builder& builder_;
  const ExprFactory factory_;

  // Maps each expression rewritten so far to its result. Used only when
  // 'kCachingEnabled'.
  folly::F14FastMap<ExprCP, ExprCP> cache_;
};

} // namespace facebook::axiom::optimizer

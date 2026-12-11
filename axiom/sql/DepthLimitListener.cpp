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

#include "axiom/sql/DepthLimitListener.h"

#include "velox/common/base/Exceptions.h"

namespace axiom::sql {

namespace {

[[noreturn]] void failAt(
    const std::function<void(const antlr4::Token& start)>& fail,
    const antlr4::Token& token) {
  fail(token);
  VELOX_UNREACHABLE("DepthLimitListener's fail callback must throw");
}

} // namespace

void DepthLimitListener::checkBrackets(
    antlr4::CommonTokenStream& tokens) const {
  tokens.fill();
  uint32_t depth{0};
  for (const auto* token : tokens.getTokens()) {
    const auto text = token->getText();
    if (text == "(" || text == "[") {
      if (++depth > maxDepth_) {
        failAt(fail_, *token);
      }
    } else if ((text == ")" || text == "]") && depth > 0) {
      --depth;
    }
  }
}

void DepthLimitListener::enterEveryRule(antlr4::ParserRuleContext* context) {
  if (++depth_ > maxDepth_) {
    failAt(fail_, *context->getStart());
  }
}

} // namespace axiom::sql

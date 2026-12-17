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

#include "axiom/sql/NestingDepthLimit.h"

#include "velox/common/base/Exceptions.h"

namespace axiom::sql {

NestingDepthLimit::NestingDepthLimit(
    uint32_t maxDepth,
    BracketTypes brackets,
    std::function<void(const antlr4::Token& start)> fail)
    : brackets_{brackets}, listener_{maxDepth, std::move(fail)} {}

void NestingDepthLimit::apply(
    antlr4::CommonTokenStream& tokens,
    antlr4::Parser& parser) {
  uint32_t depth{0};
  for (auto* token = tokens.LT(1); token->getType() != antlr4::Token::EOF;
       tokens.consume(), token = tokens.LT(1)) {
    const auto type = token->getType();
    if (type == brackets_.openParen || type == brackets_.openBracket) {
      if (++depth > listener_.maxDepth()) {
        listener_.failAt(*token);
      }
    } else if (
        (type == brackets_.closeParen || type == brackets_.closeBracket) &&
        depth > 0) {
      --depth;
    }
  }
  tokens.seek(0);
  // Applying again does not count each rule twice.
  parser.removeParseListener(&listener_);
  parser.addParseListener(&listener_);
}

void NestingDepthLimit::reset() {
  listener_.reset();
}

void NestingDepthLimit::RuleDepthListener::enterEveryRule(
    antlr4::ParserRuleContext* context) {
  if (++depth_ > maxDepth_) {
    failAt(*context->getStart());
  }
}

void NestingDepthLimit::RuleDepthListener::exitEveryRule(
    antlr4::ParserRuleContext* /*context*/) {
  if (depth_ > 0) {
    --depth_;
  }
}

void NestingDepthLimit::RuleDepthListener::failAt(
    const antlr4::Token& start) const {
  fail_(start);
  VELOX_UNREACHABLE("NestingDepthLimit's fail callback must throw");
}

} // namespace axiom::sql

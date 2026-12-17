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

#include <functional>

#include <antlr4-runtime.h>

namespace axiom::sql {

/// Bounds how deeply a query nests, so that deep input fails before it
/// exhausts time, memory or the stack. One limit applies to the nesting of
/// ( and [ before an ANTLR parser runs, and to the nesting of grammar rules
/// while it runs. The parser looks ahead through nested brackets before it
/// enters a rule, so brackets are checked first. At every bracket, the parser
/// is at least as many grammar rules deep as brackets are open, so the bracket
/// check rejects only input the rule check would also reject.
///
///   NestingDepthLimit depthLimit(1024, kBracketTypes, fail);
///   depthLimit.apply(tokens, parser);
///   parser.singleStatement();
class NestingDepthLimit {
 public:
  /// Lexer token types of the brackets.
  struct BracketTypes {
    size_t openParen;
    size_t closeParen;
    size_t openBracket;
    size_t closeBracket;
  };

  /// @param fail Called with the first token of the bracket or grammar rule
  /// nested deeper than 'maxDepth'. Must throw.
  NestingDepthLimit(
      uint32_t maxDepth,
      BracketTypes brackets,
      std::function<void(const antlr4::Token& start)> fail);

  /// Fails at the first bracket in 'tokens' nested deeper than the limit, then
  /// makes 'parser' fail when grammar rules nest deeper than the limit. Reads
  /// 'tokens' from its lexer only up to that bracket, and rewinds it to the
  /// first token. Call before parsing.
  void apply(antlr4::CommonTokenStream& tokens, antlr4::Parser& parser);

  /// Resets the rule depth, to parse again after a failed attempt.
  void reset();

 private:
  // Counts rule depth as the parser enters and exits rules.
  class RuleDepthListener : public antlr4::tree::ParseTreeListener {
   public:
    RuleDepthListener(
        uint32_t maxDepth,
        std::function<void(const antlr4::Token& start)> fail)
        : maxDepth_{maxDepth}, fail_{std::move(fail)} {}

    void enterEveryRule(antlr4::ParserRuleContext* context) override;

    void exitEveryRule(antlr4::ParserRuleContext* context) override;

    void visitTerminal(antlr4::tree::TerminalNode* /*node*/) override {}

    void visitErrorNode(antlr4::tree::ErrorNode* /*node*/) override {}

    void reset() {
      depth_ = 0;
    }

    uint32_t maxDepth() const {
      return maxDepth_;
    }

    // Calls the fail callback, which must throw.
    [[noreturn]] void failAt(const antlr4::Token& start) const;

   private:
    const uint32_t maxDepth_;
    const std::function<void(const antlr4::Token& start)> fail_;
    uint32_t depth_{0};
  };

  const BracketTypes brackets_;
  RuleDepthListener listener_;
};

} // namespace axiom::sql

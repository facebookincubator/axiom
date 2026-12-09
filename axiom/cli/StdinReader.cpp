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

#include "axiom/cli/StdinReader.h"
#include <fmt/format.h>
#include <algorithm>
#include <cerrno>
#include "axiom/cli/linenoise/linenoise.h"
#include "axiom/sql/presto/PrestoParser.h"
#include "folly/ScopeGuard.h"

namespace axiom::cli {

namespace {
std::string collapseWhitespace(std::string str) {
  std::replace_if(str.begin(), str.end(), ::isspace, ' ');
  str.erase(
      std::unique(
          str.begin(),
          str.end(),
          [](char a, char b) { return a == ' ' && b == ' '; }),
      str.end());
  return str;
}
} // namespace

std::string readCommand(const std::string& prompt, bool& atEnd) {
  std::string command;
  atEnd = false;

  bool stripLeadingSpaces = true;

  for (;;) {
    errno = 0;
    char* rawLine = linenoise(prompt.c_str());
    if (rawLine == nullptr) {
      // linenoise runs the terminal in raw mode with ISIG cleared, so Ctrl+C is
      // not a signal here -- it returns nullptr with errno == EAGAIN (Ctrl+D
      // and EOF set ENOENT). Map Ctrl+C to "discard the partial command and
      // re-prompt" (like readline/psql); Ctrl+D and EOF end input.
      if (errno == EAGAIN) {
        command.clear();
        stripLeadingSpaces = true;
        continue;
      }
      break;
    }
    SCOPE_EXIT {
      free(rawLine);
    };

    std::string line(rawLine);

    int64_t startPos = 0;
    if (stripLeadingSpaces) {
      for (; startPos < line.size(); ++startPos) {
        if (std::isspace(line[startPos])) {
          continue;
        }
        break;
      }
    }

    if (startPos == line.size()) {
      continue;
    }

    // Dot-commands don't require a ';' terminator. Return immediately
    // when the first non-whitespace character is '.'.
    if (stripLeadingSpaces && line[startPos] == '.') {
      auto result = line.substr(startPos);
      // Strip trailing ';' and whitespace if present, for consistency
      // with how SQL commands are returned.
      auto end = result.find_last_not_of(" \t;");
      if (end != std::string::npos) {
        result = result.substr(0, end + 1);
      }
      linenoiseHistoryAdd(line.c_str());
      return result;
    }

    stripLeadingSpaces = false;
    command += line.substr(startPos);
    command += '\n';

    const auto statements = sql::presto::PrestoParser::splitStatements(command);
    if (statements.unterminated.empty()) {
      if (statements.terminated.empty()) {
        return "";
      }
      const std::string_view last = statements.terminated.back();
      auto result =
          command.substr(0, last.data() + last.size() - command.data());
      linenoiseHistoryAdd(
          fmt::format("{};", collapseWhitespace(result)).c_str());
      return result;
    }
  }
  atEnd = true;
  return command;
}

} // namespace axiom::cli

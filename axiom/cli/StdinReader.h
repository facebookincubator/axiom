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

#include <string>

namespace axiom::cli {

/// Reads a multi-line command from stdin with linenoise, until the lines read
/// hold no unterminated statement (see `PrestoParser::splitStatements`).
/// @param prompt The prompt to display.
/// @param atEnd Output parameter set to true if EOF is reached.
/// @return Command text with leading whitespace removed, up to the end of its
/// last statement, without the ';'. Empty when the lines hold no statement.
std::string readCommand(const std::string& prompt, bool& atEnd);

} // namespace axiom::cli

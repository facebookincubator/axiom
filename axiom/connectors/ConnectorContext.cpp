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

#include "axiom/connectors/ConnectorContext.h"

namespace facebook::axiom::connector {

ConnectorContext::ConnectorContext(
    std::string queryId,
    std::string user,
    ConnectorProperties properties,
    StatWriterProvider statWriterProvider,
    const ConnectorMetadataRegistry::Registry& metadataRegistry)
    : queryId_{std::move(queryId)},
      user_{std::move(user)},
      properties_{std::move(properties)},
      statWriterProvider_{std::move(statWriterProvider)},
      metadataRegistry_{metadataRegistry} {
  VELOX_CHECK(
      statWriterProvider_, "ConnectorContext requires a stat writer provider");
}

namespace {
Properties propertiesFor(
    const ConnectorProperties& properties,
    std::string_view connectorId) {
  const auto it = properties.find(connectorId);
  if (it == properties.end()) {
    return {};
  }
  return it->second;
}

const auto& queryKindNames() {
  static const folly::F14FastMap<QueryKind, std::string_view> kNames = {
      {QueryKind::kRead, "READ"},
      {QueryKind::kWrite, "WRITE"},
  };
  return kNames;
}
} // namespace

AXIOM_DEFINE_ENUM_NAME(QueryKind, queryKindNames);

void ConnectorContext::setQueryKind(QueryKind kind) {
  VELOX_CHECK(
      !queryKind_->load().has_value(),
      "Query kind is already set: {}",
      queryId_);
  queryKind_->store(kind);
}

void ConnectorContext::setTokenProvider(
    std::shared_ptr<velox::filesystems::TokenProvider> tokenProvider) {
  VELOX_CHECK_NOT_NULL(tokenProvider, "Token provider is null: {}", queryId_);
  auto current = tokenProvider_->wlock();
  VELOX_CHECK_NULL(*current, "Token provider is already set: {}", queryId_);
  *current = std::move(tokenProvider);
}

void ConnectorContext::setCancellationToken(folly::CancellationToken token) {
  VELOX_CHECK(
      token.canBeCancelled(),
      "Cancellation token must be cancellable: {}",
      queryId_);
  auto current = cancellationToken_.wlock();
  VELOX_CHECK(
      !current->canBeCancelled(),
      "Cancellation token is already set: {}",
      queryId_);
  *current = std::move(token);
}

folly::CancellationToken ConnectorContext::cancellationToken() const {
  return cancellationToken_.copy();
}

StatWriterProvider ConnectorContext::noopStatWriterProvider() {
  return [](std::string_view) {
    return std::make_shared<velox::NoopRuntimeStatWriter>();
  };
}

ConnectorSessionPtr ConnectorContext::sessionFor(std::string_view connectorId) {
  auto entry = sessions_.withRLock([&](const auto& sessions) {
    const auto it = sessions.find(connectorId);
    return it == sessions.end() ? nullptr : it->second;
  });
  if (!entry) {
    auto fresh = std::make_shared<Entry>();
    entry = sessions_.withWLock([&](auto& sessions) {
      return sessions.try_emplace(std::string{connectorId}, std::move(fresh))
          .first->second;
    });
  }

  folly::call_once(entry->once, [&] {
    // call_once does not latch on an exception, so a throw here leaves the
    // entry unbuilt and the next caller retries it.
    auto metadata = metadataRegistry_.get(std::string{connectorId});
    auto statsWriter = statWriterProvider_(connectorId);
    VELOX_CHECK_NOT_NULL(
        statsWriter, "Stat writer provider returned null for {}", connectorId);

    auto session = std::make_shared<ConnectorSession>(
        queryId_,
        user_,
        propertiesFor(properties_, connectorId),
        std::move(statsWriter),
        queryKind_,
        tokenProvider_);
    session->setQueryState(metadata->makeQueryState(*session));
    entry->session = std::move(session);
  });

  return entry->session;
}

} // namespace facebook::axiom::connector

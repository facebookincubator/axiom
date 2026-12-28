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

#include <boost/algorithm/string.hpp>

#include "axiom/logical_plan/Expr.h"
#include "axiom/logical_plan/ExprPrinter.h"
#include "axiom/logical_plan/ExprVisitor.h"
#include "axiom/logical_plan/LogicalPlanNode.h"
#include "velox/common/encode/Base64.h"
#include "velox/common/serialization/Serializable.h"

namespace facebook::axiom::logical_plan {

namespace {
// Visits an expression and every expression nested in it, except the
// expressions of a subquery's plan. Subclasses override the visits of the
// kinds they act on.
class RecursiveExprVisitor : public ExprVisitor {
 public:
  void visit(const SubqueryExpr& expr, ExprVisitorContext& context)
      const override {
    visitInputs(expr, context);
  }

  void visit(const InputReferenceExpr& expr, ExprVisitorContext& context)
      const override {
    visitInputs(expr, context);
  }

  void visit(const ConstantExpr& expr, ExprVisitorContext& context)
      const override {
    visitInputs(expr, context);
  }

  void visit(const PlaceholderExpr& expr, ExprVisitorContext& context)
      const override {
    visitInputs(expr, context);
  }

  void visit(const CallExpr& expr, ExprVisitorContext& context) const override {
    visitInputs(expr, context);
  }

  void visit(const PythonCallExpr& expr, ExprVisitorContext& context)
      const override {
    visitInputs(expr, context);
  }

  void visit(const SpecialFormExpr& expr, ExprVisitorContext& context)
      const override {
    visitInputs(expr, context);
  }

  void visit(const AggregateExpr& expr, ExprVisitorContext& context)
      const override {
    visitAggregate(expr, context);
  }

  void visit(const SpecialFormAggExpr& expr, ExprVisitorContext& context)
      const override {
    visitAggregate(expr, context);
  }

  void visit(const WindowExpr& expr, ExprVisitorContext& context)
      const override {
    visitExpressions(expr.partitionKeys(), context);
    visitOrdering(expr.ordering(), context);
    if (expr.frame().startValue != nullptr) {
      expr.frame().startValue->accept(*this, context);
    }
    if (expr.frame().endValue != nullptr) {
      expr.frame().endValue->accept(*this, context);
    }
    visitInputs(expr, context);
  }

  void visit(const LambdaExpr& expr, ExprVisitorContext& context)
      const override {
    expr.body()->accept(*this, context);
  }

 private:
  void visitAggregate(const AggregateExpr& expr, ExprVisitorContext& context)
      const {
    if (expr.filter() != nullptr) {
      expr.filter()->accept(*this, context);
    }
    visitOrdering(expr.ordering(), context);
    visitInputs(expr, context);
  }

  void visitOrdering(
      const std::vector<SortingField>& ordering,
      ExprVisitorContext& context) const {
    for (const auto& field : ordering) {
      field.expression->accept(*this, context);
    }
  }

  void visitExpressions(
      const std::vector<ExprPtr>& expressions,
      ExprVisitorContext& context) const {
    for (const auto& expression : expressions) {
      expression->accept(*this, context);
    }
  }
};

// Invokes a function for each subquery nested in an expression.
class SubqueryVisitor : public RecursiveExprVisitor {
 public:
  struct Context : public ExprVisitorContext {
    explicit Context(folly::FunctionRef<void(const SubqueryExpr&)> visit)
        : visit{visit} {}

    folly::FunctionRef<void(const SubqueryExpr&)> visit;
  };

  void visit(const SubqueryExpr& expr, ExprVisitorContext& context)
      const override {
    static_cast<Context&>(context).visit(expr);
  }
};

// Invokes a function for each reference to a column in an expression.
class InputReferenceVisitor : public RecursiveExprVisitor {
 public:
  struct Context : public ExprVisitorContext {
    explicit Context(folly::FunctionRef<void(const InputReferenceExpr&)> visit)
        : visit{visit} {}

    folly::FunctionRef<void(const InputReferenceExpr&)> visit;
  };

  void visit(const InputReferenceExpr& expr, ExprVisitorContext& context)
      const override {
    static_cast<Context&>(context).visit(expr);
  }

  // A reference to an argument of the lambda names no column.
  void visit(const LambdaExpr& expr, ExprVisitorContext& context)
      const override {
    auto& myContext = static_cast<Context&>(context);
    expr.body()->forEachInputReference(
        [&](const InputReferenceExpr& reference) {
          if (!expr.signature()->containsChild(reference.name())) {
            myContext.visit(reference);
          }
        });
  }
};

const auto& exprKindNames() {
  static const folly::F14FastMap<ExprKind, std::string_view> kNames = {
      {ExprKind::kInputReference, "InputReference"},
      {ExprKind::kConstant, "Constant"},
      {ExprKind::kCall, "Call"},
      {ExprKind::kSpecialForm, "SpecialForm"},
      {ExprKind::kAggregate, "Aggregate"},
      {ExprKind::kWindow, "Window"},
      {ExprKind::kLambda, "Lambda"},
      {ExprKind::kSubquery, "Subquery"},
      {ExprKind::kSpecialFormAgg, "SpecialFormAgg"},
      {ExprKind::kPlaceholder, "Placeholder"},
      {ExprKind::kPythonCall, "PythonCall"},
  };
  return kNames;
}
} // namespace

AXIOM_DEFINE_ENUM_NAME(ExprKind, exprKindNames);

void Expr::forEachSubquery(
    folly::FunctionRef<void(const SubqueryExpr&)> visit) const {
  const SubqueryVisitor visitor;
  SubqueryVisitor::Context context{visit};
  accept(visitor, context);
}

void Expr::forEachInputReference(
    folly::FunctionRef<void(const InputReferenceExpr&)> visit) const {
  const InputReferenceVisitor visitor;
  InputReferenceVisitor::Context context{visit};
  accept(visitor, context);
}

bool Expr::equalNullableExprs(const ExprPtr& lhs, const ExprPtr& rhs) {
  if (lhs == nullptr && rhs == nullptr) {
    return true;
  }
  if (lhs == nullptr || rhs == nullptr) {
    return false;
  }
  return *lhs == *rhs;
}

bool Expr::operator==(const Expr& other) const {
  if (this == &other) {
    return true;
  }
  if (kind_ != other.kind_) {
    return false;
  }
  if (*type_ != *other.type_) {
    return false;
  }
  if (!equalExprVectors(inputs_, other.inputs_)) {
    return false;
  }
  return equalTo(other);
}

bool InputReferenceExpr::equalTo(const Expr& other) const {
  return name_ == other.as<InputReferenceExpr>()->name_;
}

bool ConstantExpr::equalTo(const Expr& other) const {
  return *value_ == *other.as<ConstantExpr>()->value_;
}

bool PlaceholderExpr::equalTo(const Expr& other) const {
  return position_ == other.as<PlaceholderExpr>()->position_;
}

namespace {
// Returns the rank of an integer type, larger for wider types, or std::nullopt
// for any other type.
std::optional<int> integerRank(const velox::Type& type) {
  if (type == *velox::TINYINT()) {
    return 0;
  }
  if (type == *velox::SMALLINT()) {
    return 1;
  }
  if (type == *velox::INTEGER()) {
    return 2;
  }
  if (type == *velox::BIGINT()) {
    return 3;
  }
  return std::nullopt;
}

// Returns the value of an integer Variant.
int64_t integerValue(const velox::Variant& value) {
  switch (value.kind()) {
    case velox::TypeKind::TINYINT:
      return value.value<int8_t>();
    case velox::TypeKind::SMALLINT:
      return value.value<int16_t>();
    case velox::TypeKind::INTEGER:
      return value.value<int32_t>();
    case velox::TypeKind::BIGINT:
      return value.value<int64_t>();
    default:
      VELOX_UNREACHABLE();
  }
}
} // namespace

// static
std::optional<velox::Variant> ConstantExpr::tryConvert(
    const velox::Variant& value,
    const velox::TypePtr& from,
    const velox::TypePtr& to) {
  if (from->equivalent(*to)) {
    return value;
  }
  if (value.isNull()) {
    return velox::Variant::null(to->kind());
  }

  const auto fromRank = integerRank(*from);
  const auto toRank = integerRank(*to);
  if (fromRank.has_value() && toRank.has_value() && *fromRank <= *toRank) {
    const auto integer = integerValue(value);
    switch (to->kind()) {
      case velox::TypeKind::SMALLINT:
        return velox::Variant(static_cast<int16_t>(integer));
      case velox::TypeKind::INTEGER:
        return velox::Variant(static_cast<int32_t>(integer));
      case velox::TypeKind::BIGINT:
        return velox::Variant(integer);
      default:
        VELOX_UNREACHABLE();
    }
  }

  if (from->isRow() && to->isRow() && from->size() == to->size()) {
    std::vector<velox::Variant> fields;
    fields.reserve(from->size());
    for (size_t i = 0; i < from->size(); ++i) {
      auto field = tryConvert(value.row()[i], from->childAt(i), to->childAt(i));
      if (!field.has_value()) {
        return std::nullopt;
      }
      fields.push_back(std::move(*field));
    }
    return velox::Variant::row(std::move(fields));
  }
  return std::nullopt;
}

bool CallExpr::equalTo(const Expr& other) const {
  return name_ == other.as<CallExpr>()->name_;
}

bool PythonCallExpr::equalTo(const Expr& other) const {
  return *function_ == *other.as<PythonCallExpr>()->function_;
}

bool SpecialFormExpr::equalTo(const Expr& other) const {
  return form_ == other.as<SpecialFormExpr>()->form_;
}

namespace {
bool hasCaptures(const Expr& expr, const velox::RowType& signature) {
  if (expr.isInputReference()) {
    return !signature.containsChild(expr.as<InputReferenceExpr>()->name());
  }
  if (expr.isLambda()) {
    return false;
  }
  for (const auto& input : expr.inputs()) {
    if (hasCaptures(*input, signature)) {
      return true;
    }
  }
  return false;
}
} // namespace

void AggregateExpr::rejectLambdaCaptures() const {
  for (const auto& input : inputs_) {
    if (input->isLambda()) {
      const auto* lambda = input->as<LambdaExpr>();
      VELOX_USER_CHECK(
          !hasCaptures(*lambda->body(), *lambda->signature()),
          "Lambda captures are not supported in aggregate functions: {}",
          name_);
    }
  }
}

bool AggregateExpr::equalTo(const Expr& other) const {
  const auto* rhs = other.as<AggregateExpr>();
  return name_ == rhs->name_ && distinct_ == rhs->distinct_ &&
      equalNullableExprs(filter_, rhs->filter_) && ordering_ == rhs->ordering_;
}

bool SpecialFormAggExpr::equalTo(const Expr& other) const {
  const auto* rhs = other.as<SpecialFormAggExpr>();
  return AggregateExpr::equalTo(other) && kind_ == rhs->kind_ &&
      allowFallback_ == rhs->allowFallback_;
}

bool WindowExpr::Frame::operator==(const Frame& other) const {
  return type == other.type && startType == other.startType &&
      equalNullableExprs(startValue, other.startValue) &&
      endType == other.endType && equalNullableExprs(endValue, other.endValue);
}

namespace {

bool isOffsetBound(WindowExpr::BoundType type) {
  return type == WindowExpr::BoundType::kPreceding ||
      type == WindowExpr::BoundType::kFollowing;
}

void validateFrameBound(
    WindowExpr::WindowType windowType,
    WindowExpr::BoundType boundType,
    const ExprPtr& value,
    const std::vector<SortingField>& ordering) {
  if (!isOffsetBound(boundType)) {
    VELOX_USER_CHECK_NULL(
        value,
        "Window frame bound value must be null for bound type: {}",
        WindowExpr::toName(boundType));
    return;
  }
  VELOX_USER_CHECK_NOT_NULL(
      value,
      "Window frame bound value is required for bound type: {}",
      WindowExpr::toName(boundType));

  if (windowType == WindowExpr::WindowType::kRange) {
    VELOX_USER_CHECK_EQ(
        ordering.size(),
        1,
        "Window RANGE frame with offset bound requires exactly one ORDER BY key: {}",
        ordering.size());
    const auto& orderKeyType = ordering[0].expression->type();
    VELOX_USER_CHECK(
        *value->type() == *orderKeyType,
        "Window RANGE frame bound must evaluate to the ORDER BY type: bound={}, order by={}",
        value->type()->toString(),
        orderKeyType->toString());
  }
}

void validateFrame(
    const WindowExpr::Frame& frame,
    const std::vector<SortingField>& ordering) {
  validateFrameBound(frame.type, frame.startType, frame.startValue, ordering);
  validateFrameBound(frame.type, frame.endType, frame.endValue, ordering);
}

} // namespace

WindowExpr::WindowExpr(
    velox::TypePtr type,
    std::string name,
    std::vector<ExprPtr> inputs,
    std::vector<ExprPtr> partitionKeys,
    std::vector<SortingField> ordering,
    Frame frame,
    bool ignoreNulls)
    : Expr{ExprKind::kWindow, std::move(type), std::move(inputs)},
      name_{std::move(name)},
      partitionKeys_{std::move(partitionKeys)},
      ordering_{std::move(ordering)},
      frame_{std::move(frame)},
      ignoreNulls_{ignoreNulls} {
  validateFrame(frame_, ordering_);
}

bool SortingField::operator==(const SortingField& other) const {
  VELOX_CHECK_NOT_NULL(expression);
  VELOX_CHECK_NOT_NULL(other.expression);
  return *expression == *other.expression && order == other.order;
}

bool WindowExpr::equalTo(const Expr& other) const {
  const auto* rhs = other.as<WindowExpr>();
  return name_ == rhs->name_ && ignoreNulls_ == rhs->ignoreNulls_ &&
      frame_ == rhs->frame_ &&
      equalExprVectors(partitionKeys_, rhs->partitionKeys_) &&
      ordering_ == rhs->ordering_;
}

bool LambdaExpr::equalTo(const Expr& other) const {
  const auto* rhs = other.as<LambdaExpr>();
  return *signature_ == *rhs->signature_ && *body_ == *rhs->body_;
}

bool SubqueryExpr::equalTo(const Expr& other) const {
  return *subquery_ == *other.as<SubqueryExpr>()->subquery_;
}

std::string Expr::toString() const {
  return ExprPrinter::toText(*this);
}

namespace {
/// Helper to serialize a vector of expressions to a folly::dynamic array.
template <typename T, typename Serializer>
folly::dynamic serializeVector(const std::vector<T>& items, Serializer&& fn) {
  folly::dynamic arr = folly::dynamic::array;
  for (const auto& item : items) {
    arr.push_back(fn(item));
  }
  return arr;
}

/// Helper to deserialize the "inputs" field from a folly::dynamic object.
std::vector<ExprPtr> deserializeInputs(
    const folly::dynamic& obj,
    void* context) {
  std::vector<ExprPtr> result;
  if (obj.count("inputs")) {
    for (const auto& input : obj["inputs"]) {
      result.push_back(velox::ISerializable::deserialize<Expr>(input, context));
    }
  }
  return result;
}

/// Helper to deserialize the "type" field from a folly::dynamic object.
velox::TypePtr deserializeTypeField(const folly::dynamic& obj) {
  return velox::ISerializable::deserialize<velox::Type>(obj["type"]);
}
} // namespace

folly::dynamic Expr::serializeBase(std::string_view name) const {
  folly::dynamic obj = folly::dynamic::object;
  obj["name"] = name;
  obj["type"] = type_->serialize();
  if (!inputs_.empty()) {
    obj["inputs"] = serializeVector(
        inputs_, [](const ExprPtr& e) { return e->serialize(); });
  }
  return obj;
}

// static
void Expr::registerSerDe() {
  auto& registry = velox::DeserializationWithContextRegistryForSharedPtr();
  registry.Register("ConstantExpr", ConstantExpr::create);
  registry.Register("InputReferenceExpr", InputReferenceExpr::create);
  registry.Register("CallExpr", CallExpr::create);
  registry.Register("SpecialFormExpr", SpecialFormExpr::create);
  registry.Register("AggregateExpr", AggregateExpr::create);
  registry.Register("SpecialFormAggExpr", SpecialFormAggExpr::create);
  registry.Register("WindowExpr", WindowExpr::create);
  registry.Register("LambdaExpr", LambdaExpr::create);
  registry.Register("SubqueryExpr", SubqueryExpr::create);
  registry.Register("PlaceholderExpr", PlaceholderExpr::create);
  registry.Register("PythonCallExpr", PythonCallExpr::create);
}

folly::dynamic PlaceholderExpr::serialize() const {
  auto obj = serializeBase("PlaceholderExpr");
  obj["position"] = position_;
  return obj;
}

// static
ExprPtr PlaceholderExpr::create(const folly::dynamic& obj, void* /*context*/) {
  return std::make_shared<PlaceholderExpr>(
      deserializeTypeField(obj), obj["position"].asInt());
}

folly::dynamic ConstantExpr::serialize() const {
  auto obj = serializeBase("ConstantExpr");
  obj["value"] = value_->serialize();
  return obj;
}

// static
ExprPtr ConstantExpr::create(const folly::dynamic& obj, void* /*context*/) {
  auto type = deserializeTypeField(obj);
  auto value =
      std::make_shared<velox::Variant>(velox::Variant::create(obj["value"]));
  return std::make_shared<ConstantExpr>(std::move(type), std::move(value));
}

folly::dynamic InputReferenceExpr::serialize() const {
  auto obj = serializeBase("InputReferenceExpr");
  obj["inputName"] = name_;
  return obj;
}

// static
ExprPtr InputReferenceExpr::create(
    const folly::dynamic& obj,
    void* /*context*/) {
  auto type = deserializeTypeField(obj);
  return std::make_shared<InputReferenceExpr>(
      std::move(type), obj["inputName"].asString());
}

folly::dynamic CallExpr::serialize() const {
  auto obj = serializeBase("CallExpr");
  obj["functionName"] = name_;
  return obj;
}

// static
ExprPtr CallExpr::create(const folly::dynamic& obj, void* context) {
  auto type = deserializeTypeField(obj);
  auto inputs = deserializeInputs(obj, context);
  return std::make_shared<CallExpr>(
      std::move(type), obj["functionName"].asString(), std::move(inputs));
}

folly::dynamic PythonCallExpr::serialize() const {
  auto obj = serializeBase("PythonCallExpr");
  obj["functionName"] = function_->name;
  obj["pickledFunction"] =
      velox::encoding::Base64::encode(function_->pickledFunction);
  obj["environmentUri"] = function_->environmentUri;
  obj["pythonVersion"] = function_->pythonVersion;
  obj["deterministic"] = function_->deterministic;
  return obj;
}

// static
ExprPtr PythonCallExpr::create(const folly::dynamic& obj, void* context) {
  auto type = deserializeTypeField(obj);
  auto inputs = deserializeInputs(obj, context);
  auto function = std::make_shared<PythonFunction>(PythonFunction{
      .name = obj["functionName"].asString(),
      .pickledFunction =
          velox::encoding::Base64::decode(obj["pickledFunction"].asString()),
      .environmentUri = obj["environmentUri"].asString(),
      .pythonVersion = obj["pythonVersion"].asString(),
      .deterministic = obj["deterministic"].asBool(),
  });
  return std::make_shared<PythonCallExpr>(
      std::move(type), std::move(function), std::move(inputs));
}

folly::dynamic SpecialFormExpr::serialize() const {
  auto obj = serializeBase("SpecialFormExpr");
  obj["form"] = SpecialFormName::toName(form_);
  return obj;
}

// static
ExprPtr SpecialFormExpr::create(const folly::dynamic& obj, void* context) {
  auto type = deserializeTypeField(obj);
  auto form = SpecialFormName::toSpecialForm(obj["form"].asString());
  auto inputs = deserializeInputs(obj, context);
  return std::make_shared<SpecialFormExpr>(
      std::move(type), form, std::move(inputs));
}

folly::dynamic SortOrder::serialize() const {
  folly::dynamic obj = folly::dynamic::object;
  obj["ascending"] = ascending_;
  obj["nullsFirst"] = nullsFirst_;
  return obj;
}

// static
SortOrder SortOrder::deserialize(const folly::dynamic& obj) {
  return SortOrder{obj["ascending"].asBool(), obj["nullsFirst"].asBool()};
}

folly::dynamic SortingField::serialize() const {
  folly::dynamic obj = folly::dynamic::object;
  obj["expression"] = expression->serialize();
  obj["order"] = order.serialize();
  return obj;
}

// static
SortingField SortingField::deserialize(
    const folly::dynamic& obj,
    void* context) {
  return SortingField{
      velox::ISerializable::deserialize<Expr>(obj["expression"], context),
      SortOrder::deserialize(obj["order"])};
}

folly::dynamic AggregateExpr::serialize() const {
  auto obj = serializeBase("AggregateExpr");
  obj["functionName"] = name_;
  obj["distinct"] = distinct_;
  if (filter_) {
    obj["filter"] = filter_->serialize();
  }
  if (!ordering_.empty()) {
    obj["ordering"] = serializeVector(
        ordering_, [](const SortingField& f) { return f.serialize(); });
  }
  return obj;
}

// static
ExprPtr AggregateExpr::create(const folly::dynamic& obj, void* context) {
  auto type = deserializeTypeField(obj);
  auto inputs = deserializeInputs(obj, context);
  ExprPtr filter = nullptr;
  if (obj.count("filter")) {
    filter = velox::ISerializable::deserialize<Expr>(obj["filter"], context);
  }
  std::vector<SortingField> ordering;
  if (obj.count("ordering")) {
    for (const auto& field : obj["ordering"]) {
      ordering.push_back(SortingField::deserialize(field, context));
    }
  }
  return std::make_shared<AggregateExpr>(
      std::move(type),
      obj["functionName"].asString(),
      std::move(inputs),
      std::move(filter),
      std::move(ordering),
      obj["distinct"].asBool());
}

folly::dynamic SpecialFormAggExpr::serialize() const {
  auto obj = serializeBase("SpecialFormAggExpr");
  obj["specialAggregateKind"] = SpecialAggregateKindName::toName(kind_);
  obj["allowFallback"] = allowFallback_;
  return obj;
}

// static
ExprPtr SpecialFormAggExpr::create(const folly::dynamic& obj, void* context) {
  auto inputs = deserializeInputs(obj, context);
  auto kind = SpecialAggregateKindName::toSpecialAggregateKind(
      obj["specialAggregateKind"].asString());
  return std::make_shared<SpecialFormAggExpr>(
      kind, std::move(inputs), obj["allowFallback"].asBool());
}

folly::dynamic WindowExpr::Frame::serialize() const {
  folly::dynamic obj = folly::dynamic::object;
  obj["type"] = WindowExpr::toName(type);
  obj["startType"] = WindowExpr::toName(startType);
  if (startValue) {
    obj["startValue"] = startValue->serialize();
  }
  obj["endType"] = WindowExpr::toName(endType);
  if (endValue) {
    obj["endValue"] = endValue->serialize();
  }
  return obj;
}

// static
WindowExpr::Frame WindowExpr::Frame::deserialize(
    const folly::dynamic& obj,
    void* context) {
  ExprPtr startValue = nullptr;
  if (obj.count("startValue")) {
    startValue =
        velox::ISerializable::deserialize<Expr>(obj["startValue"], context);
  }
  ExprPtr endValue = nullptr;
  if (obj.count("endValue")) {
    endValue =
        velox::ISerializable::deserialize<Expr>(obj["endValue"], context);
  }
  return Frame{
      WindowExpr::toWindowType(obj["type"].asString()),
      WindowExpr::toBoundType(obj["startType"].asString()),
      std::move(startValue),
      WindowExpr::toBoundType(obj["endType"].asString()),
      std::move(endValue)};
}

folly::dynamic WindowExpr::serialize() const {
  auto obj = serializeBase("WindowExpr");
  obj["functionName"] = name_;
  obj["ignoreNulls"] = ignoreNulls_;
  obj["frame"] = frame_.serialize();
  if (!partitionKeys_.empty()) {
    obj["partitionKeys"] = serializeVector(
        partitionKeys_, [](const ExprPtr& e) { return e->serialize(); });
  }
  if (!ordering_.empty()) {
    obj["ordering"] = serializeVector(
        ordering_, [](const SortingField& f) { return f.serialize(); });
  }
  return obj;
}

// static
ExprPtr WindowExpr::create(const folly::dynamic& obj, void* context) {
  auto type = deserializeTypeField(obj);
  auto inputs = deserializeInputs(obj, context);
  std::vector<ExprPtr> partitionKeys;
  if (obj.count("partitionKeys")) {
    for (const auto& key : obj["partitionKeys"]) {
      partitionKeys.push_back(
          velox::ISerializable::deserialize<Expr>(key, context));
    }
  }
  std::vector<SortingField> ordering;
  if (obj.count("ordering")) {
    for (const auto& field : obj["ordering"]) {
      ordering.push_back(SortingField::deserialize(field, context));
    }
  }
  auto frame = Frame::deserialize(obj["frame"], context);
  return std::make_shared<WindowExpr>(
      std::move(type),
      obj["functionName"].asString(),
      std::move(inputs),
      std::move(partitionKeys),
      std::move(ordering),
      std::move(frame),
      obj["ignoreNulls"].asBool());
}

folly::dynamic LambdaExpr::serialize() const {
  auto obj = serializeBase("LambdaExpr");
  obj["signature"] = signature_->serialize();
  obj["body"] = body_->serialize();
  return obj;
}

// static
ExprPtr LambdaExpr::create(const folly::dynamic& obj, void* context) {
  auto signature = std::dynamic_pointer_cast<const velox::RowType>(
      velox::ISerializable::deserialize<velox::Type>(obj["signature"]));
  auto body = velox::ISerializable::deserialize<Expr>(obj["body"], context);
  return std::make_shared<LambdaExpr>(std::move(signature), std::move(body));
}

void InputReferenceExpr::accept(
    const ExprVisitor& visitor,
    ExprVisitorContext& context) const {
  visitor.visit(*this, context);
}

void ConstantExpr::accept(
    const ExprVisitor& visitor,
    ExprVisitorContext& context) const {
  visitor.visit(*this, context);
}

void PlaceholderExpr::accept(
    const ExprVisitor& visitor,
    ExprVisitorContext& context) const {
  visitor.visit(*this, context);
}

void CallExpr::accept(const ExprVisitor& visitor, ExprVisitorContext& context)
    const {
  visitor.visit(*this, context);
}

void PythonCallExpr::accept(
    const ExprVisitor& visitor,
    ExprVisitorContext& context) const {
  visitor.visit(*this, context);
}

void SpecialFormExpr::accept(
    const ExprVisitor& visitor,
    ExprVisitorContext& context) const {
  visitor.visit(*this, context);
}

void AggregateExpr::accept(
    const ExprVisitor& visitor,
    ExprVisitorContext& context) const {
  visitor.visit(*this, context);
}

void SpecialFormAggExpr::accept(
    const ExprVisitor& visitor,
    ExprVisitorContext& context) const {
  visitor.visit(*this, context);
}

void WindowExpr::accept(const ExprVisitor& visitor, ExprVisitorContext& context)
    const {
  visitor.visit(*this, context);
}

void LambdaExpr::accept(const ExprVisitor& visitor, ExprVisitorContext& context)
    const {
  visitor.visit(*this, context);
}

void SubqueryExpr::accept(
    const ExprVisitor& visitor,
    ExprVisitorContext& context) const {
  visitor.visit(*this, context);
}

folly::dynamic SubqueryExpr::serialize() const {
  auto obj = serializeBase("SubqueryExpr");
  obj["subquery"] = subquery_->serialize();
  return obj;
}

// static
ExprPtr SubqueryExpr::create(const folly::dynamic& obj, void* context) {
  auto subquery = velox::ISerializable::deserialize<LogicalPlanNode>(
      obj["subquery"], context);
  return std::make_shared<SubqueryExpr>(std::move(subquery));
}

// static
const SortOrder SortOrder::kAscNullsFirst{true, true};

// static
const SortOrder SortOrder::kAscNullsLast{true, false};

// static
const SortOrder SortOrder::kDescNullsFirst{false, true};

// static
const SortOrder SortOrder::kDescNullsLast{false, false};

namespace {
const auto& specialFormNames() {
  static const folly::F14FastMap<SpecialForm, std::string_view> kNames = {
      {SpecialForm::kAnd, "AND"},
      {SpecialForm::kOr, "OR"},
      {SpecialForm::kCast, "CAST"},
      {SpecialForm::kTryCast, "TRY_CAST"},
      {SpecialForm::kTry, "TRY"},
      {SpecialForm::kDereference, "DEREFERENCE"},
      {SpecialForm::kCoalesce, "COALESCE"},
      {SpecialForm::kIf, "IF"},
      {SpecialForm::kSwitch, "SWITCH"},
      {SpecialForm::kStar, "STAR"},
      {SpecialForm::kIn, "IN"},
      {SpecialForm::kExists, "EXISTS"},
      {SpecialForm::kNullIf, "NULLIF"},
      {SpecialForm::kInArray, "IN_ARRAY"},
      {SpecialForm::kRowConstructor, "ROW_CONSTRUCTOR"},
      {SpecialForm::kCase, "CASE"},
  };
  return kNames;
}
} // namespace

AXIOM_DEFINE_ENUM_NAME(SpecialForm, specialFormNames)

namespace {
const auto& specialAggregateKindNames() {
  static const folly::F14FastMap<SpecialAggregateKind, std::string_view>
      kNames = {
          {SpecialAggregateKind::kMetadataRowCount, "METADATA_ROW_COUNT"},
          {SpecialAggregateKind::kMetadataNullCount, "METADATA_NULL_COUNT"},
          {SpecialAggregateKind::kMetadataNonNullCount,
           "METADATA_NON_NULL_COUNT"},
      };
  return kNames;
}
} // namespace

AXIOM_DEFINE_ENUM_NAME(SpecialAggregateKind, specialAggregateKindNames)

SpecialFormAggExpr::SpecialFormAggExpr(
    SpecialAggregateKind kind,
    std::vector<ExprPtr> inputs,
    bool allowFallback)
    : AggregateExpr{ExprKind::kSpecialFormAgg, velox::BIGINT(), std::string(SpecialAggregateKindName::toName(kind)), std::move(inputs)},
      kind_{kind},
      allowFallback_{allowFallback} {
  switch (kind_) {
    case SpecialAggregateKind::kMetadataRowCount:
      VELOX_USER_CHECK_EQ(
          inputs_.size(),
          0,
          "Metadata aggregate takes no inputs: {}",
          SpecialAggregateKindName::toName(kind_));
      break;
    case SpecialAggregateKind::kMetadataNullCount:
    case SpecialAggregateKind::kMetadataNonNullCount:
      VELOX_USER_CHECK_EQ(
          inputs_.size(),
          1,
          "Metadata aggregate takes exactly one input: {}",
          SpecialAggregateKindName::toName(kind_));
      break;
  }
}

namespace {
void validateDereferenceInputs(
    const velox::TypePtr& type,
    const std::vector<ExprPtr>& inputs) {
  VELOX_USER_CHECK_EQ(
      inputs.size(), 2, "DEREFERENCE must have exactly two inputs");

  VELOX_USER_CHECK(
      inputs[0]->type()->isRow(),
      "First input to DEREFERENCE must be a struct");

  const auto& rowType = inputs[0]->type()->asRow();

  VELOX_USER_CHECK(
      inputs[1]->type()->kind() == velox::TypeKind::VARCHAR ||
          inputs[1]->type()->kind() == velox::TypeKind::INTEGER,
      "Second input to DEREFERENCE must be a constant string or integer. Got: {}",
      inputs[1]->type()->toString());

  VELOX_USER_CHECK(
      inputs[1]->isConstant(),
      "Second input to DEREFERENCE must be a constant");

  const auto* fieldExpr = inputs[1]->as<ConstantExpr>();
  VELOX_USER_CHECK(
      !fieldExpr->isNull(), "Second input to DEREFERENCE must not be null");

  if (fieldExpr->type()->kind() == velox::TypeKind::VARCHAR) {
    const auto& fieldName =
        fieldExpr->value()->value<velox::TypeKind::VARCHAR>();
    VELOX_USER_CHECK(
        !fieldName.empty(),
        "Second input to DEREFERENCE must not be emtpy string");

    const auto index = rowType.getChildIdxIfExists(fieldName);
    VELOX_USER_CHECK(
        index.has_value(),
        "Field name specified in DEREFERENCE is not found in the struct: {} not in {}",
        fieldName,
        folly::join(", ", rowType.names()));

    VELOX_USER_CHECK(
        type->equivalent(*rowType.childAt(index.value())),
        "Result type of DEREFERENCE must be the same as the type of the field: {} vs {}",
        type->toString(),
        rowType.childAt(index.value())->toString());
  } else {
    const auto index = fieldExpr->value()->value<int32_t>();

    VELOX_USER_CHECK_GE(index, 0, "Field index must be >= 0");
    VELOX_USER_CHECK_LT(
        index, rowType.size(), "Field index must be < size of the row type");

    VELOX_USER_CHECK(
        type->equivalent(*rowType.childAt(index)),
        "Result type of DEREFERENCE must be the same as the type of the field: {} vs {}",
        type->toString(),
        rowType.childAt(index)->toString());
  }
}

void validateIfInputs(
    const velox::TypePtr& type,
    const std::vector<ExprPtr>& inputs) {
  VELOX_USER_CHECK_GE(
      inputs.size(), 2, "IF must have exactly either two or three inputs");
  VELOX_USER_CHECK_LE(
      inputs.size(), 3, "IF must have exactly either two or three inputs");

  VELOX_USER_CHECK_EQ(
      inputs[0]->type()->kind(),
      velox::TypeKind::BOOLEAN,
      "First input to IF must be boolean");

  const auto& thenType = inputs[1]->type();
  VELOX_USER_CHECK(
      type->equivalent(*thenType),
      "Second input to IF must have the same type as the result of the expression: {} vs {}",
      type->toString(),
      thenType->toString());

  if (inputs.size() == 3) {
    const auto& elseType = inputs[2]->type();
    VELOX_USER_CHECK(
        type->equivalent(*elseType),
        "Third input to IF must have the same type as the result of the expression: {} vs {}",
        type->toString(),
        elseType->toString());
  }
}

// Validates the WHEN and THEN inputs of SWITCH and CASE, which alternate
// starting at 'firstWhen', and the optional ELSE input that follows them. Each
// WHEN input must have type 'whenType'.
void validateWhenThenInputs(
    std::string_view form,
    const velox::TypePtr& type,
    const std::vector<ExprPtr>& inputs,
    size_t firstWhen,
    const velox::TypePtr& whenType) {
  const size_t numCases{(inputs.size() - firstWhen) / 2};
  VELOX_USER_CHECK_GE(numCases, 1, "{} must have at least one WHEN", form);

  for (size_t i = 0; i < numCases; ++i) {
    const auto& when = inputs[firstWhen + 2 * i];
    VELOX_USER_CHECK(
        whenType->equivalent(*when->type()),
        "When clauses in {} must have type {}: {}",
        form,
        whenType->toString(),
        when->type()->toString());

    const auto& then = inputs[firstWhen + 2 * i + 1];
    VELOX_USER_CHECK(
        type->equivalent(*then->type()),
        "Then clauses in {} must have the same type as the output of the {}: {} vs. {}",
        form,
        form,
        type->toString(),
        then->type()->toString());
  }

  if ((inputs.size() - firstWhen) % 2 == 1) {
    const auto& elseClause = inputs.back();
    VELOX_USER_CHECK(
        type->equivalent(*elseClause->type()),
        "Else clause in {} must have the same type as the output of the {}: {} vs. {}",
        form,
        form,
        type->toString(),
        elseClause->type()->toString());
  }
}

void validateInArrayInputs(
    const velox::TypePtr& type,
    const std::vector<ExprPtr>& inputs) {
  VELOX_USER_CHECK_EQ(
      type->kind(),
      velox::TypeKind::BOOLEAN,
      "IN_ARRAY expression must return boolean type");
  VELOX_USER_CHECK_EQ(inputs.size(), 2, "IN_ARRAY must have two inputs");

  const auto& valueType = inputs[0]->type();
  const auto& valuesType = inputs[1]->type();
  VELOX_USER_CHECK(
      valuesType->equivalent(*velox::ARRAY(valueType)),
      "IN_ARRAY values must be an array of the checked value's type: {} vs {}",
      valuesType->toString(),
      valueType->toString());

  VELOX_USER_CHECK(
      inputs[1]->isConstant(), "IN_ARRAY values must be a constant");
  const auto& values = *inputs[1]->as<ConstantExpr>()->value();
  VELOX_USER_CHECK(!values.isNull(), "IN_ARRAY values must not be NULL");
  VELOX_USER_CHECK(
      !values.array().empty(), "IN_ARRAY values must not be empty");
}

void validateInInputs(
    const velox::TypePtr& type,
    const std::vector<ExprPtr>& inputs) {
  VELOX_USER_CHECK_EQ(
      type->kind(),
      velox::TypeKind::BOOLEAN,
      "IN expression must return boolean type");
  VELOX_USER_CHECK_GE(inputs.size(), 2, "IN must have at least two inputs");
  auto leftType = inputs[0]->type();
  for (size_t i = 1; i < inputs.size(); ++i) {
    VELOX_USER_CHECK(
        inputs[i]->type()->equivalent(*leftType),
        "All inputs to IN must have the same type as the left operand: {} vs {}",
        inputs[i]->type()->toString(),
        leftType->toString());
  }
}
} // namespace

SpecialFormExpr::SpecialFormExpr(
    velox::TypePtr type,
    SpecialForm form,
    std::vector<ExprPtr> inputs)
    : Expr{ExprKind::kSpecialForm, std::move(type), std::move(inputs)},
      form_{form} {
  switch (form) {
    case SpecialForm::kAnd:
    case SpecialForm::kOr:
      VELOX_USER_CHECK_GE(
          inputs_.size(),
          2,
          "{} must have at least two inputs",
          SpecialFormName::toName(form));

      for (const auto& input : inputs_) {
        VELOX_USER_CHECK(
            input->type()->kind() == velox::TypeKind::BOOLEAN ||
                input->type()->kind() == velox::TypeKind::UNKNOWN,
            "All inputs to AND and OR must be boolean, but got {}",
            input->type()->toString());
      }
      break;
    case SpecialForm::kCast:
    case SpecialForm::kTryCast:
      VELOX_USER_CHECK_EQ(
          inputs_.size(),
          1,
          "{} must have exactly one input",
          SpecialFormName::toName(form));
      VELOX_CHECK(
          !type_->isFunction(),
          "Cannot apply CAST to function type: {}",
          inputs_[0]->type()->toString());
      break;
    case SpecialForm::kTry:
      VELOX_USER_CHECK_EQ(inputs_.size(), 1, "TRY must have exactly one input");
      break;
    case SpecialForm::kDereference:
      validateDereferenceInputs(type_, inputs_);
      break;
    case SpecialForm::kCoalesce:
      VELOX_USER_CHECK_GE(
          inputs_.size(), 2, "COALESCE must have at least two inputs");

      for (const auto& firstType = inputs_[0]->type();
           const auto& input : inputs_) {
        VELOX_USER_CHECK(
            firstType->equivalent(*input->type()),
            "All inputs to COALESCE must have the same type: {} vs {}",
            firstType->toString(),
            input->type()->toString());
      }
      break;
    case SpecialForm::kIf:
      validateIfInputs(type_, inputs_);
      break;
    case SpecialForm::kSwitch:
      validateWhenThenInputs("SWITCH", type_, inputs_, 0, velox::BOOLEAN());
      break;
    case SpecialForm::kCase:
      VELOX_USER_CHECK_GE(inputs_.size(), 1, "CASE must have a subject");
      validateWhenThenInputs("CASE", type_, inputs_, 1, inputs_[0]->type());
      break;
    case SpecialForm::kStar:
      VELOX_USER_CHECK_GE(
          inputs_.size(), 0, "'*' expression cannot not have any inputs");
      break;
    case SpecialForm::kIn:
      validateInInputs(type_, inputs_);
      break;
    case SpecialForm::kInArray:
      validateInArrayInputs(type_, inputs_);
      break;
    case SpecialForm::kExists:
      VELOX_USER_CHECK_EQ(inputs_.size(), 1, "EXISTS must have one input");
      VELOX_USER_CHECK(
          inputs_[0]->isSubquery(),
          "EXISTS input must be a subquery expression");
      break;
    case SpecialForm::kNullIf:
      VELOX_USER_CHECK_EQ(
          inputs_.size(), 3, "NULLIF must have exactly 3 inputs");
      break;
    case SpecialForm::kRowConstructor:
      VELOX_USER_CHECK(
          type_->isRow(), "ROW_CONSTRUCTOR must return a ROW: {}", type_);
      VELOX_USER_CHECK_EQ(
          inputs_.size(),
          type_->size(),
          "ROW_CONSTRUCTOR must have one input per field");
      for (size_t i = 0; i < inputs_.size(); ++i) {
        VELOX_USER_CHECK(
            inputs_[i]->type()->equivalent(*type_->childAt(i)),
            "ROW_CONSTRUCTOR input type must match its field type: {} vs {}",
            inputs_[i]->type(),
            type_->childAt(i));
      }
      break;
  }
}

CallExpr::CallExpr(
    velox::TypePtr type,
    std::string name,
    std::vector<ExprPtr> inputs)
    : Expr{ExprKind::kCall, std::move(type), std::move(inputs)},
      name_{std::move(name)} {
  VELOX_USER_CHECK(!name_.empty());
  VELOX_USER_CHECK(
      !SpecialFormName::tryToSpecialForm(
          boost::algorithm::to_upper_copy(name_)),
      "Function name cannot match special form name: {}",
      name_);
}

PythonCallExpr::PythonCallExpr(
    velox::TypePtr type,
    PythonFunctionPtr function,
    std::vector<ExprPtr> inputs)
    : Expr{ExprKind::kPythonCall, std::move(type), std::move(inputs)},
      function_{std::move(function)} {
  VELOX_CHECK_NOT_NULL(function_);
  VELOX_USER_CHECK(
      !function_->name.empty(), "Python function must have a name");
  VELOX_USER_CHECK(
      !function_->pickledFunction.empty(),
      "Python function must have code: {}",
      function_->name);
  VELOX_USER_CHECK(
      !function_->environmentUri.empty(),
      "Python function must have an environment: {}",
      function_->name);
  VELOX_USER_CHECK(
      !function_->pythonVersion.empty(),
      "Python function must have a Python version: {}",
      function_->name);
}

namespace {
const auto& windowTypeNames() {
  static const folly::F14FastMap<WindowExpr::WindowType, std::string_view>
      kNames = {
          {WindowExpr::WindowType::kRows, "ROWS"},
          {WindowExpr::WindowType::kRange, "RANGE"},
          {WindowExpr::WindowType::kGroups, "GROUPS"},
      };
  return kNames;
}
} // namespace

AXIOM_DEFINE_EMBEDDED_ENUM_NAME(WindowExpr, WindowType, windowTypeNames)

namespace {
const auto& boundTypeNames() {
  static const folly::F14FastMap<WindowExpr::BoundType, std::string_view>
      kNames = {
          {WindowExpr::BoundType::kCurrentRow, "CURRENT ROW"},
          {WindowExpr::BoundType::kPreceding, "PRECEDING"},
          {WindowExpr::BoundType::kFollowing, "FOLLOWING"},
          {WindowExpr::BoundType::kUnboundedPreceding, "UNBOUNDED PRECEDING"},
          {WindowExpr::BoundType::kUnboundedFollowing, "UNBOUNDED FOLLOWING"},
      };
  return kNames;
}
} // namespace

AXIOM_DEFINE_EMBEDDED_ENUM_NAME(WindowExpr, BoundType, boundTypeNames)

SubqueryExpr::SubqueryExpr(LogicalPlanNodePtr subquery)
    : Expr{ExprKind::kSubquery, subquery->outputType()->childAt(0), {}},
      subquery_{std::move(subquery)} {
  VELOX_USER_CHECK_LE(
      1,
      subquery_->outputType()->size(),
      "Subquery must produce at least one column");
  VELOX_USER_CHECK(
      !subquery_->is(NodeKind::kTableWrite), "Subquery cannot write a table");
}

} // namespace facebook::axiom::logical_plan

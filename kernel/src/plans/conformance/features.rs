//! Plan features a case exercises, so an executor can run only the cases it supports so far.

use std::collections::BTreeSet;

use strum::{EnumIter, IntoEnumIterator as _};

use crate::expressions::{
    BinaryExpressionOp, BinaryPredicateOp, Expression, JunctionPredicateOp, Predicate,
    UnaryExpressionOp, UnaryPredicateOp, VariadicExpressionOp,
};
use crate::plans::Plan;
use crate::plans::ir::nodes::{Agg, Operator};

/// One operator, aggregate function, expression, or predicate that a plan can contain.
///
/// A case requires every feature its plan contains (see [`Features::required_by`]). The struct
/// that a [`Project`](crate::plans::ir::nodes::Project) evaluates at its top level is part of the
/// operator, not a [`Feature::Struct`], and join keys and group-by keys need no
/// [`Feature::Column`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, EnumIter, strum::Display)]
pub enum Feature {
    // === Operators ===
    Values,
    Project,
    Filter,
    UnionAll,
    /// Semi and anti joins.
    SemiJoin,
    Aggregate,
    PrefixSum,
    ScanParquet,
    ScanJson,
    DynamicScan,
    RelationSource,
    WriteJson,
    WriteParquet,
    // === Aggregate functions ===
    Min,
    Max,
    Sum,
    Count,
    CountStar,
    FirstNonNull,
    MinNonNullBy,
    MaxNonNullBy,
    // === Expressions ===
    Literal,
    Column,
    Struct,
    StructPatch,
    Plus,
    Minus,
    Multiply,
    Divide,
    Coalesce,
    Array,
    CaseWhen,
    Cast,
    ParseJson,
    MapToStruct,
    ToJson,
    UriEncodeFileLocation,
    MapLen,
    OpaqueExpression,
    // === Predicates ===
    LessThan,
    GreaterThan,
    Equal,
    Distinct,
    In,
    MapHasKey,
    IsNull,
    HasUriScheme,
    Not,
    And,
    Or,
    MumblingBitmapContains,
    OpaquePredicate,
}

/// A set of [`Feature`]s, used both for what an executor supports and what a case requires.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Features(BTreeSet<Feature>);

impl Features {
    /// Every feature. The default, and the end state for a complete executor: new kernel features
    /// then reach the executor's tests as soon as they get cases.
    pub fn all() -> Self {
        Self(Feature::iter().collect())
    }

    /// No features. Add what the executor supports with [`Self::with`].
    pub fn none() -> Self {
        Self(BTreeSet::new())
    }

    /// The features nearly every case needs: literal inputs projected through column references
    /// and literals. The usual starting point for a new executor.
    pub fn minimal() -> Self {
        Self::none().with([
            Feature::Values,
            Feature::Project,
            Feature::Column,
            Feature::Literal,
        ])
    }

    /// Adds `features`.
    pub fn with(mut self, features: impl IntoIterator<Item = Feature>) -> Self {
        self.0.extend(features);
        self
    }

    /// Removes `features`, e.g. `Features::all().without([Feature::ParseJson])`.
    pub fn without(mut self, features: impl IntoIterator<Item = Feature>) -> Self {
        for feature in features {
            self.0.remove(&feature);
        }
        self
    }

    /// Whether `feature` is in the set.
    pub fn contains(&self, feature: Feature) -> bool {
        self.0.contains(&feature)
    }

    /// The features `plan` contains.
    pub fn required_by(plan: &Plan) -> Self {
        let mut found = BTreeSet::new();
        for node in &plan.nodes {
            operator(&node.op, &mut found);
        }
        Self(found)
    }

    /// The features in `required` that are not in this set, in [`Feature`] order.
    pub fn missing_from(&self, required: &Features) -> Vec<Feature> {
        required.0.difference(&self.0).copied().collect()
    }
}

impl Default for Features {
    fn default() -> Self {
        Self::all()
    }
}

impl FromIterator<Feature> for Features {
    fn from_iter<I: IntoIterator<Item = Feature>>(iter: I) -> Self {
        Self(iter.into_iter().collect())
    }
}

fn operator(op: &Operator, found: &mut BTreeSet<Feature>) {
    let feature = match op {
        Operator::Values(_) => Feature::Values,
        Operator::Project(project) => {
            match project.expr.as_ref() {
                Expression::Struct(fields, nullability) => {
                    fields.iter().for_each(|field| expression(field, found));
                    if let Some(nullability) = nullability {
                        expression(nullability, found);
                    }
                }
                other => expression(other, found),
            }
            Feature::Project
        }
        Operator::Filter(filter) => {
            predicate(&filter.predicate, found);
            Feature::Filter
        }
        Operator::UnionAll(_) => Feature::UnionAll,
        Operator::SemiJoin(_) => Feature::SemiJoin,
        Operator::Aggregate(aggregate) => {
            found.extend(aggregate.aggs.iter().map(|agg| match agg {
                Agg::Min(_) => Feature::Min,
                Agg::Max(_) => Feature::Max,
                Agg::Sum(_) => Feature::Sum,
                Agg::Count(_) => Feature::Count,
                Agg::CountStar => Feature::CountStar,
                Agg::FirstNonNull(_) => Feature::FirstNonNull,
                Agg::MinNonNullBy(_) => Feature::MinNonNullBy,
                Agg::MaxNonNullBy(_) => Feature::MaxNonNullBy,
            }));
            Feature::Aggregate
        }
        Operator::PrefixSum(_) => Feature::PrefixSum,
        Operator::ScanParquet(_) => Feature::ScanParquet,
        Operator::ScanJson(_) => Feature::ScanJson,
        Operator::DynamicScan(_) => Feature::DynamicScan,
        Operator::RelationSource(_) => Feature::RelationSource,
        Operator::WriteJson(_) => Feature::WriteJson,
        Operator::WriteParquet(_) => Feature::WriteParquet,
    };
    found.insert(feature);
}

fn expression(expr: &Expression, found: &mut BTreeSet<Feature>) {
    let feature = match expr {
        Expression::Literal(_) => Feature::Literal,
        Expression::Column(_) => Feature::Column,
        Expression::Predicate(pred) => return predicate(pred, found),
        Expression::Struct(fields, nullability) => {
            fields.iter().for_each(|field| expression(field, found));
            if let Some(nullability) = nullability {
                expression(nullability, found);
            }
            Feature::Struct
        }
        Expression::StructPatch(patch) => {
            let insertions = patch.field_patches.values().flat_map(|p| &p.insertions);
            patch
                .prepended_fields
                .iter()
                .chain(&patch.appended_fields)
                .chain(insertions)
                .for_each(|field| expression(field, found));
            Feature::StructPatch
        }
        Expression::Unary(unary) => {
            expression(&unary.expr, found);
            match unary.op {
                UnaryExpressionOp::ToJson { .. } => Feature::ToJson,
                UnaryExpressionOp::UriEncodeFileLocation => Feature::UriEncodeFileLocation,
                UnaryExpressionOp::MapLen => Feature::MapLen,
            }
        }
        Expression::Binary(binary) => {
            expression(&binary.left, found);
            expression(&binary.right, found);
            match binary.op {
                BinaryExpressionOp::Plus => Feature::Plus,
                BinaryExpressionOp::Minus => Feature::Minus,
                BinaryExpressionOp::Multiply => Feature::Multiply,
                BinaryExpressionOp::Divide => Feature::Divide,
            }
        }
        Expression::Variadic(variadic) => {
            variadic.exprs.iter().for_each(|e| expression(e, found));
            match variadic.op {
                VariadicExpressionOp::Coalesce => Feature::Coalesce,
                VariadicExpressionOp::Array => Feature::Array,
            }
        }
        Expression::CaseWhen(case_when) => {
            for (condition, result) in &case_when.branches {
                predicate(condition, found);
                expression(result, found);
            }
            expression(&case_when.else_expr, found);
            Feature::CaseWhen
        }
        Expression::Opaque(opaque) => {
            opaque.exprs.iter().for_each(|e| expression(e, found));
            Feature::OpaqueExpression
        }
        // Never evaluated by an executor.
        Expression::Unknown(_) => return,
        Expression::ParseJson(parse) => {
            expression(&parse.json_expr, found);
            Feature::ParseJson
        }
        Expression::MapToStruct(map_to_struct) => {
            expression(&map_to_struct.map_expr, found);
            Feature::MapToStruct
        }
        Expression::Cast(cast) => {
            expression(&cast.expr, found);
            Feature::Cast
        }
    };
    found.insert(feature);
}

fn predicate(pred: &Predicate, found: &mut BTreeSet<Feature>) {
    let feature = match pred {
        Predicate::BooleanExpression(expr) => return expression(expr, found),
        Predicate::Not(inner) => {
            predicate(inner, found);
            Feature::Not
        }
        Predicate::Unary(unary) => {
            expression(&unary.expr, found);
            match unary.op {
                UnaryPredicateOp::IsNull => Feature::IsNull,
                UnaryPredicateOp::HasUriScheme => Feature::HasUriScheme,
            }
        }
        Predicate::Binary(binary) => {
            expression(&binary.left, found);
            expression(&binary.right, found);
            match binary.op {
                BinaryPredicateOp::LessThan => Feature::LessThan,
                BinaryPredicateOp::GreaterThan => Feature::GreaterThan,
                BinaryPredicateOp::Equal => Feature::Equal,
                BinaryPredicateOp::Distinct => Feature::Distinct,
                BinaryPredicateOp::In => Feature::In,
                BinaryPredicateOp::MapHasKey => Feature::MapHasKey,
            }
        }
        Predicate::Junction(junction) => {
            junction.preds.iter().for_each(|p| predicate(p, found));
            match junction.op {
                JunctionPredicateOp::And => Feature::And,
                JunctionPredicateOp::Or => Feature::Or,
            }
        }
        Predicate::MumblingBitmapContains(_) => Feature::MumblingBitmapContains,
        Predicate::Opaque(opaque) => {
            opaque.exprs.iter().for_each(|e| expression(e, found));
            Feature::OpaquePredicate
        }
        // Never evaluated by an executor.
        Predicate::Unknown(_) => return,
    };
    found.insert(feature);
}

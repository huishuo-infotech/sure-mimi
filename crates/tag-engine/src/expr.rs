//! Microsecond in-process hot expression engine powered by embedded Rhai.
//!
//! Handles scaling, bit extraction, and derived metrics without crossing process boundaries
//! into the Python 3 business script pool.

use crate::TagEngineError;
use rhai::{Dynamic, Engine, Scope, AST};
use std::sync::Arc;
use suremimi_core_types::TagValue;

/// Pre-compiled Rhai AST ready for fast repeated evaluation.
#[derive(Clone, Debug)]
pub struct CompiledExpression {
    source: String,
    ast: AST,
}

impl CompiledExpression {
    pub fn source(&self) -> &str {
        &self.source
    }
}

/// Thread-safe embedded Rhai expression evaluator.
pub struct ExpressionEngine {
    engine: Engine,
}

impl ExpressionEngine {
    pub fn new() -> Self {
        let mut engine = Engine::new();
        // Guardrail limits so malformed user formulas can never stall a tag shard thread.
        engine.set_max_operations(4_096);
        engine.set_max_expr_depths(32, 32);
        engine.set_max_string_size(4_096);
        Self { engine }
    }

    pub fn compile(&self, expr: &str) -> Result<CompiledExpression, TagEngineError> {
        let ast = self
            .engine
            .compile_expression(expr)
            .map_err(|e| TagEngineError::ExpressionCompile {
                expr: expr.to_owned(),
                reason: e.to_string(),
            })?;
        Ok(CompiledExpression {
            source: expr.to_owned(),
            ast,
        })
    }

    /// Evaluate a compiled expression with named input tag values.
    pub fn eval(
        &self,
        compiled: &CompiledExpression,
        inputs: &[(&str, TagValue)],
    ) -> Result<TagValue, TagEngineError> {
        let mut scope = Scope::new();
        for (name, val) in inputs {
            scope.push_dynamic(*name, tag_value_to_dynamic(val));
        }

        let result: Dynamic = self
            .engine
            .eval_ast_with_scope(&mut scope, &compiled.ast)
            .map_err(|e| TagEngineError::ExpressionEval(e.to_string()))?;

        Ok(dynamic_to_tag_value(result))
    }
}

impl Default for ExpressionEngine {
    fn default() -> Self {
        Self::new()
    }
}

fn tag_value_to_dynamic(val: &TagValue) -> Dynamic {
    match val {
        TagValue::Null => Dynamic::UNIT,
        TagValue::Bool(b) => Dynamic::from(*b),
        TagValue::I32(v) => Dynamic::from(i64::from(*v)),
        TagValue::I64(v) => Dynamic::from(*v),
        TagValue::F32(v) => Dynamic::from(f64::from(*v)),
        TagValue::F64(v) => Dynamic::from(*v),
        TagValue::Str(s) => Dynamic::from(s.as_ref().to_owned()),
    }
}

fn dynamic_to_tag_value(d: Dynamic) -> TagValue {
    if d.is_unit() {
        TagValue::Null
    } else if let Some(b) = d.as_bool().ok() {
        TagValue::Bool(b)
    } else if let Some(i) = d.as_int().ok() {
        TagValue::I64(i)
    } else if let Some(f) = d.as_float().ok() {
        TagValue::F64(f)
    } else if let Ok(s) = d.into_string() {
        TagValue::Str(Arc::from(s))
    } else {
        TagValue::Null
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evaluates_industrial_scaling_and_bitmask() {
        let eng = ExpressionEngine::new();
        let power = eng.compile("(voltage * current) / 1000.0").unwrap();
        let res = eng
            .eval(
                &power,
                &[
                    ("voltage", TagValue::F64(380.0)),
                    ("current", TagValue::F64(125.0)),
                ],
            )
            .unwrap();
        assert_eq!(res, TagValue::F64(47.5));

        let alarm_bit = eng.compile("(status_word & 0x04) != 0").unwrap();
        let res2 = eng
            .eval(&alarm_bit, &[("status_word", TagValue::I32(0b0101))])
            .unwrap();
        assert_eq!(res2, TagValue::Bool(true));
    }
}

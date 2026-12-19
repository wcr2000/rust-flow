//! Run parameters (RF-119): checking the values a manual run is started
//! with, and the values a task sees.

use std::collections::BTreeMap;

use rustflow_core::Json;
use rustflow_dag::{ParamType, ParamValue, PipelineSpec};

/// A parameter value from JSON, if it has the declared type.
fn from_json(ty: ParamType, v: &Json) -> Option<ParamValue> {
    match (ty, v) {
        (ParamType::String, Json::String(s)) => Some(ParamValue::Str(s.clone())),
        (ParamType::Integer, Json::Number(_)) => v.as_i64().map(ParamValue::Int),
        (ParamType::Number, Json::Number(n)) => v
            .as_f64()
            .filter(|f| f.is_finite())
            .map(|_| ParamValue::Num(n.clone())),
        (ParamType::Boolean, Json::Bool(b)) => Some(ParamValue::Bool(*b)),
        _ => None,
    }
}

/// A parameter value from command-line text, if it fits the declared type.
fn from_text(ty: ParamType, s: &str) -> Option<ParamValue> {
    match ty {
        ParamType::String => Some(ParamValue::Str(s.to_owned())),
        ParamType::Integer => s.parse().ok().map(ParamValue::Int),
        ParamType::Number => match Json::parse(s) {
            Ok(j @ Json::Number(_)) => from_json(ty, &j),
            _ => None,
        },
        ParamType::Boolean => match s {
            "true" => Some(ParamValue::Bool(true)),
            "false" => Some(ParamValue::Bool(false)),
            _ => None,
        },
    }
}

fn to_json(v: &ParamValue) -> Json {
    match v {
        ParamValue::Str(s) => Json::String(s.clone()),
        ParamValue::Int(n) => Json::Number(n.to_string()),
        ParamValue::Num(s) => Json::Number(s.clone()),
        ParamValue::Bool(b) => Json::Bool(*b),
    }
}

/// Check given values against the declarations and return what to store
/// with the run: a JSON object of every parameter, sorted by name, or
/// `None` when every value equals its default (so a run started without
/// parameters and one started with the defaults are the same run).
fn finish(
    spec: &PipelineSpec,
    given: BTreeMap<String, ParamValue>,
) -> Result<Option<String>, String> {
    let mut all = BTreeMap::new();
    for (name, decl) in &spec.params {
        let v = given
            .get(name)
            .cloned()
            .unwrap_or_else(|| decl.default.clone());
        decl.check(&v)
            .map_err(|why| format!("parameter `{name}` {why}"))?;
        all.insert(name.clone(), v);
    }
    if spec
        .params
        .iter()
        .all(|(n, d)| all.get(n) == Some(&d.default))
    {
        return Ok(None);
    }
    let obj = Json::Object(all.iter().map(|(k, v)| (k.clone(), to_json(v))).collect());
    Ok(Some(obj.to_json()))
}

/// Check parameters given as a JSON object (API) and return what to store.
pub fn params_from_json(spec: &PipelineSpec, given: &Json) -> Result<Option<String>, String> {
    let Json::Object(members) = given else {
        return Err(format!(
            "params must be a JSON object, not {}",
            given.type_name()
        ));
    };
    let mut out = BTreeMap::new();
    for (name, v) in members {
        let decl = spec
            .params
            .get(name)
            .ok_or_else(|| format!("parameter `{name}` is not declared by the pipeline"))?;
        let value = from_json(decl.ty, v).ok_or_else(|| {
            format!(
                "parameter `{name}` must be {}, not {}",
                decl.ty.as_str(),
                v.type_name()
            )
        })?;
        out.insert(name.clone(), value);
    }
    finish(spec, out)
}

/// Check parameters given as `name=value` text (command line) and return
/// what to store. The text is read by the declared type.
pub fn params_from_text(
    spec: &PipelineSpec,
    given: &[(String, String)],
) -> Result<Option<String>, String> {
    let mut out = BTreeMap::new();
    for (name, text) in given {
        let decl = spec
            .params
            .get(name)
            .ok_or_else(|| format!("parameter `{name}` is not declared by the pipeline"))?;
        let value = from_text(decl.ty, text).ok_or_else(|| {
            format!(
                "parameter `{name}` must be {}, not {text:?}",
                decl.ty.as_str()
            )
        })?;
        if out.insert(name.clone(), value).is_some() {
            return Err(format!("parameter `{name}` is given more than once"));
        }
    }
    finish(spec, out)
}

/// The value of every declared parameter for a run started with `stored`
/// (the run's `params`): stored values over defaults.
pub fn effective_params(spec: &PipelineSpec, stored: Option<&str>) -> BTreeMap<String, ParamValue> {
    let parsed = stored.and_then(|s| Json::parse(s).ok());
    spec.params
        .iter()
        .map(|(name, decl)| {
            let v = parsed
                .as_ref()
                .and_then(|j| j.get(name))
                .and_then(|j| from_json(decl.ty, j))
                .unwrap_or_else(|| decl.default.clone());
            (name.clone(), v)
        })
        .collect()
}

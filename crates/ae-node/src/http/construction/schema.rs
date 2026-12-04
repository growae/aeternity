// Original aehttp request/response schemas and Jesse evaluation order, fa2a6d7.
// Copyright (c) Aeternity developers; Klarna AB and Jesse authors.
// ISC and Apache-2.0 notices are in the repository license files.
pub use super::super::json::{Body, Error};
use super::super::{json as body_json, model, response, transport};
use super::Operation;
use num_bigint::BigInt;
use num_traits::FromPrimitive;
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::LazyLock};
#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Endpoint {
    Transaction(Operation),
    PayingFor,
}
impl Endpoint {
    pub fn id(self) -> &'static str {
        match self {
            Self::Transaction(op) => op.id(),
            Self::PayingFor => "PostPayingFor",
        }
    }
    pub fn from_id(id: &str) -> Option<Self> {
        if id == "PostPayingFor" {
            Some(Self::PayingFor)
        } else {
            Operation::ALL
                .into_iter()
                .find(|op| op.id() == id)
                .map(Self::Transaction)
        }
    }
    pub fn path(self, v3: bool) -> &'static str {
        &catalog(v3).endpoints[self.id()].path
    }
    pub fn tags(self, v3: bool) -> &'static [String] {
        &catalog(v3).endpoints[self.id()].tags
    }
    pub fn request_name(self, v3: bool) -> &'static str {
        &catalog(v3).endpoints[self.id()].request_name
    }
}
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub body_bytes: usize,
    pub work_bytes: usize,
    pub checks: usize,
    pub depth: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            body_bytes: 5_000_000,
            work_bytes: 128 << 20,
            checks: 1_000_000,
            depth: 128,
        }
    }
}
#[derive(Debug)]
pub struct Parsed {
    pub input: Value,
    pub strings: bool,
}
struct Models {
    v2: Catalog,
    v3: Catalog,
}
pub(in crate::http) struct Catalog {
    endpoints: BTreeMap<String, Specification>,
    definitions: BTreeMap<String, Schema>,
}
struct Specification {
    path: String,
    tags: Vec<String>,
    request_name: String,
    request: Schema,
    responses: BTreeMap<u16, Schema>,
}
type Schema = Vec<Rule>;
enum Rule {
    Reference(String),
    Type(String),
    Properties(Vec<(String, Schema)>),
    Required(Vec<String>),
    Minimum(String),
    Maximum(String),
    MinItems(usize),
    MaxItems(usize),
    Items(Schema),
    Pattern(String),
    Enum(Vec<Value>),
    AllOf(Vec<Schema>),
    AnyOf(Vec<Schema>),
    OneOf(Vec<Schema>),
}
impl Models {
    fn parse(text: &str) -> Self {
        let value: Value = serde_json::from_str(text).expect("bundled construction schemas");
        Self {
            v2: Catalog::parse(&value["v2"]),
            v3: Catalog::parse(&value["v3"]),
        }
    }
}
fn string(value: &Value) -> String {
    value.as_str().expect("bundled schema string").to_owned()
}
fn array(value: &Value) -> &[Value] {
    value.as_array().expect("bundled schema array")
}
fn schema(value: &Value) -> Schema {
    array(value)
        .iter()
        .map(|rule| {
            let object = rule.as_object().expect("bundled schema rule");
            assert_eq!(object.len(), 1);
            let (key, value) = object.iter().next().expect("one schema rule");
            match key.as_str() {
                "reference" => Rule::Reference(string(value)),
                "type" => Rule::Type(string(value)),
                "properties" => Rule::Properties(
                    array(value)
                        .iter()
                        .map(|pair| (string(&pair[0]), schema(&pair[1])))
                        .collect(),
                ),
                "required" => Rule::Required(array(value).iter().map(string).collect()),
                "minimum" => Rule::Minimum(string(value)),
                "maximum" => Rule::Maximum(string(value)),
                "min_items" => Rule::MinItems(
                    usize::try_from(value.as_u64().expect("schema item count"))
                        .expect("schema item bound"),
                ),
                "max_items" => Rule::MaxItems(
                    usize::try_from(value.as_u64().expect("schema item count"))
                        .expect("schema item bound"),
                ),
                "items" => Rule::Items(schema(value)),
                "pattern" => Rule::Pattern(string(value)),
                "enum" => Rule::Enum(array(value).to_vec()),
                "all_of" => Rule::AllOf(array(value).iter().map(schema).collect()),
                "any_of" => Rule::AnyOf(array(value).iter().map(schema).collect()),
                "one_of" => Rule::OneOf(array(value).iter().map(schema).collect()),
                _ => panic!("unsupported bundled construction schema rule"),
            }
        })
        .collect()
}
impl Catalog {
    pub(in crate::http) fn path(&self, id: &str) -> &str {
        &self.endpoints[id].path
    }
    pub(in crate::http) fn tags(&self, id: &str) -> &[String] {
        &self.endpoints[id].tags
    }
    #[cfg(test)]
    pub(in crate::http) fn request_name(&self, id: &str) -> &str {
        &self.endpoints[id].request_name
    }
    pub(in crate::http) fn parse(value: &Value) -> Self {
        Self {
            definitions: value["definitions"]
                .as_object()
                .expect("schema definitions")
                .iter()
                .map(|(name, value)| (name.clone(), schema(value)))
                .collect(),
            endpoints: value["endpoints"]
                .as_object()
                .expect("schema endpoints")
                .iter()
                .map(|(name, value)| {
                    (
                        name.clone(),
                        Specification {
                            path: string(&value["path"]),
                            tags: array(&value["tags"]).iter().map(string).collect(),
                            request_name: string(&value["request_name"]),
                            request: schema(&value["request"]),
                            responses: value["responses"]
                                .as_object()
                                .expect("schema responses")
                                .iter()
                                .map(|(code, value)| {
                                    (code.parse().expect("response status"), schema(value))
                                })
                                .collect(),
                        },
                    )
                })
                .collect(),
        }
    }
}
fn catalog(v3: bool) -> &'static Catalog {
    static MODELS: LazyLock<Models> = LazyLock::new(|| Models::parse(include_str!("models.json")));
    if v3 { &MODELS.v3 } else { &MODELS.v2 }
}
// The body is decoded and validated before the v3 query, even when the query is
// malformed. Defaults in the nested schemas never add fields to the input.
pub fn request(
    endpoint: Endpoint,
    body: Body<'_>,
    v3: bool,
    query: &str,
    limits: Limits,
) -> Result<Parsed, Error> {
    request_from(catalog(v3), endpoint.id(), body, v3, query, limits)
}
fn key_block_catalog(v3: bool) -> &'static Catalog {
    static MODELS: LazyLock<Models> =
        LazyLock::new(|| Models::parse(include_str!("../key_block/models.json")));
    if v3 { &MODELS.v3 } else { &MODELS.v2 }
}
pub(in crate::http) fn key_block_request(
    body: Body<'_>,
    v3: bool,
    query: &str,
    limits: Limits,
) -> Result<Parsed, Error> {
    request_from(
        key_block_catalog(v3),
        "PostKeyBlock",
        body,
        // This operation declares no query parameters, including in v3.
        false,
        query,
        limits,
    )
}
pub(in crate::http) fn request_from(
    catalog: &Catalog,
    id: &str,
    body: Body<'_>,
    v3: bool,
    query: &str,
    limits: Limits,
) -> Result<Parsed, Error> {
    let input = body_json::parse(body, limits.body_bytes)?;
    let specification = &catalog.endpoints[id];
    let mut evaluator = Evaluator::new(catalog, limits);
    evaluator.input(&input, 0)?;
    evaluator.check(&specification.request, &input, &mut Vec::new(), 0)?;
    let strings = if v3 {
        transport::strings(query).map_err(|r| Error::Stream(r.status))?
    } else {
        false
    };
    Ok(Parsed { input, strings })
}
pub fn render(
    endpoint: Endpoint,
    code: u16,
    body: Value,
    v3: bool,
    strings: bool,
    limits: Limits,
) -> Result<Value, Error> {
    render_from(catalog(v3), endpoint.id(), code, body, strings, limits)
}
pub(in crate::http) fn key_block_response(
    code: u16,
    body: Value,
    v3: bool,
    limits: Limits,
) -> Result<Value, Error> {
    render_from(
        key_block_catalog(v3),
        "PostKeyBlock",
        code,
        body,
        false,
        limits,
    )
}
pub(in crate::http) fn render_from(
    catalog: &Catalog,
    id: &str,
    code: u16,
    mut body: Value,
    strings: bool,
    limits: Limits,
) -> Result<Value, Error> {
    let mut evaluator = Evaluator::new(catalog, limits);
    evaluator.input(&body, 0)?;
    if strings {
        response::integers_as_strings(&mut body);
    }
    if (500..600).contains(&code) {
        return Ok(body);
    }
    let schema = catalog.endpoints[id]
        .responses
        .get(&code)
        .ok_or(Error::Stream(500))?;
    match evaluator.check(schema, &body, &mut Vec::new(), 0) {
        Ok(()) => Ok(body),
        Err(Error::Capacity) => Err(Error::Capacity),
        Err(_) => Err(Error::Stream(500)),
    }
}
struct Evaluator<'a> {
    catalog: &'a Catalog,
    limits: Limits,
    remaining: usize,
    checks: usize,
}
impl<'a> Evaluator<'a> {
    fn invalid(&mut self, reason: &str, value: &Value, path: &[Value]) -> Error {
        // Charge each error echo, including failed alternatives, before cloning.
        // Otherwise repeated anyOf branches could evade the retained work bound.
        match self.input(value, 0) {
            Ok(()) => Error::Validation {
                parameter: "body",
                info: json!({"error":reason,"data":value,"path":path}),
            },
            Err(e) => e,
        }
    }

    fn new(catalog: &'a Catalog, limits: Limits) -> Self {
        Self {
            catalog,
            limits,
            remaining: limits.work_bytes,
            checks: limits.checks,
        }
    }
    fn charge(&mut self, n: usize) -> Result<(), Error> {
        self.remaining = self.remaining.checked_sub(n).ok_or(Error::Capacity)?;
        Ok(())
    }
    fn input(&mut self, value: &Value, depth: usize) -> Result<(), Error> {
        if depth > self.limits.depth.min(256) {
            return Err(Error::Capacity);
        }
        self.charge(128)?;
        let size = match value {
            Value::String(s) => s.len(),
            Value::Number(n) => {
                if n.as_str().len() > 4096 {
                    return Err(Error::Capacity);
                }
                n.as_str().len()
            }
            Value::Array(a) => {
                for v in a {
                    self.input(v, depth + 1)?;
                }
                0
            }
            Value::Object(m) => {
                for (k, v) in m {
                    self.charge(k.len().checked_mul(8).ok_or(Error::Capacity)?)?;
                    self.input(v, depth + 1)?;
                }
                0
            }
            _ => 0,
        };
        self.charge(size.checked_mul(8).ok_or(Error::Capacity)?)
    }
    fn check(
        &mut self,
        schema: &Schema,
        value: &Value,
        path: &mut Vec<Value>,
        depth: usize,
    ) -> Result<(), Error> {
        if depth > self.limits.depth.min(256) {
            return Err(Error::Capacity);
        }
        self.checks = self.checks.checked_sub(1).ok_or(Error::Capacity)?;
        self.charge(64)?;
        for rule in schema {
            match rule {
                Rule::Reference(name) => {
                    return self.check(&self.catalog.definitions[name], value, path, depth + 1);
                }
                Rule::Type(ty) => {
                    let valid = match ty.as_str() {
                        "object" => value.is_object(),
                        "array" => value.is_array(),
                        "string" => value.is_string(),
                        "integer" => value.as_number().is_some_and(|n| {
                            n.as_str().bytes().all(|c| c.is_ascii_digit() || c == b'-')
                        }),
                        "number" => value.is_number(),
                        "boolean" => value.is_boolean(),
                        "null" => value.is_null(),
                        _ => unreachable!("bundled type"),
                    };
                    if !valid {
                        return Err(self.invalid("wrong_type", value, path));
                    }
                }
                Rule::Properties(properties) => {
                    if let Some(m) = value.as_object() {
                        for (name, schema) in properties {
                            if let Some(v) = m.get(name) {
                                path.push(json!(name));
                                let result = self.check(schema, v, path, depth + 1);
                                path.pop();
                                result?;
                            }
                        }
                    }
                }
                Rule::Required(required) => {
                    if let Some(m) = value.as_object() {
                        for name in required {
                            if !m.contains_key(name) {
                                return Err(self.invalid(
                                    "missing_required_property",
                                    &json!(name),
                                    path,
                                ));
                            }
                        }
                    }
                }
                Rule::Minimum(bound) | Rule::Maximum(bound) => {
                    if let Some(n) = value.as_number() {
                        self.charge(n.as_str().len().checked_mul(4).ok_or(Error::Capacity)?)?;
                        let b = bound.parse::<BigInt>().expect("bundled integer bound");
                        // Jesse evaluates keywords in schema order. A float can
                        // reach a numeric bound before an integer type check.
                        // Compare its exact integral part without rounding the
                        // arbitrary-precision schema bound through f64.
                        let ordering = if let Ok(integer) = n.as_str().parse::<BigInt>() {
                            integer.cmp(&b)
                        } else {
                            let float = n
                                .as_f64()
                                .filter(|v| v.is_finite())
                                .ok_or(Error::Stream(500))?;
                            let integer = BigInt::from_f64(float).ok_or(Error::Stream(500))?;
                            integer.cmp(&b).then_with(|| {
                                float.fract().partial_cmp(&0.0).expect("finite JSON number")
                            })
                        };
                        if (matches!(rule, Rule::Minimum(_)) && ordering.is_lt())
                            || (matches!(rule, Rule::Maximum(_)) && ordering.is_gt())
                        {
                            return Err(self.invalid("not_in_range", value, path));
                        }
                    }
                }
                Rule::MinItems(min) => {
                    if value.as_array().is_some_and(|a| a.len() < *min) {
                        return Err(self.invalid("wrong_size", value, path));
                    }
                }
                Rule::MaxItems(max) => {
                    if value.as_array().is_some_and(|a| a.len() > *max) {
                        return Err(self.invalid("wrong_size", value, path));
                    }
                }
                Rule::Items(schema) => {
                    if let Some(a) = value.as_array() {
                        for (i, v) in a.iter().enumerate() {
                            path.push(json!(i));
                            let result = self.check(schema, v, path, depth + 1);
                            path.pop();
                            result?;
                        }
                    }
                }
                Rule::Pattern(pattern) => {
                    if let Some(s) = value.as_str() {
                        self.charge(s.len())?;
                        if !model::matches_pattern(pattern, s) {
                            return Err(self.invalid("no_match", value, path));
                        }
                    }
                }
                Rule::Enum(allowed) => {
                    if !allowed.contains(value) {
                        return Err(self.invalid("not_in_enum", value, path));
                    }
                }
                Rule::AllOf(schemas) => {
                    for schema in schemas {
                        match self.check(schema, value, path, depth + 1) {
                            Ok(()) => {}
                            Err(Error::Capacity) => return Err(Error::Capacity),
                            Err(_) => {
                                return Err(self.invalid("all_schemas_not_valid", value, path));
                            }
                        }
                    }
                }
                Rule::AnyOf(schemas) | Rule::OneOf(schemas) => {
                    let mut passed = 0;
                    for schema in schemas {
                        match self.check(schema, value, path, depth + 1) {
                            Ok(()) => passed += 1,
                            Err(Error::Capacity) => return Err(Error::Capacity),
                            Err(_) => {}
                        }
                        if (matches!(rule, Rule::AnyOf(_)) && passed > 0) || passed > 1 {
                            break;
                        }
                    }
                    let reason = match (rule, passed) {
                        (Rule::AnyOf(_), 0) => Some("any_schemas_not_valid"),
                        (Rule::OneOf(_), 0) => Some("not_one_schema_valid"),
                        (Rule::OneOf(_), n) if n > 1 => Some("more_than_one_schema_valid"),
                        _ => None,
                    };
                    if let Some(reason) = reason {
                        return Err(self.invalid(reason, value, path));
                    }
                }
            }
        }
        Ok(())
    }
}

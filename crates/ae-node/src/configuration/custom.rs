// Rust adaptation of Jesse draft 3/4/6 as used by aeu_env:check_config/2.
// Copyright 2012- Klarna AB; Copyright 2015- AUTHORS.
// Apache-2.0: LICENSE-APACHE-2.0. Modified: owned JSON, bounded evaluation,
// explicit resource/unsupported errors and redacted operator diagnostics.
// This is an operator-only evaluator; it never authorizes runtime settings.
use super::{Error, Format, MAX_DEPTH, budget, files, json, normalize_numbers, yaml};
use serde_json::{Map, Value};
use std::{collections::BTreeMap, path::Path, sync::OnceLock};

mod formats;
mod numeric;
mod patterns;

#[derive(Clone, Copy, PartialEq)]
enum Draft {
    Three,
    Four,
    Six,
}
#[derive(Debug)]
enum Failure {
    Rejected,
    Invalid,
    Crash,
    Limit(&'static str),
    Unsupported(&'static str),
}
type Result<T = ()> = std::result::Result<T, Failure>;

pub fn check_files(configuration: &Path, schema: &Path) -> std::result::Result<(), Error> {
    let format = files::format(configuration)?;
    let bytes = files::bytes(configuration)?;
    let value = match format {
        Format::Json => json(&bytes)?,
        Format::Yaml => yaml::parse(&bytes)?,
    };
    // Native custom schemas are JSON irrespective of the schema file suffix.
    let schema = json(&files::bytes(schema)?)?;
    validate(value, schema)
}

pub fn validate(mut value: Value, mut schema: Value) -> std::result::Result<(), Error> {
    budget(&value)?;
    budget(&schema)?;
    normalize_numbers(&mut value)?;
    normalize_numbers(&mut schema)?;
    let result = (|| {
        require(value.is_object() && schema.is_object())?;
        let draft = dialect(&schema, Draft::Three)?;
        Evaluator {
            root: &schema,
            default: draft,
            remaining: 2_000_000,
            patterns: BTreeMap::new(),
            pattern_bytes: 0,
            identifier: false,
        }
        .check(&value, &schema, 0, false)
    })();
    result.map_err(|error| match error {
        Failure::Limit(limit) => Error::Limit(limit),
        Failure::Unsupported(feature) => Error::Unsupported(feature),
        // Neither an instance value nor a schema key/reference is echoed.
        _ => Error::Schema {
            path: String::new(),
        },
    })
}

fn dialect(schema: &Value, default: Draft) -> Result<Draft> {
    match schema.get("$schema") {
        None => Ok(default),
        Some(v) => match v.as_str() {
            Some("http://json-schema.org/draft-03/schema#") => Ok(Draft::Three),
            Some("http://json-schema.org/draft-04/schema#") => Ok(Draft::Four),
            Some("http://json-schema.org/draft-06/schema#") => Ok(Draft::Six),
            _ => Err(Failure::Invalid),
        },
    }
}
fn require(condition: bool) -> Result {
    if condition {
        Ok(())
    } else {
        Err(Failure::Rejected)
    }
}
fn object(value: &Value) -> Result<&Map<String, Value>> {
    static EMPTY: OnceLock<Map<String, Value>> = OnceLock::new();
    match value {
        Value::Object(map) => Ok(map),
        Value::Array(values) if values.is_empty() => Ok(EMPTY.get_or_init(Map::new)),
        _ => Err(Failure::Crash),
    }
}

struct Evaluator<'a> {
    root: &'a Value,
    default: Draft,
    remaining: usize,
    patterns: BTreeMap<String, fancy_regex::Regex>,
    pattern_bytes: usize,
    identifier: bool,
}
impl Evaluator<'_> {
    fn charge(&mut self, amount: usize) -> Result {
        self.remaining = self
            .remaining
            .checked_sub(amount)
            .ok_or(Failure::Limit("schema work"))?;
        Ok(())
    }
    fn check(&mut self, value: &Value, schema: &Value, depth: usize, canonical: bool) -> Result {
        let previous = self.identifier;
        let tag = if dialect(schema, Draft::Three)? == Draft::Six {
            "$id"
        } else {
            "id"
        };
        if let Some(id) = schema.get(tag) {
            let id = patterns::native_text(id, &mut self.remaining)?;
            self.identifier |= !id.is_empty();
        }
        let result = self.check_inner(value, schema, depth, canonical);
        self.identifier = previous;
        result
    }
    fn check_inner(
        &mut self,
        value: &Value,
        schema: &Value,
        depth: usize,
        canonical: bool,
    ) -> Result {
        self.charge(1)?;
        if depth > MAX_DEPTH {
            return Err(Failure::Limit("schema evaluation depth"));
        }
        if let Some(yes) = schema.as_bool() {
            // Draft 6 callers canonicalize booleans into {} / {"not":{}};
            // an undeclared child still uses the document's default dialect.
            if canonical || self.default == Draft::Six {
                return require(yes || self.default == Draft::Three);
            }
            return Err(Failure::Crash);
        }
        if schema.is_array() {
            return Ok(());
        }
        let fields = schema.as_object().ok_or(Failure::Crash)?;
        let draft = dialect(schema, self.default)?;
        for (key, argument) in fields {
            self.charge(1)?;
            match key.as_str() {
                "$id" if draft == Draft::Four => return Err(Failure::Invalid),
                "id" if draft == Draft::Six => return Err(Failure::Invalid),
                "$ref" => return self.reference(value, argument, depth + 1),
                "type" => require(self.kind(value, argument, draft, depth + 1)?)?,
                "enum" => {
                    let options = argument.as_array().ok_or(Failure::Crash)?;
                    let mut found = false;
                    for option in options {
                        if self.equal(value, option)? {
                            found = true;
                            break;
                        }
                    }
                    require(found)?;
                }
                "const" if draft == Draft::Six => require(self.equal(value, argument)?)?,
                "disallow" if draft == Draft::Three => {
                    require(!self.kind(value, argument, draft, depth + 1)?)?
                }
                "extends" if draft == Draft::Three => self.extends(argument, depth + 1)?,
                "allOf" | "anyOf" | "oneOf" if draft != Draft::Three => {
                    let schemas = argument
                        .as_array()
                        .filter(|a| !a.is_empty())
                        .ok_or(Failure::Invalid)?;
                    let mut matches = 0;
                    for schema in schemas {
                        let valid = self.probe(value, schema, depth + 1, draft == Draft::Six)?;
                        if key == "allOf" && !valid {
                            return Err(Failure::Rejected);
                        }
                        matches += usize::from(valid);
                        if key == "anyOf" && valid {
                            break;
                        }
                        if key == "oneOf" && matches > 1 {
                            return Err(Failure::Rejected);
                        }
                    }
                    require(match key.as_str() {
                        "allOf" => true,
                        "anyOf" => matches > 0,
                        _ => matches == 1,
                    })?;
                }
                "not" if draft != Draft::Three => {
                    require(!self.probe(value, argument, depth + 1, draft == Draft::Six)?)?
                }
                "format" if draft != Draft::Three => {
                    if let Some(text) = value.as_str() {
                        self.format(text, argument)?;
                    }
                }
                "pattern" if value.is_string() => {
                    require(self.pattern(value.as_str().unwrap(), argument)?)?
                }
                "minLength" | "maxLength" if value.is_string() => {
                    let text = value.as_str().unwrap();
                    self.charge(text.len())?;
                    self.bound(
                        &Value::from(text.chars().count()),
                        argument,
                        key == "minLength",
                        false,
                    )?;
                }
                "minimum" | "maximum" if value.is_number() => {
                    let min = key == "minimum";
                    let exclusive = draft != Draft::Six
                        && schema.get(if min {
                            "exclusiveMinimum"
                        } else {
                            "exclusiveMaximum"
                        }) == Some(&Value::Bool(true));
                    self.bound(value, argument, min, exclusive)?;
                }
                "exclusiveMinimum" | "exclusiveMaximum"
                    if draft == Draft::Six && value.is_number() =>
                {
                    self.bound(value, argument, key == "exclusiveMinimum", true)?;
                }
                "multipleOf" if draft != Draft::Three && value.is_number() => {
                    match self.multiple(value, argument, true) {
                        Err(Failure::Crash) if draft == Draft::Six => return Err(Failure::Invalid),
                        result => result?,
                    }
                }
                "divisibleBy" if draft == Draft::Three && value.is_number() => {
                    self.multiple(value, argument, false)?
                }
                "minItems" | "maxItems" if value.is_array() => {
                    self.bound(
                        &Value::from(value.as_array().unwrap().len()),
                        argument,
                        key == "minItems",
                        false,
                    )?;
                }
                "uniqueItems" if value.is_array() => {
                    self.unique(value.as_array().unwrap(), argument)?
                }
                "items" if value.is_array() => self.items(
                    value.as_array().unwrap(),
                    schema,
                    argument,
                    depth + 1,
                    draft,
                )?,
                "contains" if draft == Draft::Six && value.is_array() => {
                    let mut found = false;
                    for v in value.as_array().unwrap() {
                        if self.probe(v, argument, depth + 1, true)? {
                            found = true;
                            break;
                        }
                    }
                    require(found)?;
                }
                // Jesse draft 6 treats examples as an instance array assertion.
                "examples" if draft == Draft::Six => require(value.is_array())?,
                "properties" if value.is_object() => {
                    for (name, spec) in object(argument)? {
                        self.charge(name.len() + 1)?;
                        if let Some(v) = value.get(name) {
                            self.check(v, spec, depth + 1, draft == Draft::Six)?;
                        } else if draft == Draft::Three
                            && spec.get("required") == Some(&Value::Bool(true))
                        {
                            return Err(Failure::Rejected);
                        }
                    }
                }
                "patternProperties" if value.is_object() => {
                    for (pattern, spec) in object(argument)? {
                        for (name, v) in value.as_object().unwrap() {
                            if self.matches(name, pattern)? {
                                self.check(v, spec, depth + 1, false)?;
                            }
                        }
                    }
                }
                "propertyNames" if draft == Draft::Six && value.is_object() => {
                    for name in value.as_object().unwrap().keys() {
                        self.charge(name.len())?;
                        self.check(&Value::String(name.clone()), argument, depth + 1, true)?;
                    }
                }
                "additionalProperties" if value.is_object() => {
                    self.additional(value, schema, argument, depth + 1)?
                }
                "required" if draft != Draft::Three && value.is_object() => {
                    let names = argument.as_array().ok_or(Failure::Invalid)?;
                    if names.is_empty() && draft == Draft::Four {
                        return Err(Failure::Invalid);
                    }
                    for name in names {
                        self.charge(1)?;
                        require(name.as_str().is_some_and(|n| value.get(n).is_some()))?;
                    }
                }
                "minProperties" | "maxProperties" if draft != Draft::Three && value.is_object() => {
                    if !numeric::integer(argument)
                        || numeric::compare(argument, &Value::from(0))?.is_lt()
                    {
                        return Err(Failure::Invalid);
                    }
                    self.bound(
                        &Value::from(value.as_object().unwrap().len()),
                        argument,
                        key == "minProperties",
                        false,
                    )?;
                }
                "dependencies" if value.is_object() => {
                    for (name, dependency) in object(argument)? {
                        self.charge(name.len() + 1)?;
                        if value.get(name).is_some() {
                            self.dependency(value, dependency, depth + 1, draft)?;
                        }
                    }
                }
                _ => (),
            }
        }
        Ok(())
    }
    fn probe(
        &mut self,
        value: &Value,
        schema: &Value,
        depth: usize,
        canonical: bool,
    ) -> Result<bool> {
        if !schema.is_object() && !(canonical && schema.is_boolean()) {
            return Ok(false);
        }
        match self.check(value, schema, depth, canonical) {
            Ok(()) => Ok(true),
            Err(Failure::Rejected | Failure::Invalid) => Ok(false),
            Err(error) => Err(error),
        }
    }
    fn kind(&mut self, value: &Value, kind: &Value, draft: Draft, depth: usize) -> Result<bool> {
        self.charge(1)?;
        if depth > MAX_DEPTH {
            return Err(Failure::Limit("schema type depth"));
        }
        if let Some(types) = kind.as_array() {
            if types.is_empty() && draft != Draft::Three {
                return Err(Failure::Invalid);
            }
            for t in types {
                let valid = if draft == Draft::Three && t.is_object() {
                    self.probe(value, t, depth + 1, false)?
                } else {
                    self.kind(value, t, draft, depth + 1)?
                };
                if valid {
                    return Ok(true);
                }
            }
            return Ok(false);
        }
        Ok(match kind.as_str() {
            Some("string") => value.is_string(),
            Some("number") => value.is_number(),
            Some("integer") => {
                numeric::integer(value)
                    || draft == Draft::Six && value.as_f64().is_some_and(|v| v.fract() == 0.0)
            }
            Some("object") => value.is_object(),
            Some("array") => value.is_array(),
            Some("boolean") => value.is_boolean(),
            Some("null") => value.is_null(),
            _ if draft == Draft::Three => true,
            _ => return Err(Failure::Invalid),
        })
    }
    fn extends(&mut self, schema: &Value, depth: usize) -> Result {
        self.charge(1)?;
        if depth > MAX_DEPTH {
            return Err(Failure::Limit("schema extends depth"));
        }
        // Original draft3 passes object schemas to a list-only clause.
        if schema.is_object() {
            return Err(Failure::Crash);
        }
        if let Some(schemas) = schema.as_array() {
            for schema in schemas {
                self.extends(schema, depth + 1)?;
            }
        }
        Ok(())
    }
    fn items(
        &mut self,
        values: &[Value],
        parent: &Value,
        spec: &Value,
        depth: usize,
        draft: Draft,
    ) -> Result {
        let canonical = draft == Draft::Six;
        if spec.is_object() || canonical && spec.is_boolean() {
            for value in values {
                self.check(value, spec, depth, canonical)?;
            }
        } else if let Some(items) = spec.as_array() {
            let extra = parent.get("additionalItems");
            if values.len() > items.len() {
                match extra {
                    // Native skips every tuple item in this branch, including
                    // the declared prefix. Do not silently tighten acceptance.
                    None | Some(Value::Bool(true)) => return Ok(()),
                    Some(Value::Bool(false)) => return Err(Failure::Rejected),
                    _ => (),
                }
            }
            for (index, value) in values.iter().enumerate() {
                let schema = items.get(index).or(extra).ok_or(Failure::Invalid)?;
                self.check(value, schema, depth, canonical)?;
            }
        } else {
            return Err(Failure::Invalid);
        }
        Ok(())
    }
    fn additional(&mut self, value: &Value, schema: &Value, spec: &Value, depth: usize) -> Result {
        if spec == &Value::Bool(true) {
            return Ok(());
        }
        let empty = Value::Null;
        let properties = schema.get("properties").unwrap_or(&empty);
        let patterns = schema.get("patternProperties").unwrap_or(&empty);
        for (name, v) in value.as_object().unwrap() {
            self.charge(name.len() + 1)?;
            if !properties.is_null() && object(properties)?.contains_key(name) {
                continue;
            }
            let mut covered = false;
            if !patterns.is_null() {
                for pattern in object(patterns)?.keys() {
                    if self.matches(name, pattern)? {
                        covered = true;
                        break;
                    }
                }
            }
            if !covered {
                if spec == &Value::Bool(false) {
                    return Err(Failure::Rejected);
                }
                self.check(v, spec, depth, false)?;
            }
        }
        Ok(())
    }
    fn dependency(&mut self, value: &Value, spec: &Value, depth: usize, draft: Draft) -> Result {
        if draft == Draft::Three && spec.is_string() {
            return require(value.get(spec.as_str().unwrap()).is_some());
        }
        if spec.is_object() || draft == Draft::Six && spec.is_boolean() {
            return self.check(value, spec, depth, draft == Draft::Six);
        }
        for name in spec.as_array().ok_or(Failure::Invalid)? {
            self.charge(1)?;
            let name = name.as_str().ok_or(Failure::Invalid)?;
            require(value.get(name).is_some())?;
        }
        Ok(())
    }
    fn reference(&mut self, value: &Value, spec: &Value, depth: usize) -> Result {
        let reference = patterns::native_text(spec, &mut self.remaining)?;
        self.charge(reference.len())?;
        let fragment = if reference.is_empty() {
            ""
        } else {
            reference
                .strip_prefix('#')
                .ok_or(Failure::Unsupported("external custom schema reference"))?
        };
        if self.identifier {
            return Err(Failure::Unsupported(
                "custom schema reference base identifier",
            ));
        }
        let mut schema = self.root;
        for token in fragment.split('/') {
            if token.is_empty() {
                continue;
            }
            let token = patterns::pointer_token(token)?;
            schema = match schema {
                Value::Object(map) => map.get(&token),
                Value::Array(array) => token.parse::<usize>().ok().and_then(|i| array.get(i)),
                _ => None,
            }
            .ok_or(Failure::Invalid)?;
        }
        self.check(value, schema, depth, false)
    }
}

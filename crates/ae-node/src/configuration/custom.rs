// Rust adaptation of Jesse draft 3/4/6 as used by aeu_env:check_config/2.
// Copyright 2012- Klarna AB; Copyright 2015- AUTHORS.
// Apache-2.0: LICENSE-APACHE-2.0. Modified: owned JSON, bounded evaluation,
// explicit resource/unsupported errors and redacted operator diagnostics.
// This is an operator-only evaluator; it never authorizes runtime settings.
use super::{Error, Format, MAX_DEPTH, budget, files, json, normalize_numbers, yaml};
use serde_json::{Map, Value};
use std::{collections::BTreeMap, path::Path, sync::OnceLock};

mod formats;
mod network;
mod numeric;
mod patterns;
#[cfg(test)]
mod resolver_tests;
mod resources;
mod uri;

#[derive(Clone, Copy, PartialEq)]
enum Draft {
    Three,
    Four,
    Six,
}
#[derive(Debug, Clone)]
enum Failure {
    Rejected,
    Invalid,
    Crash,
    Limit(&'static str),
    Unsupported(&'static str),
    NeedResource(String),
}
type Result<T = ()> = std::result::Result<T, Failure>;
pub use network::Settings as NetworkSettings;

pub fn schema_fetch_worker() -> std::process::ExitCode {
    network::serve()
}

pub fn check_files(configuration: &Path, schema: &Path) -> std::result::Result<(), Error> {
    check_files_inner(configuration, schema, None)
}
pub fn check_files_with_network(
    configuration: &Path,
    schema: &Path,
    settings: NetworkSettings,
) -> std::result::Result<(), Error> {
    check_files_inner(configuration, schema, Some(settings))
}
fn check_files_inner(
    configuration: &Path,
    schema: &Path,
    network: Option<NetworkSettings>,
) -> std::result::Result<(), Error> {
    let format = files::format(configuration)?;
    let bytes = files::bytes(configuration)?;
    let value = match format {
        Format::Json => json(&bytes)?,
        Format::Yaml => yaml::parse(&bytes)?,
    };
    // Native custom schemas are JSON irrespective of the schema file suffix.
    let schema = json(&files::bytes(schema)?)?;
    run(value, schema, true, network)
}

pub fn validate(value: Value, schema: Value) -> std::result::Result<(), Error> {
    run(value, schema, false, None)
}

fn run(
    mut value: Value,
    mut schema: Value,
    files: bool,
    network: Option<NetworkSettings>,
) -> std::result::Result<(), Error> {
    budget(&value)?;
    budget(&schema)?;
    normalize_numbers(&mut value)?;
    normalize_numbers(&mut schema)?;
    let result = (|| {
        require(value.is_object() && schema.is_object())?;
        let mut resources = resources::Resources::new(files)?;
        resources.network = network;
        let result = (|| {
            let mut remaining = 2_000_000;
            loop {
                let mut evaluator = Evaluator::new(&schema, &resources, remaining)?;
                let result = evaluator.check(&value, &schema, 0, false);
                remaining = evaluator.remaining;
                match result {
                    Err(Failure::NeedResource(key)) => resources.fetch(&key, &mut remaining)?,
                    result => break result,
                }
            }
        })();
        resources.finish()?;
        result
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

#[derive(Clone)]
struct State<'a> {
    root: &'a Value,
    current: &'a Value,
    default: Draft,
    id: Option<String>,
    id_binary: bool,
}

struct Evaluator<'a> {
    state: State<'a>,
    resources: &'a resources::Resources,
    resource_calls: usize,
    remaining: usize,
    patterns: BTreeMap<String, fancy_regex::Regex>,
    pattern_bytes: usize,
    #[cfg(test)]
    requests: Vec<String>,
}
impl<'a> Evaluator<'a> {
    fn new(
        schema: &'a Value,
        resources: &'a resources::Resources,
        remaining: usize,
    ) -> Result<Self> {
        Ok(Self {
            state: State {
                root: schema,
                current: schema,
                default: dialect(schema, Draft::Three)?,
                id: None,
                id_binary: false,
            },
            resources,
            resource_calls: 0,
            remaining,
            patterns: BTreeMap::new(),
            pattern_bytes: 0,
            #[cfg(test)]
            requests: Vec::new(),
        })
    }
    fn charge(&mut self, amount: usize) -> Result {
        self.remaining = self
            .remaining
            .checked_sub(amount)
            .ok_or(Failure::Limit("schema work"))?;
        Ok(())
    }
    fn set_schema(&mut self, schema: &'a Value) -> Result {
        // ID tag selection uses this schema's declaration, not the inherited
        // validation dialect. Restoring a parent combines its ID again.
        let tag = if schema.get("$schema").and_then(Value::as_str)
            == Some("http://json-schema.org/draft-06/schema#")
        {
            "$id"
        } else {
            "id"
        };
        if let Some(id) = schema.get(tag) {
            let id = patterns::native_text(id, &mut self.remaining)?;
            self.state.id = Some(uri::combine(
                self.state.id.as_deref(),
                &id,
                &mut self.remaining,
            )?);
            self.state.id_binary = false;
        }
        self.state.current = schema;
        Ok(())
    }
    fn snapshot(&mut self) -> Result<State<'a>> {
        self.charge(self.state.id.as_ref().map_or(1, |id| id.len() + 1))?;
        Ok(self.state.clone())
    }
    fn check(&mut self, value: &Value, schema: &'a Value, depth: usize, canonical: bool) -> Result {
        self.set_schema(schema)?;
        self.check_inner(value, schema, depth, canonical)
    }
    fn check_inner(
        &mut self,
        value: &Value,
        schema: &'a Value,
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
            if canonical || self.state.default == Draft::Six {
                return require(yes || self.state.default == Draft::Three);
            }
            return Err(Failure::Crash);
        }
        if schema.is_array() {
            return Ok(());
        }
        let fields = schema.as_object().ok_or(Failure::Crash)?;
        let draft = dialect(schema, self.state.default)?;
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
                    let saved = self.snapshot()?;
                    let result = self.probe(value, argument, depth + 1, draft == Draft::Six);
                    self.state = saved;
                    require(!result?)?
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
                        let saved = self.snapshot()?;
                        let result = self.probe(v, argument, depth + 1, true);
                        self.state = saved;
                        if result? {
                            found = true;
                            break;
                        }
                    }
                    require(found)?;
                }
                // Jesse draft 6 treats examples as an instance array assertion.
                "examples" if draft == Draft::Six => require(value.is_array())?,
                "properties" if value.is_object() => {
                    let parent = self.state.current;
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
                    self.set_schema(parent)?;
                }
                "patternProperties" if value.is_object() => {
                    let parent = self.state.current;
                    for (name, v) in value.as_object().unwrap() {
                        for (pattern, spec) in object(argument)? {
                            if self.matches(name, pattern)? {
                                self.check(v, spec, depth + 1, false)?;
                            }
                        }
                    }
                    self.set_schema(parent)?;
                }
                "propertyNames" if draft == Draft::Six && value.is_object() => {
                    let parent = self.state.current;
                    self.set_schema(argument)?;
                    for name in value.as_object().unwrap().keys() {
                        self.charge(name.len())?;
                        self.check_inner(&Value::String(name.clone()), argument, depth + 1, true)?;
                    }
                    self.set_schema(parent)?;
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
        schema: &'a Value,
        depth: usize,
        canonical: bool,
    ) -> Result<bool> {
        if !schema.is_object() && !(canonical && schema.is_boolean()) {
            return Ok(false);
        }
        let saved = self.snapshot()?;
        match self.check(value, schema, depth, canonical) {
            Ok(()) => {
                self.set_schema(saved.current)?;
                Ok(true)
            }
            Err(error) => {
                self.state = saved;
                match error {
                    Failure::Rejected | Failure::Invalid => Ok(false),
                    error => Err(error),
                }
            }
        }
    }
    fn kind(&mut self, value: &Value, kind: &'a Value, draft: Draft, depth: usize) -> Result<bool> {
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
                    let saved = self.snapshot()?;
                    let result = self.probe(value, t, depth + 1, false);
                    self.state = saved;
                    result?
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
        parent: &'a Value,
        spec: &'a Value,
        depth: usize,
        draft: Draft,
    ) -> Result {
        let canonical = draft == Draft::Six;
        let original = self.state.current;
        if spec.is_object() || canonical && spec.is_boolean() {
            self.set_schema(spec)?;
            for value in values {
                self.check_inner(value, spec, depth, canonical)?;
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
        self.set_schema(original)
    }
    fn additional(
        &mut self,
        value: &Value,
        schema: &'a Value,
        spec: &'a Value,
        depth: usize,
    ) -> Result {
        if spec == &Value::Bool(true) {
            return Ok(());
        }
        let empty = Value::Null;
        let properties = schema.get("properties").unwrap_or(&empty);
        let patterns = schema.get("patternProperties").unwrap_or(&empty);
        let parent = self.state.current;
        let mut checked = false;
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
                checked = true;
            }
        }
        if checked {
            self.set_schema(parent)?;
        }
        Ok(())
    }
    fn dependency(&mut self, value: &Value, spec: &'a Value, depth: usize, draft: Draft) -> Result {
        if draft == Draft::Three && spec.is_string() {
            return require(value.get(spec.as_str().unwrap()).is_some());
        }
        if spec.is_object() || draft == Draft::Six && spec.is_boolean() {
            let parent = self.state.current;
            self.check(value, spec, depth, draft == Draft::Six)?;
            return self.set_schema(parent);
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
        let reference = uri::combine(self.state.id.as_deref(), &reference, &mut self.remaining)?;
        let mut parts = reference.split('#');
        let base = parts.next().unwrap();
        let fragment = parts.collect::<String>();
        let local = self.state.id.as_ref().map_or(base.is_empty(), |id| {
            // Native compares a byte list to the Unicode character-list ID.
            !self.state.id_binary && base.is_ascii() && id == base
        });
        let saved = self.snapshot()?;
        let result = (|| {
            if !local {
                #[cfg(test)]
                self.requests.push(base.to_owned());
                let index = self.resource_calls;
                self.resource_calls += 1;
                let remote = self.resources.lookup(base, index)?;
                self.state.root = remote;
                self.state.default = dialect(remote, self.state.default)?;
                self.state.id = Some(base.into());
                self.state.id_binary = true;
            }
            let mut schema = self.state.root;
            self.set_schema(schema)?;
            let mut tokens = fragment.split('/');
            while let Some(token) = tokens.next() {
                if token.is_empty() {
                    continue;
                }
                let token = patterns::pointer_token(token)?;
                schema = schema.get(&token).ok_or(Failure::Invalid)?;
                // Arrays consume indices before installing the selected schema.
                // Empty tokens are ignored only by the object traversal.
                while let Some(array) = schema.as_array() {
                    let Some(index) = tokens.next() else { break };
                    let index = patterns::pointer_token(index)?;
                    let index = uri::index(&index).ok_or(Failure::Invalid)?;
                    schema = array.get(index).ok_or(Failure::Invalid)?;
                }
                self.set_schema(schema)?;
            }
            // get_current_schema puts $ref first, unlike direct validation of
            // the original schema map. Referred schemas therefore ignore all
            // siblings, including an otherwise invalid ID keyword.
            if let Some(reference) = schema.get("$ref") {
                self.charge(1)?;
                if depth > MAX_DEPTH {
                    return Err(Failure::Limit("schema evaluation depth"));
                }
                self.reference(value, reference, depth + 1)
            } else {
                self.check_inner(value, schema, depth, false)
            }
        })();
        self.state = saved;
        result
    }
}

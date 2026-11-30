// Bounded per-check schema document storage. Jesse source/ID cache behavior:
// Copyright 2012- Klarna AB, 2015- AUTHORS; Apache-2.0.
use super::{Failure, Result, network, uri};
use crate::configuration::{MAX_BYTES, MAX_NODES, budget, files, json};
use serde_json::{Map, Value};
use std::{cell::RefCell, collections::BTreeMap, path::Path};

type Observation = (String, Result<String>);

struct Document {
    id: String,
    schema: Value,
}

pub(super) struct Resources {
    files: bool,
    cwd: String,
    documents: BTreeMap<String, Document>,
    failures: BTreeMap<String, Failure>,
    bytes: usize,
    nodes: usize,
    attempts: usize,
    observations: RefCell<Vec<Observation>>,
    pub(super) network: Option<network::Settings>,
    network_session: Option<network::Session>,
    #[cfg(test)]
    pub fixed: Option<Map<String, Value>>,
}

impl Resources {
    pub(super) fn new(files: bool) -> Result<Self> {
        let cwd = if files {
            std::env::current_dir()
                .map_err(|_| Failure::Invalid)?
                .into_os_string()
                .into_string()
                .map_err(|_| Failure::Unsupported("non-UTF8 schema directory"))?
        } else {
            String::new()
        };
        Ok(Self {
            files,
            cwd,
            documents: BTreeMap::new(),
            failures: BTreeMap::new(),
            bytes: 0,
            nodes: 0,
            attempts: 0,
            observations: RefCell::new(Vec::new()),
            network: None,
            network_session: None,
            #[cfg(test)]
            fixed: None,
        })
    }

    pub(super) fn lookup(&self, key: &str, index: usize) -> Result<&Value> {
        #[cfg(test)]
        if let Some(fixed) = &self.fixed {
            return fixed
                .get(key)
                .filter(|v| v.is_object())
                .ok_or(Failure::Invalid);
        }
        if !self.files {
            return Err(Failure::Unsupported("external custom schema reference"));
        }
        if index >= 1024 {
            return Err(Failure::Limit("schema reference observations"));
        }
        // A new document can introduce an alias that an earlier lookup did
        // not find. Replaying that lookup against the *new* cache would change
        // oneOf/not branch decisions. Preserve its original observed result.
        let previous = self.observations.borrow().get(index).cloned();
        let source = if let Some((original, result)) = previous {
            if original != key {
                return Err(Failure::Unsupported("schema replay divergence"));
            }
            result?
        } else {
            if index != self.observations.borrow().len() {
                return Err(Failure::Unsupported("schema replay divergence"));
            }
            let result = self.lookup_source(key);
            if !matches!(result, Err(Failure::NeedResource(_))) {
                self.observations
                    .borrow_mut()
                    .push((key.into(), result.clone()));
            }
            result?
        };
        self.documents
            .get(&source)
            .map(|d| &d.schema)
            .ok_or(Failure::Unsupported("schema replay divergence"))
    }

    fn lookup_source(&self, key: &str) -> Result<String> {
        let mut ids = self.documents.iter().filter(|(_, doc)| doc.id == key);
        if let Some((source, _)) = ids.next() {
            return if ids.next().is_none() {
                Ok(source.clone())
            } else {
                Err(Failure::Invalid)
            };
        }
        let source = uri::canonical(key, key, &self.cwd).map_err(|e| match e {
            Failure::Crash => Failure::Invalid,
            other => other,
        })?;
        if self.documents.contains_key(&source) {
            return Ok(source);
        }
        if let Some(error) = self.failures.get(key) {
            return Err(error.clone());
        }
        Err(Failure::NeedResource(key.into()))
    }

    pub(super) fn fetch(&mut self, key: &str, work: &mut usize) -> Result {
        // Evaluation suspends before I/O. Restarting from the immutable root
        // uses this cache and the remaining shared work allowance. HTTP runs
        // in an owned fetch process; file reads stay in the checking process.
        self.attempts += 1;
        if self.attempts > 64 {
            return Err(Failure::Limit("schema documents"));
        }
        match self.read(key, work) {
            Ok(()) => Ok(()),
            Err(Failure::Invalid | Failure::Crash) => {
                self.failures.insert(key.into(), Failure::Invalid);
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    fn read(&mut self, key: &str, work: &mut usize) -> Result {
        let source = uri::canonical(key, key, &self.cwd)?;
        let bytes = if key.starts_with("http://") || key.starts_with("https://") {
            if self.network.is_none() {
                self.network = Some(network::Settings::installed()?);
            }
            if self.network_session.is_none() {
                self.network_session = Some(network::Session::new(self.network.as_ref().unwrap())?);
            }
            self.network_session
                .as_mut()
                .unwrap()
                .fetch(&source, MAX_BYTES - self.bytes)?
        } else if key.starts_with("file://") {
            let path = source.strip_prefix("file://").ok_or(Failure::Invalid)?;
            files::bytes(Path::new(path)).map_err(file_error)?
        } else {
            return Err(Failure::Invalid);
        };
        self.bytes = self
            .bytes
            .checked_add(bytes.len())
            .filter(|n| *n <= MAX_BYTES)
            .ok_or(Failure::Limit("schema document bytes"))?;
        // The pinned JSX decoder returns maps even with return_maps=false.
        // Duplicate object keys therefore use their last value.
        let mut schema =
            json(bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes)).map_err(file_error)?;
        let (nodes, _, _) = budget(&schema).map_err(file_error)?;
        self.nodes = self
            .nodes
            .checked_add(nodes)
            .filter(|n| *n <= MAX_NODES)
            .ok_or(Failure::Limit("schema document nodes"))?;
        let map: &mut Map<String, Value> = schema.as_object_mut().ok_or(Failure::Invalid)?;
        let tag = if map.get("$schema").and_then(Value::as_str)
            == Some("http://json-schema.org/draft-06/schema#")
        {
            "$id"
        } else {
            "id"
        };
        let id = match map.get(tag) {
            None => source.clone(),
            // Database ID extraction requires a binary, unlike state ID terms.
            Some(Value::String(id)) => {
                if id.len() > uri::MAX_URI {
                    return Err(Failure::Limit("schema identifier bytes"));
                }
                // Native binary_to_list precedes combine_id at this boundary.
                let id: String = id.bytes().map(char::from).collect();
                uri::combine(Some(&source), &id, work)?
            }
            _ => return Err(Failure::Invalid),
        };
        map.insert(tag.into(), Value::String(id.clone()));
        self.documents.insert(source, Document { id, schema });
        Ok(())
    }

    pub(super) fn finish(&mut self) -> Result<()> {
        if let Some(session) = self.network_session.take() {
            session.finish()?;
        }
        Ok(())
    }
}

fn file_error(error: crate::configuration::Error) -> Failure {
    match error {
        crate::configuration::Error::Limit(limit) => Failure::Limit(limit),
        _ => Failure::Invalid,
    }
}

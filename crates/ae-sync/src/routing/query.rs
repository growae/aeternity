use super::{BTreeSet, Entry, Error, Limits, Part, rules, standard_atoms};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Enabled,
    Disabled,
    Any,
}
impl Status {
    pub(super) fn enabled(self) -> Option<bool> {
        match self {
            Self::Enabled => Some(true),
            Self::Disabled => Some(false),
            Self::Any => None,
        }
    }
}

pub(crate) struct Context {
    atoms: BTreeSet<String>,
    limits: Limits,
}
pub(crate) struct Command(rules::Compiled);
impl Command {
    pub(crate) fn matches(&self, entry: &Entry) -> bool {
        self.0.matches(entry)
    }
    pub(crate) fn datapoints(&self) -> Option<&[Part]> {
        self.0.datapoints.as_deref()
    }
    pub(crate) fn into_datapoints(self) -> Option<Vec<Part>> {
        self.0.datapoints
    }
}
impl Context {
    pub(crate) fn new(mut atoms: BTreeSet<String>, limits: Limits) -> Result<Self, Error> {
        limits.validate()?;
        atoms.extend(standard_atoms());
        check_atoms(&atoms, limits)?;
        // Retain validated contents, not spare capacity supplied by the caller.
        let atoms = atoms.iter().map(|atom| atom.as_str().to_owned()).collect();
        Ok(Self { atoms, limits })
    }
    #[cfg(test)]
    pub(crate) fn atom_capacities(&self) -> impl Iterator<Item = (&str, usize)> {
        self.atoms
            .iter()
            .map(|atom| (atom.as_str(), atom.capacity()))
    }
    pub(crate) fn compile(&mut self, bytes: &[u8], status: Status) -> Result<Command, Error> {
        // Keep failed commands bounded even though native name parsing interns
        // atoms. Successful commands take effect before their catalog lookup.
        let mut atoms = self.atoms.clone();
        let compiled = rules::compile(bytes, &mut atoms, self.limits, status)?;
        if let Some(points) = &compiled.datapoints {
            if points.len() > self.limits.parts {
                return Err(Error::Limit);
            }
            let mut bytes = 32usize;
            for point in points {
                bytes = bytes
                    .checked_add(part_bytes(point, self.limits)?)
                    .ok_or(Error::Limit)?;
                if bytes > self.limits.bytes {
                    return Err(Error::Limit);
                }
            }
        }
        check_atoms(&atoms, self.limits)?;
        self.atoms = atoms;
        Ok(Command(compiled))
    }
}
fn check_atoms(atoms: &BTreeSet<String>, limits: Limits) -> Result<(), Error> {
    if atoms.len() > limits.atoms {
        return Err(Error::Limit);
    }
    let mut bytes = 32usize;
    for atom in atoms {
        if atom.chars().count() > 255 {
            return Err(Error::Limit);
        }
        bytes = bytes
            .checked_add(32)
            .and_then(|n| n.checked_add(atom.len()))
            .ok_or(Error::Limit)?;
        if bytes > limits.bytes {
            return Err(Error::Limit);
        }
    }
    Ok(())
}
pub(crate) fn part_bytes(part: &Part, limits: Limits) -> Result<usize, Error> {
    part.measure(0, &mut 0, limits.bytes, limits.text as u64 * 8, limits.text)
        .ok_or(Error::Limit)
}
pub(crate) fn entry_bytes(entry: &Entry, limits: Limits) -> Result<usize, Error> {
    limits.name(&entry.name)?;
    if entry.kind.chars().count() > 255 {
        return Err(Error::Limit);
    }
    let mut bytes = 96usize.checked_add(entry.kind.len()).ok_or(Error::Limit)?;
    for part in &entry.name {
        bytes = bytes
            .checked_add(part_bytes(part, limits)?)
            .ok_or(Error::Limit)?;
    }
    if bytes > limits.bytes {
        return Err(Error::Limit);
    }
    Ok(bytes)
}

use pmkt_engine::health::{Flags, Integrity};
use pyo3::prelude::*;
use serde_json::Value;

pub(crate) fn flags(values: &Flags) -> Vec<&'static str> {
    values.iter().map(|flag| flag.as_str()).collect()
}

pub(crate) fn parse_flags(values: Vec<String>) -> Flags {
    values
        .into_iter()
        .filter_map(|value| serde_json::from_value(Value::String(value)).ok())
        .collect()
}

#[pyfunction]
pub fn book_integrity(initialized: bool, quality_flags: Vec<String>) -> bool {
    let count = quality_flags.len();
    let flags = parse_flags(quality_flags);
    flags.len() == count && Integrity::from_observation(initialized, &flags) == Integrity::Intact
}

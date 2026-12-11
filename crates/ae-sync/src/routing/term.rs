use super::Part;
use std::cmp::Ordering;

impl Part {
    fn rank(&self) -> u8 {
        match self {
            Self::Integer(_) => 0,
            Self::Atom(_) => 1,
            Self::Tuple(_) => 2,
            Self::List(_) => 3,
            Self::Binary(_) => 4,
        }
    }
    /// Bound recursive terms before cloning, sorting or retaining them.
    pub(crate) fn measure(
        &self,
        depth: usize,
        nodes: &mut usize,
        bytes: usize,
        integer_bits: u64,
        sequence: usize,
    ) -> Option<usize> {
        *nodes = nodes.checked_add(1)?;
        if depth > 32 || *nodes > bytes / 32 {
            return None;
        }
        let extra = match self {
            Self::Integer(n) if n.bits() <= integer_bits => n.to_signed_bytes_le().len(),
            Self::Integer(_) => return None,
            Self::Atom(s) if s.chars().count() <= 255 => s.len(),
            Self::Atom(_) => return None,
            Self::Binary(s) if s.len() <= sequence => s.len(),
            Self::Binary(_) => return None,
            Self::List(v) | Self::Tuple(v) => {
                if v.len() > sequence {
                    return None;
                }
                v.iter().try_fold(0usize, |sum, item| {
                    let total = sum.checked_add(item.measure(
                        depth + 1,
                        nodes,
                        bytes,
                        integer_bits,
                        sequence,
                    )?)?;
                    (total <= bytes).then_some(total)
                })?
            }
        };
        let total = 32usize.checked_add(extra)?;
        (total <= bytes).then_some(total)
    }
}
impl Ord for Part {
    fn cmp(&self, other: &Self) -> Ordering {
        self.rank()
            .cmp(&other.rank())
            .then_with(|| match (self, other) {
                (Self::Integer(a), Self::Integer(b)) => a.cmp(b),
                (Self::Atom(a), Self::Atom(b)) => a.cmp(b),
                // Erlang compares tuple arity before its elements.
                (Self::Tuple(a), Self::Tuple(b)) => a.len().cmp(&b.len()).then_with(|| a.cmp(b)),
                (Self::List(a), Self::List(b)) => a.cmp(b),
                (Self::Binary(a), Self::Binary(b)) => a.cmp(b),
                _ => unreachable!("distinct term ranks"),
            })
    }
}
impl PartialOrd for Part {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observe::report;
    use serde_json::Value as Json;
    fn decode(v: &Json) -> Part {
        if let Some(s) = v["atom"].as_str() {
            Part::atom(s)
        } else if let Some(s) = v["integer"].as_str() {
            Part::Integer(s.parse().unwrap())
        } else if let Some(s) = v["binary"].as_str() {
            Part::Binary(hex::decode(s).unwrap())
        } else if let Some(v) = v["tuple"].as_array() {
            Part::Tuple(v.iter().map(decode).collect())
        } else {
            Part::List(v["list"].as_array().unwrap().iter().map(decode).collect())
        }
    }
    fn fixture() -> Json {
        serde_json::from_str(include_str!(
            "../../tests/fixtures/erlang_runtime_metrics_registry.json"
        ))
        .unwrap()
    }
    #[test]
    fn nested_metric_keys_follow_native_term_order_and_iolist_rules() {
        let native = fixture();
        let terms = &native["terms"];
        let mut values: Vec<_> = terms["input"]
            .as_array()
            .unwrap()
            .iter()
            .map(decode)
            .collect();
        assert_eq!(values.len(), 19);
        values.sort();
        assert_eq!(
            values,
            terms["sorted"]
                .as_array()
                .unwrap()
                .iter()
                .map(decode)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            report::Options::default().event(
                crate::routing::Key {
                    name: vec![Part::atom("metric")],
                    datapoint: Part::Tuple(vec![Part::atom("updates"), Part::Integer(1.into())])
                },
                report::Value::Integer(1.into()),
                report::Extra::Undefined,
                Default::default()
            ),
            Err(report::Error::InvalidName)
        );
        for row in terms["iolists"].as_array().unwrap() {
            let event = report::Options::default()
                .event(
                    crate::routing::Key {
                        name: vec![decode(&row["input"])],
                        datapoint: Part::atom("value"),
                    },
                    report::Value::Integer(1.into()),
                    report::Extra::Undefined,
                    Default::default(),
                )
                .unwrap();
            let result = event.line(Default::default());
            if row["result"]["atom"] == "invalid_iolist" {
                assert_eq!(result, Err(report::Error::InvalidIolist));
            } else {
                let mut expected = hex::decode(row["result"]["binary"].as_str().unwrap()).unwrap();
                expected.extend_from_slice(b".value:1|g");
                assert_eq!(result, Ok(expected));
            }
        }
    }
    #[test]
    fn recursive_term_limits_apply_before_routing_and_report_retention() {
        let mut deep = Part::atom("x");
        for _ in 0..33 {
            deep = Part::List(vec![deep]);
        }
        assert_eq!(
            crate::routing::Limits::default().name(std::slice::from_ref(&deep)),
            Err(crate::routing::Error::Limit)
        );
        assert_eq!(
            report::Options::default().event(
                crate::routing::Key {
                    name: vec![Part::atom("metric")],
                    datapoint: deep
                },
                report::Value::Integer(1.into()),
                report::Extra::Undefined,
                Default::default()
            ),
            Err(report::Error::Limit)
        );
        let wide = Part::Tuple(vec![Part::atom("x"); 2048]);
        assert_eq!(
            report::Options::default().event(
                crate::routing::Key {
                    name: vec![Part::atom("metric")],
                    datapoint: wide
                },
                report::Value::Integer(1.into()),
                report::Extra::Undefined,
                Default::default()
            ),
            Err(report::Error::Limit)
        );
        assert_eq!(
            Part::text("ab"),
            Part::List(vec![Part::Integer(97.into()), Part::Integer(98.into())])
        );
    }
}

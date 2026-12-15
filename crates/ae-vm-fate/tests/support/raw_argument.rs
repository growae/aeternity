use ae_vm_fate::diagnostic::Term;
use serde_json::Value as Json;
use std::borrow::Cow;

pub fn raw(j: &Json, reverse: bool) -> Term<'static> {
    let p = &j[1];
    let items = || {
        p.as_array()
            .unwrap()
            .iter()
            .map(|v| raw(v, reverse))
            .collect()
    };
    match j[0].as_str().unwrap() {
        "i" => Term::Integer(Cow::Owned(p.as_str().unwrap().parse().unwrap())),
        "a" => Term::Atom(Cow::Owned(p.as_str().unwrap().into())),
        "b" => Term::Binary(Cow::Owned(hex::decode(p.as_str().unwrap()).unwrap())),
        "t" => Term::Tuple(items()),
        "l" => Term::List(items()),
        "m" => {
            let mut pairs: Vec<_> = p
                .as_array()
                .unwrap()
                .iter()
                .map(|pair| (raw(&pair[0], reverse), raw(&pair[1], reverse)))
                .collect();
            if reverse {
                pairs.reverse();
            }
            Term::Map(pairs)
        }
        _ => panic!("unexpected native term"),
    }
}

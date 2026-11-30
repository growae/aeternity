// Rust adaptation of ecli_expand.erl (2019 Sean Hinde).
// Modified for a fixed tree, bounded tokens and recoverable syntax failures.
// Apache-2.0: repository LICENSE-APACHE-2.0.
use super::{token::Token, *};
fn yes(extra: impl Into<String>, menu: String) -> Completion {
    Completion {
        found: true,
        extra: extra.into(),
        menu,
    }
}
fn no() -> Completion {
    Completion {
        found: false,
        extra: String::new(),
        menu: String::new(),
    }
}
pub fn complete(line: &str) -> Result<Completion, Error> {
    if line.is_empty() {
        return Ok(Completion {
            menu: menu(&menu::ROOT.iter().collect::<Vec<_>>()),
            ..no()
        });
    }
    let Some(tokens) = token::tokens(line)? else {
        return Ok(no());
    };
    expand(&tokens, menu::ROOT.iter().collect(), Vec::new())
}
fn expand(
    tokens: &[Token<'_>],
    tree: Vec<&'static Node>,
    mut acc: Vec<Selected>,
) -> Result<Completion, Error> {
    if tokens.is_empty() {
        return Ok(yes("", menu(&tree)));
    }
    if tokens.len() == 1 {
        return match tokens[0] {
            Token::Word(word) => {
                if tree.is_empty() {
                    Ok(no())
                } else if acc.last().is_some_and(|s| s.node.leaf) {
                    Ok(yes(" ", String::new()))
                } else {
                    Ok(prefix(word, &tree, None))
                }
            }
            Token::Space => Ok(after_space(&tree, &acc)),
            Token::Partial(_) => Ok(no()),
            Token::Quoted(_) => Err(Error::UnsupportedSyntax),
        };
    }
    match tokens[0] {
        Token::Space => expand(&tokens[1..], tree, acc),
        Token::Word(word) if acc.is_empty() || !acc.last().unwrap().node.leaf => {
            let Some(node) = tree.iter().copied().find(|n| n.name == word) else {
                return Ok(no());
            };
            if !node.leaf {
                acc.push(Selected { node, value: None });
                expand(&tokens[1..], children(node), acc)
            } else if acc.is_empty() {
                acc.push(Selected { node, value: None });
                expand(&tokens[1..], Vec::new(), acc)
            } else if node.field == Field::None {
                Err(Error::UnsupportedSyntax)
            } else {
                let remaining = tree.into_iter().filter(|n| n.name != word).collect();
                leaf(&tokens[1..], node, remaining, acc)
            }
        }
        Token::Word(word) => {
            let last = acc.last().unwrap();
            if acc.len() >= 2 && !acc[acc.len() - 2].node.leaf {
                if last.value.is_some() {
                    acc.pop();
                    expand(tokens, tree, acc)
                } else if last.node.field != Field::None {
                    expand(&tokens[1..], enums(last.node.field), acc)
                } else {
                    Err(Error::UnsupportedSyntax)
                }
            } else {
                acc.last_mut().unwrap().value = Some(Value::Text(word.to_owned()));
                expand(&tokens[1..], tree, acc)
            }
        }
        _ => Err(Error::UnsupportedSyntax),
    }
}
fn leaf(
    tokens: &[Token<'_>],
    node: &'static Node,
    tree: Vec<&'static Node>,
    acc: Vec<Selected>,
) -> Result<Completion, Error> {
    let values = enums(node.field);
    match tokens {
        [Token::Word(word)] => {
            if values.is_empty() {
                Ok(yes(" ", menu(&tree)))
            } else {
                Ok(prefix(word, &values, Some(&tree)))
            }
        }
        [Token::Space] => {
            if values.is_empty() {
                Ok(yes("", format!("\r\n{}\r\n", node.desc)))
            } else {
                Ok(yes("", menu(&values)))
            }
        }
        [Token::Word(_), tail @ ..] => expand(tail, tree, acc),
        [Token::Space, tail @ ..] => leaf(tail, node, tree, acc),
        _ => Err(Error::UnsupportedSyntax),
    }
}
fn after_space(tree: &[&'static Node], acc: &[Selected]) -> Completion {
    if let Some(last) = acc.last()
        && last.node.leaf
    {
        if last.value.is_some() {
            return if tree.is_empty() {
                no()
            } else {
                yes("", menu(tree))
            };
        }
        let values = enums(last.node.field);
        return yes(
            "",
            if values.is_empty() {
                format!("\r\n{}\r\n", last.node.desc)
            } else {
                menu(&values)
            },
        );
    }
    if let [one] = tree {
        yes(format!("{} ", one.name), menu(&children(one)))
    } else {
        yes("", menu(tree))
    }
}
fn prefix(word: &str, tree: &[&'static Node], next: Option<&[&'static Node]>) -> Completion {
    let matches: Vec<_> = tree
        .iter()
        .copied()
        .filter(|n| n.name.starts_with(word))
        .collect();
    match matches.as_slice() {
        [] => no(),
        [n] if n.name == word => yes(" ", next.map(menu).unwrap_or_else(|| menu(&children(n)))),
        [n] => yes(format!("{} ", &n.name[word.len()..]), String::new()),
        [first, tail @ ..] => {
            let first = &first.name[word.len()..];
            let len = first
                .bytes()
                .enumerate()
                .take_while(|(i, b)| {
                    tail.iter()
                        .all(|n| n.name.as_bytes().get(word.len() + i) == Some(b))
                })
                .count();
            yes(&first[..len], menu(&matches))
        }
    }
}
fn enums(field: Field) -> Vec<&'static Node> {
    const BOOL: [Node; 2] = [
        Node {
            name: "true",
            desc: "True",
            command: false,
            leaf: true,
            field: Field::None,
            action: None,
            children: &[],
        },
        Node {
            name: "false",
            desc: "False",
            command: false,
            leaf: true,
            field: Field::None,
            action: None,
            children: &[],
        },
    ];
    if field == Field::Boolean {
        BOOL.iter().collect()
    } else {
        Vec::new()
    }
}

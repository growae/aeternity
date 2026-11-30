// Rust adaptation of ecli_lookup.erl (2019 Sean Hinde).
// Modified for the fixed Aeternity tree, explicit failures and bounded values.
// Apache-2.0: repository LICENSE-APACHE-2.0.
use super::{token::Token, *};
pub fn parse(line: &str) -> Result<Parsed, Error> {
    let tokens = token::tokens(line)?.ok_or(Error::Message("Command not understood"))?;
    let mut tree: Vec<_> = menu::ROOT.iter().collect();
    let mut selected: Vec<Selected> = Vec::new();
    for token in tokens {
        let word = match token {
            Token::Space => continue,
            Token::Partial(_) => return Err(Error::Message("Command not understood")),
            Token::Quoted(_) => return Err(Error::UnsupportedSyntax),
            Token::Word(w) => w,
        };
        if word.is_empty() && selected.is_empty() {
            return Err(Error::Message(""));
        }
        if let Some(last) = selected.last_mut()
            && last.node.leaf
            && last.value.is_none()
        {
            last.value = Some(value(last.node.field, word)?);
            continue;
        }
        let after_value = selected
            .last()
            .is_some_and(|s| s.node.leaf && s.value.is_some());
        let node = tree
            .iter()
            .copied()
            .find(|n| n.name == word)
            .ok_or(Error::Message(if after_value {
                "Unkown parameter"
            } else {
                "Command not understood"
            }))?;
        if after_value && !node.leaf {
            return Err(Error::UnsupportedSyntax);
        }
        if node.leaf && selected.is_empty() {
            tree.clear();
        } else if node.leaf {
            tree.retain(|n| n.name != word);
        } else {
            tree = children(node);
        }
        selected.push(Selected { node, value: None });
    }
    let command_len = selected.iter().take_while(|s| s.node.command).count();
    let action = selected
        .get(command_len.saturating_sub(1))
        .and_then(|s| s.node.action);
    let mut commands: Vec<_> = selected
        .into_iter()
        .map(|s| Item {
            name: s.node.name,
            value: s.value,
        })
        .collect();
    let parameters = commands.split_off(command_len);
    Ok(Parsed {
        action,
        commands,
        parameters,
    })
}
fn integer(word: &str, max: u64, min: u64) -> Result<Value, Error> {
    let (negative, digits) = if let Some(w) = word.strip_prefix('-') {
        (true, w)
    } else {
        (false, word.strip_prefix('+').unwrap_or(word))
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(Error::Message("Expected an integer value"));
    }
    let number = digits
        .bytes()
        .try_fold(0u64, |n, b| {
            n.checked_mul(10)?.checked_add(u64::from(b - b'0'))
        })
        .ok_or(Error::Message("Value out of range"))?;
    if (negative && number != 0) || number > max || number < min {
        return Err(Error::Message("Value out of range"));
    }
    Ok(Value::Integer(number))
}
fn value(field: Field, word: &str) -> Result<Value, Error> {
    use ae_codec::api::{self, ApiType};
    match field {
        Field::U32 => integer(word, u64::from(u32::MAX), 0),
        Field::Gas => integer(word, u64::MAX, 1_000_000),
        Field::Boolean if word == "true" => Ok(Value::Boolean(true)),
        Field::Boolean if word == "false" => Ok(Value::Boolean(false)),
        Field::Peer | Field::Transaction => {
            let (kind, message) = if field == Field::Peer {
                (ApiType::PeerPubkey, "Invalid peer public key")
            } else {
                (ApiType::TxHash, "Invalid Tx Hash")
            };
            if word.len() > 64 {
                return Err(Error::Message(message));
            }
            let bytes = api::decode_as(kind, word).map_err(|_| Error::Message(message))?;
            Ok(Value::Binary(
                bytes.try_into().map_err(|_| Error::Message(message))?,
            ))
        }
        // Native lookup passes unsupported boolean text through to the action.
        _ => Ok(Value::Text(word.to_owned())),
    }
}

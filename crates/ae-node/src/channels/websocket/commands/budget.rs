// sc_ws_api_jsonrpc:reply/3 collapses singleton batches and suppresses all
// implicit acknowledgements when any item has an explicit response.
use super::{AccountPublicKey, ApiType, Error, Unsigned, api, reports};
use ae_channels::jsonrpc::{self, Outcome};
use serde_json::{Map, Value};
use std::{collections::BTreeMap, io, slice};

#[derive(Default)]
pub(super) struct Budget {
    explicit: bool,
    entries: usize,
    bytes: Count,
}

#[derive(Default)]
struct Count(usize);

impl io::Write for Count {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self.0.saturating_add(bytes.len());
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// sc_ws_api_jsonrpc joins each requested key against every matching row.
// Measure a row once and bound the expansion before cloning duplicate matches.
pub(super) fn balances(
    keys: &[AccountPublicKey],
    values: &[(AccountPublicKey, Unsigned)],
    maximum: usize,
) -> Result<Value, Error> {
    let mut rows = BTreeMap::new();
    for (account, balance) in values {
        let row = serde_json::json!({
            "account": api::encode(ApiType::AccountPubkey, &account.0),
            "balance": reports::number(balance),
        });
        let mut size = Count::default();
        serde_json::to_writer(&mut size, &row).map_err(|_| Error::Report)?;
        rows.entry(account.0)
            .or_insert_with(Vec::new)
            .push((row, size.0));
    }
    let mut remaining = maximum.checked_sub(2).ok_or(Error::Capacity)?;
    let mut output = Vec::new();
    for key in keys {
        if let Some(matches) = rows.get(&key.0) {
            for (row, bytes) in matches {
                let comma = usize::from(!output.is_empty());
                remaining = remaining
                    .checked_sub(bytes.saturating_add(comma))
                    .ok_or(Error::Capacity)?;
                output.push(row.clone());
            }
        }
    }
    Ok(Value::Array(output))
}

impl Budget {
    pub(super) fn observe(
        &mut self,
        request: &Map<String, Value>,
        outcome: &Outcome,
        channel: Option<&str>,
        maximum: usize,
    ) -> Result<(), Error> {
        if matches!(outcome, Outcome::NoReply) {
            // An oversized acknowledgement list can still disappear later.
            if self.explicit || !request.contains_key("id") || self.bytes.0 > maximum {
                return Ok(());
            }
        } else if !self.explicit {
            *self = Self {
                explicit: true,
                ..Self::default()
            };
        }

        // Use the same formatter as the final frame, without emitting duplicate
        // observations. Errors echo the request and replies may include long IDs.
        let Some(item) =
            jsonrpc::finish(slice::from_ref(request), slice::from_ref(outcome), channel)
        else {
            return Ok(());
        };
        let framing = match self.entries {
            0 => 0,
            1 => 3, // Introduce brackets and the first comma.
            _ => 1,
        };
        self.bytes.0 = self.bytes.0.saturating_add(framing);
        self.entries += 1;
        serde_json::to_writer(&mut self.bytes, &item).map_err(|_| Error::Report)?;
        if self.explicit {
            // Bound retained output before dispatching the next request.
            self.check(maximum)?;
        }
        Ok(())
    }

    pub(super) fn check(&self, maximum: usize) -> Result<(), Error> {
        if self.bytes.0 > maximum {
            return Err(Error::Capacity);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn balance_join_preserves_duplicate_order_within_the_exact_array_limit() {
        let a = AccountPublicKey([1; 32]);
        let b = AccountPublicKey([2; 32]);
        let keys = [a, a, AccountPublicKey([3; 32]), b];
        let values = [(a, 9_999_999u64.into()), (b, 8u64.into()), (a, 3u64.into())];
        let array = balances(&keys, &values, 1024).unwrap();
        let amounts: Vec<_> = array
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["balance"].as_u64().unwrap())
            .collect();
        assert_eq!(amounts, [9_999_999, 3, 9_999_999, 3, 8]);
        let bytes = serde_json::to_vec(&array).unwrap().len();
        assert_eq!(balances(&keys, &values, bytes).unwrap(), array);
        assert!(matches!(
            balances(&keys, &values, bytes - 1),
            Err(Error::Capacity)
        ));
        assert_eq!(balances(&[], &[], 2).unwrap(), json!([]));
        assert!(matches!(
            balances(&[a; 4096], &values, 1024),
            Err(Error::Capacity)
        ));
    }

    fn ping() -> (Map<String, Value>, Outcome) {
        let request =
            json!({"jsonrpc":"2.0","method":"channels.system","params":{"action":"ping"}});
        let request = request.as_object().unwrap().clone();
        let jsonrpc::Action::Reply(pong) = jsonrpc::decode(&request) else {
            panic!("ping should reply");
        };
        (request, Outcome::Reply(pong))
    }

    fn assert_boundary(items: Vec<(Map<String, Value>, Outcome)>) -> usize {
        let (requests, outcomes): (Vec<_>, Vec<_>) = items.into_iter().unzip();
        let channel = Some("ch_11111111111111111111111111111111273Yts");
        let actual = jsonrpc::finish(&requests, &outcomes, channel)
            .map(|frame| serde_json::to_vec(&frame).unwrap().len())
            .unwrap_or_default();
        let run = |maximum| {
            let mut budget = Budget::default();
            for (request, outcome) in requests.iter().zip(&outcomes) {
                budget.observe(request, outcome, channel, maximum)?;
            }
            budget.check(maximum)
        };
        run(actual).unwrap();
        if actual > 0 {
            assert!(matches!(run(actual - 1), Err(Error::Capacity)));
        }
        actual
    }

    #[test]
    fn compact_ping_batch_fits_small_socket_and_accounts_for_array_framing() {
        let (mut request, pong) = ping();
        request.insert("id".into(), json!(1));
        let batch = vec![(request, pong); 3];
        assert!(assert_boundary(batch) < 1024);
        assert_boundary(vec![ping()]);
    }

    #[test]
    fn error_echo_notification_and_escaped_id_have_exact_costs() {
        let request = json!({"jsonrpc":"2.0","method":"channels.withdraw","id":"\n\"æ",
                             "params":{"amount":"x".repeat(1200)}});
        let request = request.as_object().unwrap().clone();
        let error = Outcome::Error(jsonrpc::Error::atom("not_a_number"));
        assert!(matches!(
            Budget::default().observe(&request, &error, None, 1024),
            Err(Error::Capacity)
        ));
        assert_boundary(vec![(request, error), ping()]);
    }

    #[test]
    fn implicit_acknowledgements_only_count_in_an_all_silent_batch() {
        let silent = |id| (Map::from_iter([("id".into(), id)]), Outcome::NoReply);
        let long = silent(json!("x".repeat(1200)));
        assert_eq!(assert_boundary(vec![(Map::new(), Outcome::NoReply)]), 0);
        assert!(assert_boundary(vec![silent(Value::Null), long.clone()]) > 1024);
        let one = assert_boundary(vec![ping()]);
        assert_eq!(assert_boundary(vec![long.clone(), ping(), long]), one);
    }
}

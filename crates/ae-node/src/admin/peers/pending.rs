use super::*;
use ae_p2p::{
    address::{self, Address, Limits},
    registry::Command,
};
use ae_sync::{blocking, network};
use network::admin::{Query, Snapshot};

pub(in crate::admin) enum Decoded {
    List { selection: Selection, count: bool },
    Command(Command),
}
fn address(value: &str) -> Result<Address, Response> {
    address::parse(value.as_bytes(), Limits::default())
        .map_err(|_| Response::error("Decode error, the address is invalid"))
}
fn key(value: &str) -> Result<ae_types::PeerPublicKey, Response> {
    let invalid = || Response::error("Decode error, the peer_id is invalid");
    if value.len() > 64 || !value.starts_with("pp_") {
        return Err(invalid());
    }
    let bytes = ae_codec::api::decode_as(ae_codec::api::ApiType::PeerPubkey, value)
        .map_err(|_| invalid())?;
    Ok(ae_types::PeerPublicKey(
        bytes.try_into().map_err(|_| invalid())?,
    ))
}
pub(in crate::admin) fn decode(operation: Operation) -> Result<Decoded, Response> {
    Ok(match operation {
        Operation::List { selection, count } => Decoded::List { selection, count },
        Operation::Add {
            address: value,
            trusted,
        } => Decoded::Command(Command::Resolve {
            peer: address(&value)?.registry_info().map_err(|_| {
                Response::error("Peer endpoint requires an IPv4-compatible host and port 1..65535")
            })?,
            source: None,
            trusted,
        }),
        Operation::Remove(value) => Decoded::Command(Command::Delete(key(&value)?)),
        Operation::Block(value) => Decoded::Command(Command::BlockAddress(address(&value)?)),
        Operation::Unblock(value) => Decoded::Command(Command::Unblock(key(&value)?)),
    })
}
pub(in crate::admin) enum Pending {
    List(network::admin::Ticket, Selection),
    Command(network::Ticket),
}
fn admission(error: network::Error) -> Response {
    Response::error(if error == network::Error::Busy {
        "Peer request limit reached"
    } else {
        "Peer network unavailable"
    })
}
impl Pending {
    pub(in crate::admin) fn submit(
        network: &network::Handle,
        operation: Decoded,
    ) -> Result<Self, Response> {
        Ok(match operation {
            Decoded::List { selection, count } => Self::List(
                network
                    .admin_peers(Query {
                        selection,
                        count,
                        entries: 1024,
                        bytes: 1 << 20,
                    })
                    .map_err(admission)?,
                selection,
            ),
            Decoded::Command(command) => {
                Self::Command(network.command(command).map_err(admission)?)
            }
        })
    }
    pub(in crate::admin) async fn finish(self, cpu: &blocking::Pool) -> Completed {
        match self {
            Self::Command(ticket) => match ticket.wait().await {
                Ok(_) => Response::ok("Ok.\n".into()).into(),
                Err(_) => {
                    Response::error("Admin command failed; peer command outcome is unknown").into()
                }
            },
            Self::List(ticket, selection) => {
                let held = match ticket.wait().await {
                    Ok(v) => v,
                    Err(_) => {
                        return Response::error("Peer query failed or exceeds configured limits")
                            .into();
                    }
                };
                let job = cpu.reserve(8 << 20).and_then(|r| {
                    r.submit(move |_| {
                        let response =
                            format(selection, &held.snapshot.value).unwrap_or_else(|e| e);
                        Completed {
                            response,
                            _peers: Some(held),
                            _chain: None,
                            _plugin: None,
                            _pool: None,
                        }
                    })
                });
                match job {
                    Ok(job) => job.await.unwrap_or_else(|_| {
                        Response::error("Peer response formatting unavailable").into()
                    }),
                    Err(_) => Response::error("Peer response formatting limit reached").into(),
                }
            }
        }
    }
}
pub(in crate::admin) fn format(
    selection: Selection,
    snapshot: &Snapshot,
) -> Result<Response, Response> {
    let peers = match snapshot {
        Snapshot::Peers(peers) | Snapshot::Connected { peers, .. } => peers,
        Snapshot::Count(count) => return Ok(Response::ok(format!("{count}\n"))),
    };
    let concat = selection == Selection::Available(Target::Unverified);
    let mut size = if concat || peers.is_empty() {
        1usize
    } else {
        0
    };
    for p in peers {
        let port = p
            .port
            .as_ref()
            .ok_or_else(|| Response::error("Peer address has no printable port"))?;
        // Conservative allowance for the Base58 key, prefix and delimiters.
        size = size
            .checked_add(80 + p.host.len() + port.as_decimal().len())
            .ok_or_else(|| Response::error("Peer response limit reached"))?;
        if size > RESPONSE_BYTES {
            return Err(Response::error("Peer response limit reached"));
        }
    }
    let mut output = Vec::with_capacity(size);
    for p in peers {
        let encoded = address::encode(
            p.id,
            &p.host,
            p.port.as_ref().unwrap(),
            Limits {
                bytes: 1 << 20,
                host_bytes: 65536,
                userinfo_bytes: 256,
                port_digits: 4096,
            },
        )
        .map_err(|_| Response::error("Peer response limit reached"))?;
        output.extend_from_slice(&encoded);
        if !concat {
            output.push(b'\n');
        }
    }
    if concat || peers.is_empty() {
        output.push(b'\n');
    }
    let text = String::from_utf8(output)
        .map_err(|_| Response::error("Peer address output requires UTF-8"))?;
    Ok(Response::ok(text))
}

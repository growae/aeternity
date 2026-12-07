use super::*;
use ae_p2p::{
    address::{Address, Port},
    discovery::Target,
    registry::{Command, Direction, Outcome},
};
use ae_sync::{network, runtime::connection};
use network::admin::{Query, Selection, Snapshot};
enum Ticket {
    List(network::admin::Ticket),
    Command(network::Ticket, &'static str, bool),
}
pub(in crate::admin) struct Pending {
    parent: runtime::Handle,
    owner: connection::Generation,
    ticket: Ticket,
}
fn unavailable() -> Response {
    Response::error("Peer network unavailable")
}
fn limited() -> Response {
    Response::error("Peer request limit reached")
}
fn selection(which: cli::Peers) -> Selection {
    match which {
        cli::Peers::Connected => Selection::Connected(None),
        cli::Peers::Inbound => Selection::Connected(Some(Direction::Inbound)),
        cli::Peers::Outbound => Selection::Connected(Some(Direction::Outbound)),
        cli::Peers::Verified => Selection::Available(Target::Verified),
        cli::Peers::Unverified => Selection::Available(Target::Unverified),
        cli::Peers::Blocked => Selection::Blocked,
    }
}
impl Pending {
    pub(super) fn submit(parent: runtime::Handle, plan: Plan) -> Result<Self, Response> {
        let owner = parent
            .connections()
            .and_then(|h| h.current())
            .ok_or_else(unavailable)?;
        if !owner.network.status().ready {
            return Err(unavailable());
        }
        let result = if let Plan::Peers(which) = plan {
            owner
                .network
                .admin_peers(Query {
                    selection: selection(which),
                    count: false,
                    entries: 1024,
                    bytes: 1 << 20,
                })
                .map(Ticket::List)
        } else {
            let message = plan.success_message().expect("fixed peer plan");
            let by_id = matches!(plan, Plan::PeerBlock(_));
            let command = match plan {
                Plan::PeerAdd {
                    host,
                    port,
                    key,
                    trusted,
                } => Command::Resolve {
                    peer: Address {
                        id: key,
                        host: host.into_bytes(),
                        port: Some(Port::from_decimal(&port.to_string()).unwrap()),
                    }
                    .registry_info()
                    .map_err(|_| {
                        Response::error(
                            "Peer endpoint requires an IPv4-compatible host and port 1..65535",
                        )
                    })?,
                    source: None,
                    trusted,
                },
                Plan::PeerRemove(id) => Command::Delete(id),
                Plan::PeerBlock(id) => Command::BlockId(id),
                Plan::PeerUnblock(id) => Command::Unblock(id),
                _ => unreachable!("fixed peer plan"),
            };
            owner
                .network
                .command(command)
                .map(|t| Ticket::Command(t, message, by_id))
        };
        let ticket = result.map_err(|e| {
            if e == network::Error::Busy {
                limited()
            } else {
                unavailable()
            }
        })?;
        Ok(Self {
            parent,
            owner,
            ticket,
        })
    }
    pub(super) async fn finish(self, cpu: &blocking::Pool) -> Completed {
        let held = match self.ticket {
            Ticket::Command(ticket, message, by_id) => {
                return match ticket.wait().await {
                    Ok(Outcome::Bool(false)) if by_id => {
                        Response::error("Peer not found; cannot block by public key")
                    }
                    Ok(_) => Response::ok(message.into()),
                    Err(_) => {
                        Response::error("Admin command failed; peer command outcome is unknown")
                    }
                }
                .into();
            }
            Ticket::List(ticket) => match ticket.wait().await {
                Ok(held) => held,
                Err(_) => {
                    return Response::error("Peer query failed or exceeds configured limits")
                        .into();
                }
            },
        };
        let job = cpu.reserve(8 << 20).and_then(|r| {
            r.submit(move |cancel| {
                let current = !cancel.cancelled()
                    && self.parent.status().ready
                    && self
                        .parent
                        .connections()
                        .and_then(|h| h.current())
                        .is_some_and(|g| {
                            g.number == self.owner.number
                                && g.sync.same_owner(&self.owner.sync)
                                && g.network.status().ready
                        });
                let response = if !current {
                    unavailable()
                } else {
                    let Snapshot::Peers(peers) = &held.snapshot.value else {
                        unreachable!("list query")
                    };
                    let rows: Vec<_> = peers
                        .iter()
                        .map(|p| cli::format::Peer {
                            host: &p.host,
                            port: p.port.as_ref(),
                            key: p.id,
                        })
                        .collect();
                    rendered(cli::format::peers(&rows))
                };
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
            Ok(job) => job.await.unwrap_or_else(|_| unavailable().into()),
            Err(_) => limited().into(),
        }
    }
}

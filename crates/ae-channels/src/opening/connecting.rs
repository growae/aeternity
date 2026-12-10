use super::*;
use tokio::{net::ToSocketAddrs, time::sleep_until};
mod tcp;

#[derive(Debug, Clone, Copy)]
pub struct ConnectRetry {
    pub attempts: u32,
    pub tcp_timeout: Duration,
    pub delay: Duration,
}
impl Default for ConnectRetry {
    fn default() -> Self {
        // aesc_session_noise:get_reconnect_params/0, production profile.
        Self {
            attempts: 40,
            tcp_timeout: Duration::from_secs(3),
            delay: Duration::from_secs(3),
        }
    }
}
impl ConnectRetry {
    pub(super) fn validate(self) -> Result<(), Error> {
        if self.attempts == 0
            || [self.tcp_timeout, self.delay]
                .into_iter()
                .any(|d| d.is_zero() || Instant::now().checked_add(d).is_none())
        {
            return Err(Error::Configuration);
        }
        Ok(())
    }
}

pub(super) async fn connect(
    address: impl ToSocketAddrs,
    config: &Config,
    options: &crate::options::Connection,
    deadline: Instant,
) -> Result<Connection, Error> {
    let prologue = options.outgoing_prologue().map_err(|error| match error {
        crate::options::Error::Capacity => Error::Capacity,
        _ => Error::Configuration,
    })?;
    let receive_timeout = options
        .outgoing_receive_timeout()
        .map_err(|_| Error::Configuration)?;
    let tcp = options.outgoing_tcp().map_err(|_| Error::Configuration)?;
    retry(config.connect_retry, deadline, || async {
        // Resolve the retained address again on each attempt, as gen_tcp does.
        let socket = timeout_at(
            until(config.connect_retry.tcp_timeout, deadline),
            tcp::connect(&address, &tcp, config.socket_cleanup.as_ref()),
        )
        .await
        .map_err(|_| Error::Timeout)?
        .map_err(Error::Io)?;
        // Native timeout applies to each receive, not the whole handshake.
        // The owner deadline still bounds every attempt, including infinity.
        // A failed attempt drops its socket before the next retry's backoff.
        Connection::handshake_owned(
            socket,
            noise::Role::Initiator,
            prologue,
            config.codec,
            receive_timeout,
            deadline,
        )
        .await
        .map(|mut connection| {
            connection.set_diagnostics(config.diagnostics.clone());
            connection.set_watermarks(tcp.watermarks);
            connection
        })
        .map_err(Error::Connection)
    })
    .await
}

pub(super) async fn retry<T, F, Fut>(
    policy: ConnectRetry,
    deadline: Instant,
    mut attempt: F,
) -> Result<T, Error>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, Error>>,
{
    for _ in 0..policy.attempts {
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        match timeout_at(deadline, attempt()).await {
            Ok(Ok(connection)) if Instant::now() < deadline => return Ok(connection),
            Err(_) => return Err(Error::Timeout),
            _ => {}
        }
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        // Native establishment sleeps after every failed attempt, including
        // the last. The enclosing owner can cancel this future during backoff.
        sleep_until(until(policy.delay, deadline)).await;
    }
    if Instant::now() >= deadline {
        Err(Error::Timeout)
    } else {
        Err(Error::ConnectTimeout)
    }
}

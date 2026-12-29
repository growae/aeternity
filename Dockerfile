FROM rust:1.97.1-slim-trixie AS builder
ENV RUSTUP_TOOLCHAIN=1.97.1
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential ca-certificates git libclang-dev pkg-config \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.lock Cargo.toml rust-toolchain.toml ./
COPY crates/ crates/
ARG CARGO_BUILD_JOBS=4
ARG AETERNITY_REVISION=""
# A cached target can be newer than sources copied from another checkout.
# Refresh workspace inputs under the cache lock before Cargo checks mtimes.
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,target=/src/target,sharing=locked \
    find crates -type f -exec touch {} + \
    && cargo build --locked --release --jobs "$CARGO_BUILD_JOBS" -p ae-node --bins \
    && mkdir /out \
    && cp target/release/ae-node target/release/ae-check-config \
          target/release/ae-dry-run-worker target/release/ae-schema-fetch /out/

FROM debian:trixie-slim
ARG AETERNITY_REVISION=""
LABEL org.opencontainers.image.revision=$AETERNITY_REVISION
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl libstdc++6 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 1000 --shell /bin/bash aeternity

ENV HOME=/home/aeternity \
    PATH=/home/aeternity/node/bin:$PATH
WORKDIR /home/aeternity/node
COPY --from=builder /out/ bin/
COPY THIRD_PARTY_NOTICES ./
COPY container/ resources/
COPY crates/ae-node/src/configuration/schema.json data/aeternity_config_schema.json
COPY crates/ae-state/data/mainnet_accounts.json resources/aecore/.genesis/accounts.json
COPY crates/ae-state/data/uat_accounts.json resources/aecore/.genesis/accounts_uat.json
COPY crates/ae-chain/data/mainnet_minerva_accounts.json resources/aecore/.minerva/accounts.json
COPY crates/ae-chain/data/uat_minerva_accounts.json resources/aecore/.minerva/accounts_uat.json
COPY crates/ae-chain/data/mainnet_fortuna_accounts.json resources/aecore/.fortuna/accounts.json
COPY crates/ae-chain/data/uat_fortuna_accounts.json resources/aecore/.fortuna/accounts_uat.json
COPY crates/ae-chain/data/mainnet_lima_accounts.json resources/aecore/.lima/accounts.json
COPY crates/ae-chain/data/uat_lima_accounts.json resources/aecore/.lima/accounts_uat.json
COPY crates/ae-chain/data/mainnet_lima_contracts.json resources/aecore/.lima/contracts.json
COPY crates/ae-chain/data/uat_lima_contracts.json resources/aecore/.lima/contracts_uat.json
COPY crates/ae-chain/data/mainnet_lima_extra_accounts.json resources/aecore/.lima/extra_accounts.json
COPY crates/ae-chain/data/uat_lima_extra_accounts.json resources/aecore/.lima/extra_accounts_uat.json

COPY <<'CONFIG' aeternity.yaml
chain:
  db_path: data/mnesia
CONFIG

# Keep the original mount points separate from the immutable fork resources.
RUN install -d -o aeternity -g aeternity -m 0700 \
        data data/mnesia keys log "$HOME/.aeternity/aeternity" \
    && ln -s mnesia data/chain \
    && ln -s ../../keys resources/aecore/keys \
    && ae-node --version
COPY --chmod=0755 <<'LAUNCH' bin/aeternity
#!/bin/sh
set -eu
root=/home/aeternity/node
node=$root/bin/ae-node
if [ "${0##*/}" = check_config ]; then exec "$node" check_config "$@"; fi
# Lifecycle and admin requests use separate protocols. Keep both sockets
# in the container's tmpfs so an unclean restart leaves no stale files.
socket_dir=/dev/shm/aeternity
socket=$socket_dir/node.sock
admin_socket=$socket_dir/admin.sock
case ${1-} in aeternity|bin/aeternity|./bin/aeternity|"$root/bin/aeternity") shift ;; esac
mode=foreground
case ${1-} in
    console|foreground)
        shift
        if [ "${1-}" = -noinput ]; then shift; fi
        ;;
    supervise|import|repair-state) mode=$1; shift ;;
    status|offline|maintenance)
        action=$1
        shift
        case ${1-} in -h|--help) exec "$node" "$action" "$@" ;; esac
        if [ "${1-}" = --socket ]; then
            if [ "$#" -lt 2 ]; then echo "$action requires a path after --socket" >&2; exit 2; fi
            admin_socket=$2
            shift 2
        fi
        exec "$node" admin --socket "$admin_socket" "$action" "$@"
        ;;
    db_rollback)
        shift
        # -h selects a height. Only a leading --socket overrides the default.
        case ${1-} in --socket|--help) exec "$node" db_rollback "$@" ;; esac
        exec "$node" db_rollback --socket "$admin_socket" "$@"
        ;;
    admin|cli|db_safe_access_scan|db_migrate|create_whitelist)
        action=$1
        shift
        case ${1-} in --socket|-h|--help) exec "$node" "$action" "$@" ;; esac
        exec "$node" "$action" --socket "$admin_socket" "$@"
        ;;
    ping|pid|stop|restart|reboot|reload)
        action=$1
        shift
        case ${1-} in -h|--help) exec "$node" "$action" "$@" ;; esac
        if [ "${1-}" = --socket ]; then exec "$node" "$action" "$@"; fi
        exec "$node" "$action" --socket "$socket" "$@"
        ;;
    bin/check_config|./bin/check_config|"$root/bin/check_config") shift; exec "$node" check_config "$@" ;;
    --help|-h|--version|-V) exec "$node" "$@" ;;
    ""|-*) ;;
    *) exec "$node" "$@" ;;
esac
if [ "$#" -eq 1 ]; then
    case $1 in -h|--help) exec "$node" "$mode" "$1" ;; esac
fi
profile=$root/resources/execution-profile.json
resources=$root/resources
home=$root
# Mirror runtime_options. A fixed option consumes one value, even when
# the value looks like another option. OTP groups stop at a leading dash.
pending=no
for option do
    case $pending in
        value) pending=no; continue ;;
        group)
            case $option in
                --) continue ;;
                -*) ;;
                *) continue ;;
            esac
            ;;
    esac
    case $option in
        -aecore|-aeutils|-aehttp|-jobs|-setup|-aemon|-network_id|-config)
            pending=group
            continue
            ;;
    esac
    pending=value
    case $option in
        --execution-profile) profile= ;;
        --resource-dir) resources= ;;
        --release-home) home= ;;
        --control-socket) socket= ;;
        --admin-socket) admin_socket= ;;
    esac
done
if [ -n "$profile" ]; then set -- --execution-profile "$profile" "$@"; fi
if [ -n "$resources" ]; then set -- --resource-dir "$resources" "$@"; fi
if [ -n "$home" ]; then set -- --release-home "$home" "$@"; fi
if [ "$mode" = foreground ] || [ "$mode" = supervise ]; then
    if [ -n "$socket" ] || [ -n "$admin_socket" ]; then
        mkdir -p -m 0700 "$socket_dir"
    fi
    if [ -n "$socket" ]; then set -- --control-socket "$socket" "$@"; fi
    if [ -n "$admin_socket" ]; then set -- --admin-socket "$admin_socket" "$@"; fi
fi
exec "$node" "$mode" "$@"
LAUNCH
RUN ln -s aeternity bin/check_config \
    && test "$(bin/check_config aeternity.yaml)" = OK \
    && bin/aeternity ./bin/aeternity console -noinput --help >/dev/null \
    && bin/aeternity status --help >/dev/null \
    && bin/aeternity ping --help >/dev/null

COPY --chmod=0755 <<'HEALTH' /healthcheck.sh
#!/bin/sh
set -eu
curl -fsS --max-time 4 "http://${EXTERNAL_ADDRESS:-127.0.0.1:${AE__HTTP__EXTERNAL__PORT:-3013}}/v3/headers/top" -o /dev/null
if [ -n "${INTERNAL_ADDRESS:-}" ]; then
    peers=$(curl -fsS --max-time 4 "${INTERNAL_ADDRESS%/}/v3/debug/peers")
    count=$(printf '%s' "$peers" | grep -o aenode | wc -l)
    test "$count" -ge "${MIN_PEERS:-2}"
fi
HEALTH

USER aeternity
VOLUME ["/home/aeternity/node/data/mnesia", "/home/aeternity/node/keys"]
EXPOSE 3013 3014 3015 3113 3213 3413
STOPSIGNAL SIGTERM
HEALTHCHECK --interval=30s --start-period=60s --timeout=10s --retries=4 \
    CMD ["/healthcheck.sh"]
ENTRYPOINT ["bin/aeternity"]
CMD ["console", "-noinput"]

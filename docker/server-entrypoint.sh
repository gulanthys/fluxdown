#!/bin/sh
set -eu
umask 077

fail() {
    echo "FluxDown storage: $*" >&2
    exit 1
}

empty_dir() {
    first=$(find "$1" -mindepth 1 -maxdepth 1 -printf x -quit)
    [ -z "$first" ] || fail "$1 is not empty"
}

# Only an administrator can place a request in the stopped container's image
# layer. Consume it before any mutation; neither restart nor recreate replays it.
request=/app/provision-storage.once
mode=
if [ -e "$request" ] || [ -L "$request" ]; then
    [ -f "$request" ] && [ ! -L "$request" ] && [ "$(stat -c '%u:%h' "$request")" = '0:1' ] ||
        fail 'invalid request file'
    mode=$(cat "$request")
    rm -- "$request"
    [ -n "$mode" ] || fail 'empty registration request'
fi

[ "$#" -eq 0 ] && [ "${FLUXDOWN_DATA_DIR-}" = /data ] &&
    [ "${FLUXDOWN_AGENT_DATA_DIR-/data/agent}" = /data/agent ] &&
    [ "${FLUXDOWN_SAVE_DIR-}" = /root/Downloads ] &&
    [ -z "${FLUXDOWN_DATABASE_URL-}${FLUXDOWN_DAEMON_URL-}" ] ||
    fail 'expected the local SQLite server and fixed Compose paths'

roots=' '
for dir in /data /root/Downloads /control /etc/fluxdown; do
    mountpoint -q "$dir" || fail "missing mount: $dir"
    id=$(stat -c '%d:%i' "$dir")
    case "$roots" in *" $id "*) fail "aliased mount: $dir" ;; esac
    roots="$roots$id "
done

if [ -n "$mode" ]; then
    empty_dir /control
    empty_dir /etc/fluxdown
    case "$mode" in
        new)
            empty_dir /data
            empty_dir /root/Downloads
            mkdir /data/agent
            dd if=/dev/null of=/data/flux_down.db conv=excl status=none
            chown 65532:65532 /data /data/agent /data/flux_down.db /root/Downloads
            chmod 0700 /data /root/Downloads
            expected=fresh
            ;;
        legacy|????????-????-????-????-????????????)
            [ -f /data/flux_down.db ] && [ -s /data/flux_down.db ] &&
                [ ! -L /data/flux_down.db ] && [ -d /data/agent ] && [ ! -L /data/agent ] ||
                fail 'prepare the existing cold database and agent directory offline'
            expected=$mode
            if [ "$mode" = legacy ]; then expected=fresh; fi
            ;;
        *) fail 'expected new, legacy or the independently verified library UUID' ;;
    esac
    chown 0:65532 /control /etc/fluxdown
    chmod 0750 /control /etc/fluxdown
    printf 'FluxDown-Libraries:1\n' | dd of=/control/libraries conv=excl status=none
    /app/fluxdownd --provision-storage /control /data /data/agent /root/Downloads "$expected" --isolated
    chgrp 65532 /control/libraries /control/scopes.json /control/*.lock
    chmod 0660 /control/libraries
    chmod 0640 /control/scopes.json /control/*.lock
    # Publish a complete, single-link machine declaration without replacing a pin.
    tmp=$(mktemp /etc/fluxdown/.storage.XXXXXXXX)
    cp /control/storage.json "$tmp"
    chgrp 65532 "$tmp"
    chmod 0640 "$tmp"
    ln -T "$tmp" /etc/fluxdown/storage.json
    rm -- "$tmp"
fi

[ "$(stat -c '%u:%g:%a' /control)" = '0:65532:750' ] || fail 'missing or unprotected control volume'
set -- setpriv --reuid=65532 --regid=65532 --clear-groups --no-new-privs
"$@" /app/fluxdownd --verify-storage /data /data/agent /root/Downloads
exec "$@" /app/fluxdown-agent --server

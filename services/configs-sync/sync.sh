#!/bin/sh
# Keeps the registry checkout (CONFIGS_DIR, the configs-data volume) a copy of
# CONFIGS_REPO at CONFIGS_BRANCH. Run by the configs-sync container; the API
# and the workers only read the checkout.
#
# Every CONFIGS_SYNC_INTERVAL seconds, or as soon as POST /admin/sync asks
# for it (the API creates $SYNC_STATE/request in a small volume of its own,
# never in the checkout), it fetches the branch and moves the checkout to it.
# The checkout is a mirror, not a place to work: it follows a force push and
# a new CONFIGS_REPO or CONFIGS_BRANCH in .env (the remote's address is set
# again at every pass), which a plain `git pull` in an old clone did not.
#
# After every pass it writes $SYNC_STATE/last (status, time, repo, branch,
# head) and $SYNC_STATE/last.log (git's output), which POST /admin/sync reports.
set -u

CONFIGS_DIR=${CONFIGS_DIR:-/configs}
SYNC_STATE=${SYNC_STATE:-/sync}
BRANCH=${CONFIGS_BRANCH:-main}
INTERVAL=${CONFIGS_SYNC_INTERVAL:-900}

mkdir -p "$SYNC_STATE"
# The API runs as another user: it must be able to leave a request here.
chmod 1777 "$SYNC_STATE"

if [ -z "${CONFIGS_REPO:-}" ]; then
    echo "CONFIGS_REPO not set, skipping sync"
    printf 'status=1\nat=%s\nrepo=\nbranch=%s\nhead=\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$BRANCH" > "$SYNC_STATE/last"
    echo "CONFIGS_REPO is not set in .env" > "$SYNC_STATE/last.log"
    exec sleep infinity
fi

sync_once() {
    if [ ! -d "$CONFIGS_DIR/.git" ]; then
        git clone --branch "$BRANCH" "$CONFIGS_REPO" "$CONFIGS_DIR" || return 1
    fi
    git -C "$CONFIGS_DIR" remote set-url origin "$CONFIGS_REPO" &&
    git -C "$CONFIGS_DIR" fetch --quiet origin "$BRANCH" &&
    git -C "$CONFIGS_DIR" checkout --quiet --force -B "$BRANCH" FETCH_HEAD &&
    echo "Registry at $(git -C "$CONFIGS_DIR" rev-parse --short HEAD) ($CONFIGS_REPO, $BRANCH)"
}

while true; do
    out=$(sync_once 2>&1)
    status=$?
    printf '%s\n' "$out"
    printf '%s\n' "$out" > "$SYNC_STATE/last.log"
    head=$(git -C "$CONFIGS_DIR" rev-parse --short HEAD 2>/dev/null || true)
    printf 'status=%s\nat=%s\nrepo=%s\nbranch=%s\nhead=%s\n' \
        "$status" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$CONFIGS_REPO" "$BRANCH" "$head" > "$SYNC_STATE/last.tmp"
    mv "$SYNC_STATE/last.tmp" "$SYNC_STATE/last"

    waited=0
    while [ "$waited" -lt "$INTERVAL" ] && [ ! -e "$SYNC_STATE/request" ]; do
        sleep 2
        waited=$((waited + 2))
    done
    rm -f "$SYNC_STATE/request"
done

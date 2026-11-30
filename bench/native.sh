#!/usr/bin/env bash
# Used by the opt-in native Linux benchmark on pull requests.
set -euo pipefail
: "${RUNNER_TEMP:?}" "${ARCH:?}" "${GITHUB_SHA:?}"
state="$RUNNER_TEMP/eventbridge-performance"
mkdir -p "$state/before" "$state/results"
cp target/release/weeny-eventbridge "$state/candidate"
queue="$RUNNER_TEMP/queue/target/release/weeny-queue"
driver="$RUNNER_TEMP/eventbridge-venv/bin/python"
"$driver" -m pip install 'nats-py==2.12.0'

binaries=("$state/candidate" "$queue")
if [[ ${1:-} != --jetstream ]]; then
    revision=ac9df8ff35fbc990df0f4e9a2882121aaa2e4294
    if [[ ${1:-} == --ledger ]]; then
        revision=e75fc1f605faef73b0667f0c8cfb3f0e0cdb56a5
    fi
    if [[ ${1:-} == --publish ]]; then
        revision=af3950bccc96218d6be1e9fd337d99fd3c0e23b7
    fi
    if ! git cat-file -e "$revision^{commit}" 2>/dev/null; then
        git fetch --depth=1 origin "$revision"
    fi
    git archive "$revision" | tar -x -C "$state/before"
    # Separate outputs prevent a cached candidate binary being mistaken for the baseline.
    cargo build --locked --release --manifest-path "$state/before/Cargo.toml"
    before="$state/before/target/release/weeny-eventbridge"
    binaries+=("$before")
fi

if [[ ${1:-} != --ledger ]]; then
    case "$ARCH" in
        amd64) digest=32e18c1e78d7ef4f86e483070eef3abb2647c3d4d67e29668077c7ad81da0797 ;;
        arm64) digest=4a2088b3ec7103bf79d6484f55e80ab5d10204811d9ae6f7a33e8544d98dd45d ;;
        *) exit 1 ;;
    esac
    archive="nats-server-v2.15.3-linux-$ARCH"
    curl --fail --location --retry 3 --output "$state/$archive.tar.gz" \
        "https://github.com/nats-io/nats-server/releases/download/v2.15.3/$archive.tar.gz"
    echo "$digest  $state/$archive.tar.gz" | sha256sum --check
    tar -xzf "$state/$archive.tar.gz" -C "$state" "$archive/nats-server"
    nats="$state/$archive/nats-server"
    binaries+=("$nats")
fi
{
    uname -a
    nproc
    findmnt --target "$state" --output FSTYPE,SOURCE
    df -h "$state"
    git rev-parse HEAD
    "$driver" -VV
    "$driver" -m pip freeze
    sha256sum "${binaries[@]}"
} > "$state/results/environment.txt"

trial() {
    local profile="$1" build="$2" name="$1-$2-$3"
    local -a broker workload
    case "$build" in
        before) broker=(weeny --eventbridge "$before") ;;
        candidate) broker=(weeny --eventbridge "$state/candidate") ;;
        jetstream) broker=(jetstream --nats-server "$nats") ;;
        pipelined) broker=(jetstream --nats-server "$nats" --jetstream-pipeline) ;;
        native) broker=(jetstream-native --nats-server "$nats") ;;
    esac
    case "$profile" in
        low) workload=(--events 400 --batch 1 --rate 100) ;;
        low-extended) workload=(--events 2000 --batch 1 --rate 100) ;;
        capacity) workload=(--events 30000 --batch 10 --rate 10000 --unmatched) ;;
        burst) workload=(--events 1500 --batch 10 --rate 1000) ;;
        ingest) workload=(--events 1500 --batch 10 --rate 1000 --unmatched) ;;
        ingest-high) workload=(--events 6000 --batch 10 --rate 5000 --unmatched) ;;
        ingest-long) workload=(--events 30000 --batch 10 --rate 5000 --unmatched) ;;
    esac
    "$driver" bench/run.py "${broker[@]}" "${workload[@]}" --queue "$queue" \
        --fixture "$state/$name" --output "$state/results/$name.json"
    local -a destinations
    if [[ $build != native ]]; then
        destinations=(sqs https)
    elif [[ $profile == burst || $profile == low ]]; then
        destinations=(receipt reporting)
    else
        destinations=()
    fi
    jq -e '.settled and .summary.accepted == .events and .summary.failed_entries == 0' \
        "$state/results/$name.json" > /dev/null
    for destination in "${destinations[@]}"; do
        jq -e --arg dest "$destination" '.summary.matched as $expected | .summary[$dest] |
            .observed == $expected and .missing == [] and .unexpected == [] and .duplicates == 0' \
            "$state/results/$name.json" > /dev/null
    done
}

if [[ ${1:-} == --publish ]]; then
    for profile in ingest-high ingest-long burst low; do
        for repeat in a b c d; do
            builds=(before candidate native)
            if [[ $repeat == b || $repeat == d ]]; then builds=(native candidate before); fi
            for build in "${builds[@]}"; do trial "$profile" "$build" "$repeat"; done
        done
    done
    for repeat in a b c d; do trial burst pipelined "$repeat"; done
    for pair in 'before a' 'candidate a' 'candidate b' 'before b' 'candidate c' 'before c' 'before d' 'candidate d'; do
        read -r build repeat <<< "$pair"
        trial low-extended "$build" "$repeat"
    done
    for build in before candidate native; do trial capacity "$build" a; done
    for build in native candidate before; do trial capacity "$build" b; done
    exit
fi

if [[ ${1:-} == --jetstream ]]; then
    for build in candidate jetstream native pipelined; do trial burst "$build" a; done
    for build in jetstream pipelined candidate native; do trial burst "$build" b; done
    for build in native candidate pipelined jetstream; do trial burst "$build" c; done
    for build in pipelined native jetstream candidate; do trial burst "$build" d; done
    for profile in ingest ingest-high; do
        for build in candidate native; do trial "$profile" "$build" a; done
        for build in native candidate; do trial "$profile" "$build" b; done
        for build in candidate native; do trial "$profile" "$build" c; done
        for build in native candidate; do trial "$profile" "$build" d; done
    done
    exit
fi

if [[ ${1:-} == --ledger ]]; then
    for profile in burst low ingest; do
        trial "$profile" before a
        trial "$profile" candidate a
        trial "$profile" candidate b
        trial "$profile" before b
    done
    for pair in 'before c' 'candidate c' 'candidate d' 'before d'; do
        read -r build repeat <<< "$pair"
        trial burst "$build" "$repeat"
    done
    # Compile the same offline pager measurement against both storage implementations.
    cp bench/ledger_pages.rs "$state/before/bench/"
    cat >> "$state/before/src/store.rs" <<'RS'

#[cfg(test)]
#[path = "../bench/ledger_pages.rs"]
mod ledger_pages;
RS
    for origin in before candidate; do
        fixture="$state/burst-$origin-a"
        source_db=$("$driver" - "$fixture" <<'PYDB'
from pathlib import Path
import sqlite3, sys
for path in sorted(Path(sys.argv[1]).glob("weeny-*/eventbridge.sqlite")):
    with sqlite3.connect(f"file:{path}?mode=ro", uri=True) as db:
        if db.execute("SELECT count(*) FROM deliveries WHERE outcome='delivered'").fetchone()[0] == 2700:
            print(path)
            break
else:
    sys.exit("missing settled voter")
PYDB
        )
        for build in before candidate; do
            manifest=Cargo.toml
            if [[ $build == before ]]; then manifest="$state/before/Cargo.toml"; fi
            tag="replay-$origin-on-$build"
            LEDGER_SOURCE="$source_db" LEDGER_REPLAY="$state/$tag" LEDGER_RESULT="$state/results/$tag.json" \
                cargo test --locked --release --manifest-path "$manifest" ledger_pages::replay_pages -- --ignored
        done
    done
    exit
fi

for profile in burst low ingest; do
    for build in before candidate jetstream; do trial "$profile" "$build" a; done
    for build in jetstream candidate before; do trial "$profile" "$build" b; done
done

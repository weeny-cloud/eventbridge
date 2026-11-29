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

revision=ac9df8ff35fbc990df0f4e9a2882121aaa2e4294
git fetch --depth=1 origin "$revision"
git archive "$revision" | tar -x -C "$state/before"
# Separate outputs prevent a cached candidate binary being mistaken for the baseline.
cargo build --locked --release --manifest-path "$state/before/Cargo.toml"
before="$state/before/target/release/weeny-eventbridge"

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
{
    uname -a
    nproc
    findmnt --target "$state" --output FSTYPE,SOURCE
    df -h "$state"
    git rev-parse HEAD
    sha256sum "$state/candidate" "$before" "$queue" "$nats"
} > "$state/results/environment.txt"

trial() {
    local profile="$1" build="$2" repetition="$3" name="$1-$2-$3"
    local -a broker workload
    case "$build" in
        before) broker=(weeny --eventbridge "$before") ;;
        candidate) broker=(weeny --eventbridge "$state/candidate") ;;
        jetstream) broker=(jetstream --nats-server "$nats") ;;
    esac
    case "$profile" in
        low) workload=(--events 400 --batch 1 --rate 100) ;;
        burst) workload=(--events 1500 --batch 10 --rate 1000) ;;
        ingest) workload=(--events 1500 --batch 10 --rate 1000 --unmatched) ;;
    esac
    "$driver" bench/run.py "${broker[@]}" "${workload[@]}" --queue "$queue" \
        --fixture "$state/$name" --output "$state/results/$name.json"
    jq -e '.settled and .summary.failed_entries == 0 and
        ([.summary.sqs,.summary.https] | all(.missing == [] and .unexpected == [] and .duplicates == 0))' \
        "$state/results/$name.json" > /dev/null
}

for profile in burst low ingest; do
    for build in before candidate jetstream; do trial "$profile" "$build" a; done
    for build in jetstream candidate before; do trial "$profile" "$build" b; done
done

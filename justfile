set shell := ["bash", "-eu", "-o", "pipefail", "-c"]
set dotenv-load := false

export PATH := env("HOME") + "/.cargo/bin:" + env("HOME") + "/.local/bin:" + env("PATH")

# The scenarios `just bench-code` counts, one benchmark file each. Every one is gated: each run
# holds them to their allocation limits, and a run against a baseline to the instruction limit.
code_benches := "--bench consume --bench reply --bench batch"

default: check

check:
    cargo fmt --all -- --check
    # The benchmark package is left out of the all-features legs on purpose: it is built with the
    # feature set a service ships, and the framework's harness feature is a compile error in it.
    # Its own leg follows.
    cargo clippy --workspace --exclude ruststream-nats-bench --all-targets --all-features -- -D warnings
    cargo clippy -p ruststream-nats-bench --all-targets -- -D warnings
    # The suite without the `testing` feature, the second leg of `test-brokers`.
    cargo clippy -p ruststream-nats --test suite -- -D warnings
    cargo check --workspace --exclude ruststream-nats-bench --all-targets --all-features
    cargo check --workspace --no-default-features

test:
    # The examples' tests are modules of one test binary, so `--tests` builds none per example;
    # `check` compiles every example on its own. `--tests` leaves the doc examples out, so they
    # run on their own line.
    cargo test --workspace --all-features --tests
    cargo test --workspace --all-features --doc

brokers-up:
    docker compose -f docker-compose.test.yml up -d --wait

brokers-down:
    docker compose -f docker-compose.test.yml down -v

test-brokers: brokers-up
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'just brokers-down' EXIT
    # This recipe starts the stand, so a gated test that skips itself here is a fault, not a
    # developer without a broker.
    NATS_TEST_URL=nats://127.0.0.1:4222 \
    RUSTSTREAM_REQUIRE_LIVE=1 \
        cargo test --workspace --all-features --tests -- --test-threads=1
    # The build a service ships, without the `testing` feature.
    NATS_TEST_URL=nats://127.0.0.1:4222 \
    RUSTSTREAM_REQUIRE_LIVE=1 \
        cargo test -p ruststream-nats --test suite -- --test-threads=1 \
        integration_nats:: integration_nats_batch:: integration_nats_batch_ends:: integration_nats_batch_panic:: integration_nats_batch_pulls:: \
        integration_nats_batch_slow:: integration_nats_consumer:: integration_nats_max_deliver:: integration_nats_retry:: integration_nats_shutdown:: publish_allocations::

# What this crate costs over the async-nats client it wraps: one scenario run as a RustStream
# service and as a hand-written loop, against the stand the tests use. On demand only - it takes
# minutes and it wants the machine to itself. It feeds the site's benchmarks pages.
bench *ARGS: brokers-up
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'just brokers-down' EXIT
    mkdir -p target
    # RUSTFLAGS is cleared so the numbers are not tied to this machine's CPU: a binary built with
    # `-C target-cpu=native` cannot be reproduced anywhere else.
    RUSTFLAGS="" NATS_TEST_URL=nats://127.0.0.1:4222 \
    RUSTSTREAM_BENCH_OUT="$PWD/target/bench-paired.json" \
        cargo bench -p ruststream-nats-bench --bench paired {{ ARGS }}
    python3 scripts/bench_results.py target/bench-paired.json docs/benchmarks/results.json

# What a message costs in this crate, the framework and the client's work on the service's thread,
# counted under valgrind: instructions through callgrind and allocations through DHAT, each
# scenario a service on the production broker against the stand the tests use. The counts depend
# on how the socket hands the client its bytes, so they are read over three runs. It feeds the
# code table of the site's benchmarks pages. RUSTFLAGS is cleared because valgrind aborts on the
# instructions a recent CPU advertises. Needs valgrind.
#
# The benchmarks hand the measurement to gungraun's runner, which has to be the release of the
# library the lock file pins. The recipe installs that release into `target/gungraun-runner` on
# the first run and after the library moves, and puts it first on PATH, where the benchmarks look
# the runner up. A `GUNGRAUN_RUNNER` in the environment would win over PATH when the benchmarks
# build, so the recipe clears it.
#
# A leading number is the deliveries per measured run: the default of 1000 is what the published
# document is measured at, a larger count buys a steadier number for a longer run
# (`just bench-code 5000`). The benches read it at build time, so a new count rebuilds them. The
# other arguments reach the benchmark runner: `just bench-code --save-baseline=main` records a
# baseline, `just bench-code --baseline=main` measures against it. Totals over another count are
# not comparable, so each count keeps its runs and baselines in a directory of its own,
# `target/gungraun/<count>`.
#
# A run against a baseline, named with `--baseline` or in `GUNGRAUN_BASELINE`, fails on two
# percent more instructions than the baseline in a scenario; on the stand the longest runs moved
# by at most 0.2 percent from one run to the next. The limit is relative, so it applies only
# there: a plain run would be held to whichever run came before it, on whatever tree that was.
# The allocation limits are absolute, and every run is held to them.
#
# A benchmark that breaches a limit fails the run, and the run still goes to the end: the table
# prints, every breach under it with the value it was compared against beside the new one, and
# the recipe fails after that. A build error stops it before anything runs.
[positional-arguments]
bench-code *ARGS: brokers-up
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'just brokers-down' EXIT
    messages=1000
    if [[ "${1:-}" =~ ^[0-9]+$ ]]; then
        messages="$1"
        shift
    fi
    version="$(cargo pkgid gungraun)"
    version="${version##*@}"
    runner="$PWD/target/gungraun-runner"
    installed="$("$runner/bin/gungraun-runner" --version 2> /dev/null || true)"
    if [ "$installed" != "gungraun-runner $version" ]; then
        cargo install --locked --root "$runner" gungraun-runner --version "=$version"
    fi
    unset GUNGRAUN_RUNNER
    export PATH="$runner/bin:$PATH" RUSTFLAGS="" NATS_TEST_URL=nats://127.0.0.1:4222 \
        RUSTSTREAM_BENCH_MESSAGES="$messages" GUNGRAUN_HOME="$PWD/target/gungraun/$messages"
    # A baseline named on the command line or in the environment brings the instruction limit.
    baseline="${GUNGRAUN_BASELINE:-}"
    for arg in "$@"; do
        case "$arg" in --baseline | --baseline=*) baseline="$arg" ;; esac
    done
    limits=()
    if [ -n "$baseline" ]; then
        limits=(--callgrind-limits='ir=2.0%')
    fi
    cargo bench -p ruststream-nats-bench {{ code_benches }} --no-run
    status=0
    cargo bench -p ruststream-nats-bench {{ code_benches }} --no-fail-fast \
        -- --output-format=json "${limits[@]}" "$@" > target/bench-code.json || status=$?
    python3 scripts/bench_results.py --code --messages "$messages" target/bench-code.json \
        docs/benchmarks/results.json
    exit "$status"

fmt:
    cargo fmt --all

build:
    cargo build --workspace --release

security: deny zizmor

# Dependency-graph checks (advisories, licenses, duplicates, sources).
# Needs cargo-deny: cargo install cargo-deny --locked
deny:
    cargo deny check

zizmor:
    uvx zizmor .github/workflows

typo:
    uvx codespell

clean:
    cargo clean
    rm -rf dist wheels

ci: check test typo security

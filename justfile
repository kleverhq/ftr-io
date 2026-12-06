set shell := ["bash", "-euo", "pipefail", "-c"]

default:
    @just --list

fmt:
    cargo fmt --all
    cargo fmt --all --manifest-path tools/bench/Cargo.toml
    cargo fmt --all --manifest-path tools/interop/rust/Cargo.toml

fmt-check:
    cargo fmt --all -- --check
    cargo fmt --all --manifest-path tools/bench/Cargo.toml -- --check
    cargo fmt --all --manifest-path tools/interop/rust/Cargo.toml -- --check

lint:
    cargo clippy --locked --all-targets -- -D warnings
    cargo clippy --locked --all-targets --manifest-path tools/bench/Cargo.toml -- -D warnings
    cargo clippy --locked --all-targets --manifest-path tools/interop/rust/Cargo.toml -- -D warnings

test:
    FTR_INTEROP_UPSTREAM=artifacts/upstream tools/interop/run.sh all artifacts/interop

docs:
    RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps --lib

release-check:
    uv run --no-project --python 3.13 tools/release.py >/dev/null
    cargo publish --dry-run --locked

ci: fmt-check lint test docs bench-ci release-check

bench run="artifacts/bench": (bench-build run)
    uv run tools/bench/matrix.py prepare {{quote(run)}}
    uv run tools/bench/matrix.py measure {{quote(run)}}
    uv run tools/bench/matrix.py report {{quote(run + "/measurements")}} {{quote(run + "/report.html")}}

bench-smoke run="artifacts/bench-smoke": (bench-build run)
    uv run tools/bench/matrix.py prepare {{quote(run)}} --mb 1 --smoke-rows 128
    uv run tools/bench/matrix.py measure {{quote(run)}} --repeats 1
    uv run tools/bench/matrix.py report {{quote(run + "/measurements")}} {{quote(run + "/report.html")}}

bench-report results output:
    uv run tools/bench/matrix.py report {{quote(results)}} {{quote(output)}}

bus-build run:
    bash tools/bus/build.sh {{quote(run)}} artifacts/upstream

bus-prepare run: (bus-build run)
    bash tools/bus/capture.sh {{quote(run)}} artifacts/upstream
    uv run tools/bus/session.py prepare {{quote(run)}}

bus-measure work build output workload-sha256:
    uv run tools/bus/session.py measure {{quote(work)}} {{quote(build)}} {{quote(output)}} --workload-sha256 {{quote(workload-sha256)}}
    uv run tools/bus/session.py report {{quote(output)}} {{quote(output + "/report.html")}}

[private]
bench-ci:
    mkdir -p artifacts
    run=$(mktemp -d artifacts/ci-smoke.XXXXXXXX) && just bench-smoke "$run" && test -s "$run/report.html"

[private]
bench-build run:
    tools/bench/build.sh {{quote(run)}} artifacts/upstream

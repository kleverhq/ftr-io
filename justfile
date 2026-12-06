set shell := ["bash", "-euo", "pipefail", "-c"]

default:
    @just --list

fmt:
    cargo fmt --all

fmt-check:
    cargo fmt --all -- --check

lint:
    cargo clippy --locked --all-targets -- -D warnings

test:
    FTR_INTEROP_UPSTREAM=artifacts/upstream tools/interop/run.sh all artifacts/interop

docs:
    RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps --lib

ci: fmt-check lint test docs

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

[private]
bench-build run:
    tools/bench/build.sh {{quote(run)}} artifacts/upstream

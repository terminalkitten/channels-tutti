set shell := ["bash", "-euo", "pipefail", "-c"]

root := justfile_directory()
socket := root / "tmp" / "tutti.sock"

# List recipes
default:
    @just --list

# Install the dev environment and build the native module
dev:
    uv sync
    uv run maturin develop --uv

# Everything CI runs
check:
    cargo fmt --all --check
    cargo clippy --workspace --all-targets -- -D warnings
    cargo test --workspace
    uv run ruff check
    uv run ruff format --check
    uv run ty check
    uv run pytest

# Serve the docs site at http://127.0.0.1:8012/ (needs Python 3.11+)
docs:
    uv run dokk serve --port 8012

# Format and autofix Rust and Python
fmt:
    cargo fmt --all
    uv run ruff format
    uv run ruff check --fix

# Run the broker on ./tmp/tutti.sock (extra args go to tutti-broker)
broker *args:
    mkdir -p tmp
    cargo run -p tutti-broker -- --listen unix://{{ socket }} {{ args }}

# Run the test project: server = uvicorn | daphne | granian, layer = tutti | redis | redis-pubsub | inmemory
testproject server="uvicorn" layer=env("TUTTI_TEST_LAYER", "tutti"):
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p tmp
    export TUTTI_TEST_LAYER={{ layer }} TUTTI_TEST_SOCKET={{ socket }}
    broker="" peer=""
    # Stop the app servers first, so their consumers can still leave their groups.
    trap '[ -n "$peer" ] && wait "$peer"; [ -n "$broker" ] && kill "$broker"' EXIT
    if [ "{{ layer }}" = tutti ]; then
        cargo build -p tutti-broker
        # Its own session: Ctrl+C reaches the app servers, not the broker.
        perl -MPOSIX -e 'setsid(); exec @ARGV' target/debug/tutti-broker --listen unix://{{ socket }} --default-capacity 10000 &
        broker=$!
    fi
    # The in-memory layer only works within one process.
    workers=$([ "{{ layer }}" = inmemory ] && echo 1 || echo 2)
    cd tests/testproject
    uv run python manage.py migrate --verbosity 0
    echo "Chat: http://127.0.0.1:8000/chat/lobby/ (layer {{ layer }}, server {{ server }})"
    case "{{ server }}" in
        uvicorn)
            # Two processes, not --workers 2: on macOS that sends every connection to one worker.
            if [ "$workers" = 2 ]; then
                echo "Second process: http://127.0.0.1:8001/chat/lobby/"
                uv run uvicorn testproject.asgi:application --port 8001 &
                peer=$!
            fi
            uv run uvicorn testproject.asgi:application --port 8000 ;;
        granian) uv run granian --interface asgi --port 8000 --workers "$workers" testproject.asgi:application ;;
        daphne) uv run daphne -p 8000 testproject.asgi:application ;;
        *) echo "unknown server {{ server }}: use uvicorn, daphne or granian" >&2; exit 2 ;;
    esac

# End-to-end smoke test against a fresh broker (tutti_smoke arrives in Phase 2)
smoke:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p tmp
    cargo build -p tutti-broker
    target/debug/tutti-broker --listen unix://{{ socket }} &
    trap 'kill $!' EXIT
    cd tests/testproject
    TUTTI_TEST_LAYER=tutti TUTTI_TEST_SOCKET={{ socket }} uv run python manage.py tutti_smoke

# Criterion micro-benchmarks
bench *args:
    cargo bench -p tutti-protocol -p tutti-broker {{ args }}

# Start Redis for the reference tests
redis:
    docker compose -f docker-compose.dev.yml up -d --wait redis

# Also run the tests on channels_redis, as the reference for tutti's behaviour (needs just redis)
test-redis *args:
    TUTTI_TEST_REDIS=1 uv run pytest {{ args }}

# List channels_redis tests that are new or changed since tests/reference/UPSTREAM.md
reference-check:
    #!/usr/bin/env bash
    # Fails when channels_redis has a newer 4.x release with test changes, or test names
    # that UPSTREAM.md doesn't account for. Runs weekly in CI (reference-check.yml).
    set -euo pipefail
    upstream=tests/reference/UPSTREAM.md
    recorded=$(sed -nE 's/^- Commit: `([0-9a-f]+)`.*/\1/p' "$upstream")
    tag=$(git ls-remote --tags --refs https://github.com/django/channels_redis '4.*' | sed 's|.*/||' | sort -V | tail -1)
    rm -rf tmp/channels_redis
    git clone --quiet https://github.com/django/channels_redis tmp/channels_redis
    git -C tmp/channels_redis checkout --quiet "$tag"
    status=0
    if [ "$(git -C tmp/channels_redis rev-parse HEAD)" != "$recorded" ]; then
        changed=$(git -C tmp/channels_redis diff --stat "$recorded" HEAD -- tests)
        if [ -n "$changed" ]; then
            echo "channels_redis $tag changed its tests since ${recorded:0:12}:"; echo "$changed"; status=1
        fi
    fi
    missing=$(grep -rhoE '^(async )?def (test_[a-zA-Z0-9_]+)' tmp/channels_redis/tests | sed -E 's/.*def //' | sort -u \
        | while read -r t; do grep -q "\`$t\`" "$upstream" || echo "$t"; done)
    if [ -n "$missing" ]; then
        echo "channels_redis $tag has tests not in $upstream:"; echo "$missing"; status=1
    fi
    [ "$status" -eq 0 ] && echo "UPSTREAM.md is up to date with channels_redis $tag"
    exit "$status"

# Python and Rust coverage reports (Rust needs cargo-llvm-cov)
cov:
    uv run pytest --cov --cov-report=term --cov-report=xml --cov-report=html
    cargo llvm-cov --workspace --lcov --output-path lcov.info
    cargo llvm-cov report --summary-only

# Soak the broker: raw clients send random frames; fails if broker RSS grows over 25% after warm-up
soak minutes="10" clients="50":
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p tmp
    cargo build --release -p tutti-broker --bin tutti-broker --example soak
    sock={{ root }}/tmp/soak.sock
    RUST_LOG=warn target/release/tutti-broker --listen unix://$sock &
    broker=$!
    trap 'kill $broker 2>/dev/null' EXIT
    sleep 0.5
    target/release/examples/soak $sock {{ clients }} $(( {{ minutes }} * 60 )) &
    soak=$!
    sleep 60
    warm=$(ps -o rss= -p $broker)
    wait $soak
    end=$(ps -o rss= -p $broker)
    echo "broker RSS: ${warm} KiB after 1 min, ${end} KiB at the end"
    [ "$end" -le $(( warm * 125 / 100 )) ] || { echo "RSS grew more than 25%" >&2; exit 1; }

# Bump the version everywhere and date the changelog; prints the tag command, never tags or pushes
release-prep version:
    #!/usr/bin/env python3
    import datetime, re, pathlib
    v = "{{ version }}"
    assert re.fullmatch(r"\d+\.\d+\.\d+(-rc\.\d+)?", v), f"bad version {v}"
    def sub(path, pattern, repl):
        p = pathlib.Path(path)
        s, n = re.subn(pattern, repl, p.read_text(), count=1, flags=re.M)
        assert n == 1, f"{path}: no match for {pattern}"
        p.write_text(s)
    old = re.search(r'\[workspace\.package\]\nversion = "([^"]*)"', pathlib.Path("Cargo.toml").read_text())[1]
    sub("Cargo.toml", r'(\[workspace\.package\]\nversion = )"[^"]*"', rf'\1"{v}"')
    sub("Cargo.toml", r'^(tutti-protocol = \{.*version = )"[^"]*"', rf'\1"={v}"')
    # PEP 440 spelling for the Python pin: 0.1.0-rc.1 is 0.1.0rc1.
    py = re.sub(r"-rc\.(\d+)$", r"rc\1", v)
    sub("pyproject.toml", r'^broker = \["channels-tutti-broker[^"]*"\]', f'broker = ["channels-tutti-broker=={py}"]')
    old_py = re.sub(r"-rc\.(\d+)$", r"rc\1", old)
    for doc in ["README.md", "docs/index.md", "docs/getting-started/index.md", "docs/guides/deploy.md"]:
        p = pathlib.Path(doc)
        p.write_text(p.read_text().replace(old, v).replace(old_py, py))
    today = datetime.date.today().isoformat()
    sub("CHANGELOG.md", r"^## \[Unreleased\]$", f"## [Unreleased]\n\n## [{v}] - {today}")
    import subprocess
    subprocess.run(["cargo", "update", "-w", "-q"], check=True)
    subprocess.run(["uv", "lock", "-q"], check=True)
    print(f"Prepared {v}. Next: review, commit and push; CI drafts release v{v}, then publish it on GitHub.")

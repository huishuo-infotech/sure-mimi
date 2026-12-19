# Contributing to SureMimi

Thank you for your interest in contributing to **SureMimi (烁耳)**!

## Scope & Architecture Boundaries

SureMimi is intentionally focused as a **headless, high-performance industrial
edge data acquisition, UNS Tag Engine, historian WAL, and Python scripting
gateway**. Contributions that strengthen protocol drivers, YAML/UDT tooling,
historian sinks, northbound bridges (MQTT / Sparkplug B / Prometheus), and the
zero-dependency Python SDK are especially welcome.

To keep SureMimi lean and embeddable, please avoid introducing heavy web UI
frameworks or ERP/MES business workflows into this repository.

## Local Development Setup

- **Rust**: 1.82+ (`edition = "2021"`)
- **Python**: 3.11+ (stdlib only for `python/sdk`; optional `pytest` for tests)

```bash
# Run full Rust workspace tests with warnings denied
RUSTFLAGS="-D warnings" cargo test --workspace

# Validate the starter YAML project
cargo run -p suremimi-cli -- config validate examples/starter-line

# Run Python SDK unit & live E2E tests
PYTHONPATH=python/sdk python3 -m unittest discover -s python/sdk/tests
```

## Pull Request Checklist

1. Format Rust code with `cargo fmt --all` and ensure `RUSTFLAGS="-D warnings" cargo test --workspace` and `cargo clippy --workspace --all-targets` pass cleanly.
2. Add or update unit/integration tests for new behavior (prefer loopback mock servers over requiring physical PLCs).
3. Keep `python/sdk` core runtime free of external `pip` dependencies.
4. Never commit real customer names, internal factory IPs (`192.168.*`), credentials, or tokens.
5. Follow conventional commit titles (`feat:`, `fix:`, `docs:`, `perf:`, `test:`, `refactor:`).

## License

By contributing, you agree that your contributions will be licensed under the
**Apache License, Version 2.0** (`LICENSE`).

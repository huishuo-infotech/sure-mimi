# Third-Party Notices

`SureMimi` is licensed under the **Apache License, Version 2.0** (`LICENSE`).
This repository contains **zero GPL, AGPL, LGPL, or SSPL source code or dependencies**.

The following upstream dependencies carry notable open-source attribution or
weak-copyleft (file-level) licenses and are consumed unmodified via Cargo:

---

## 1. `async-opcua` (`0.19.x`)

- **License**: Mozilla Public License, Version 2.0 (`MPL-2.0`)
- **Upstream**: <https://github.com/FreeOpcUa/async-opcua>
- **Usage**: Used unmodified from crates.io as the OPC UA client transport in
  `crates/driver-opcua`. Under MPL-2.0 §3.3, combining unmodified MPL-2.0 files
  with Apache-2.0 code in a Larger Work is explicitly permitted; the upstream
  `async-opcua` source code remains available under MPL-2.0 at the URL above.

---

## 2. `smartstring` (`1.0.x`, transitive dependency)

- **License**: Mozilla Public License, Version 2.0 (`MPL-2.0+`)
- **Upstream**: <https://github.com/bodil/smartstring>
- **Usage**: Transitive unmodified crates.io dependency.

---

## 3. `s7commplus-rs` (`0.2.0`)

- **License**: `Apache-2.0 OR MIT`
- **Upstream**: <https://github.com/huishuo-infotech/s7commplus-rs>
- **Usage**: Pure-Rust Siemens S7CommPlus protocol stack maintained by Huishuo Tech
  & contributors. Incorporates protocol insights and conformance vectors adapted
  from MIT-licensed `gijzelaerr/s7commplus-rust` and `bonk-dev/HarpoS7` (see
  `THIRD_PARTY_NOTICES.md` in the upstream `s7commplus-rs` repository).

---

## 4. Permissive Core Dependencies

All remaining Rust dependencies (`tokio`, `axum`, `serde`, `serde_yaml`,
`rusqlite`/SQLite, `rhai`, `rustls`, `tracing`, `clap`, etc.) are licensed
under permissive licenses (`MIT`, `Apache-2.0`, `BSD`, `ISC`, `Zlib`, `0BSD`,
or `Unicode-3.0`).

The `python/sdk` package (`suremimi`) uses **zero third-party Python packages**
and relies solely on the Python 3.11+ standard library.

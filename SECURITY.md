# Security Policy

## Industrial OT Deployment Safety Guidelines

`SureMimi` bridges industrial controllers (PLCs / OPC UA / Modbus) to IT/OT
networks and provides southbound write-through (`/api/v1/tags/write`), dynamic
driver configuration (`/api/v1/drivers`), and a managed Python 3 script engine
(`/api/v1/scripts`). Treat every SureMimi instance as a privileged OT gateway:

1. **Always set `--api-token` (or `SUREMIMI_API_TOKEN`) when binding beyond loopback**:
   - By default, `suremimi serve` binds to `127.0.0.1:8091`.
   - Binding to `0.0.0.0` or a LAN IP without `--api-token` is **blocked by default**
     unless `--allow-anonymous-lan` is explicitly passed (for isolated lab networks only).
   - Provide credentials via `Authorization: Bearer <token>`, `X-API-Key: <token>`,
     or `?token=<token>` (for browser WebSocket upgrades).
2. **Use `--read-only` (or `SUREMIMI_READ_ONLY=true`) for pure monitoring gateways**:
   - Blocks `POST /api/v1/tags/write` with `403 Forbidden` at the API boundary so
     physical PLCs cannot be written to via HTTP/REST.
3. **Disable the Python script worker if you only need YAML/Rhai data collection**:
   - Pass `--disable-python-worker` on locked-down gateways where script execution
     is not required.
4. **Network Segmentation & Safety Loops**:
   - Place SureMimi behind an industrial firewall / DMZ; never expose port `8091`
     directly to the public Internet.
   - Never rely on SureMimi (or any non-SIL software gateway) for safety-critical
     interlocks, emergency stops, or fail-safe control loops.
5. **Validate in Simulation First**:
   - Use `suremimi config validate <dir>` and `POST /api/v1/scripts/dry-run` before
     deploying new tag maps or scripts to production lines.

## Reporting a Vulnerability

Please **do not** open a public issue for unpatched security vulnerabilities.
Report security issues privately to **opensource@sh-huishuo.com** with:
- Affected version / commit hash
- Reproduction steps or proof-of-concept
- Potential impact on OT/IT deployments

We aim to acknowledge reports within 48 hours and coordinate a fix before public
disclosure.

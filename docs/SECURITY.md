# Security Architecture & Operations

RaftKV 2.0 secures client, peer, and administrative interfaces with defense in depth:

1. **Transport Security (TLS 1.3 Mutual TLS)**
   - Enforced minimum version: TLS 1.3 (`tls.VersionTLS13`) for both peer (`raft_addr`) and client/admin (`client_addr`) gRPC listeners.
   - Peer and client mTLS verify client certificates against `tls.ca_file`.
   - Disabling TLS requires explicit `--insecure-dev` (`RAFTKV_INSECURE_DEV=true`), which emits a startup security warning.

2. **Graceful Certificate Rotation & Expiry Monitoring (`CertReloader`)**
   - `CertReloader` monitors `tls.ca_file`, `tls.cert_file`, and `tls.key_file` every `tls.reload_interval` (default `30s`) and via `POST /admin/reload`.
   - Updated certificates and CA trust bundles take effect on new connections immediately via `GetConfigForClient` and per-handshake `ClientCredentials` without restarting listeners or dropping Raft leadership.
   - `tls.expiry_warn_window` (default `720h` / 30 days) logs proactive warnings before leaf or CA expiration and exposes structured status at `GET /admin/certs`.
   - Failed reloads during partial edits keep the previously valid TLS bundle active.

3. **Role-Based Access Control (RBAC), Expiry, & Live Token Rotation (`TokenStore`)**
   - `auth.token_file` supports both backwards-compatible newline-delimited tokens (granted `[read, write, admin]`) and structured YAML:
     ```yaml
     tokens:
       - id: analytics-reader
         token: <secret>
         role: read
         expires_at: "2027-01-01T00:00:00Z"
       - id: app-rw
         token: <secret>
         roles: [read, write]
       - id: ops-admin
         token: <secret>
         role: admin
         revoked: false
     ```
   - Role permissions:
     - `read`: `KVService/Get`, `KVService/Scan`, `KVService/ScanPrefix`, HTTP `GET /metrics`.
     - `write`: `KVService/Put`, `KVService/Delete`, `KVService/CompareAndSwap`, `KVService/Txn`.
     - `admin`: `AdminService/*` (`Status`, `AddNode`, `RemoveNode`, `TransferLeadership`, `TriggerSnapshot`, `Backup`), HTTP `/metrics`, `/debug/pprof/*`, `/admin/certs`, `POST /admin/reload`.
   - Token comparisons use `crypto/subtle.ConstantTimeCompare` across the entire active token snapshot, preventing timing leaks and protecting revoked/expired status until after constant-time lookup.
   - Tokens reload automatically on `auth.token_reload_interval` (default `5s`) or on demand via `POST /admin/reload`, preserving fail-safe fallback if the file is temporarily invalid.

4. **Rate Limiting & Concurrency Caps**
   - Per-client token-bucket rate limiting (`auth.rate_limit_rps`, `auth.rate_limit_burst`) keys authenticated requests by `token_id` (falling back to peer address), returning `RESOURCE_EXHAUSTED`.
   - Bounded concurrency (`auth.max_concurrent_requests`) prevents unbounded in-flight RPC queues under overload.
   - HTTP admin server sets `ReadHeaderTimeout`, `ReadTimeout`, `WriteTimeout`, `MaxHeaderBytes`, and request body limits. When `auth.protect_admin_http: true`, `/metrics`, `/debug/pprof/*`, `/admin/certs`, and `/admin/reload` enforce bearer RBAC (`/healthz` and `/readyz` stay probe-accessible).

5. **Audit Logging & Secret Hygiene**
   - All `AdminService/*` calls, denied auth/RBAC checks, rate-limit denials, token reloads/revocations, and TLS rotations emit structured logs with `audit: true`, `actor`, `roles`, `action`, `request_id`, `remote_addr`, and `outcome`.
   - Raw bearer tokens, KV values, and private keys are never recorded in `AuthIdentity`, structured logs, or audit output.

6. **Vulnerability Verification (`govulncheck`)**
   - Dependency scanning with `govulncheck ./...` flagged `GO-2026-7051`, `GO-2026-7052`, `GO-2026-6866`, and `GO-2026-6860` in `golang.org/x/net@v0.60.0` (including the `http.Client.Do` path in `cmd/raftkv`).
   - Upgraded `golang.org/x/net` to `v0.64.0` cleanly via `go get` + `go mod tidy`; subsequent `govulncheck ./...` reported `No vulnerabilities found.`

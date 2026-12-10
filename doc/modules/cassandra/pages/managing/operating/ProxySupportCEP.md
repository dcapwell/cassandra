---
id: ProxySupportCEP
aliases: []
tags: []
---

# CEP-64: Proxy Execution Support

## Status

| Field | Value |
|-------|-------|
| **Current state** | Draft |
| **Discussion thread** | TBD |
| **JIRA** | TBD |
| **Released** | — |

Please keep the discussion on the mailing list rather than commenting on the wiki (wiki discussions get unwieldy fast).

## Motivation

Modern Cassandra deployments increasingly involve intermediary layers — CQL routers, [SQL translation layers](https://github.com/geico/cassandra-sql), managed service proxies, and API gateways — that sit between end-users and the database cluster. These intermediary layers provide benefits such as:

- **Simplified connectivity** — Clients connect to a stable proxy endpoint rather than tracking individual cluster nodes, simplifying discovery, load balancing, and failover.
- **Security isolation** — The cluster topology is hidden from end-users. Network-level access can be restricted to trusted proxy services only.
- **Operational flexibility** — Proxies enable transparent cluster migrations, version upgrades, and topology changes without client disruption.

Today, these intermediary layers face a fundamental problem: they must choose between:

1. **Forwarding user credentials** — The proxy passes along the end-user's username/password to Cassandra. This requires the proxy to handle raw credentials, creates credential leakage risk, and breaks with authentication schemes that don't support credential forwarding (mTLS, SSO tokens, etc.).
2. **Using a single service account** — The proxy authenticates as itself and all requests execute under a single identity. This loses per-user authorization (any user can do anything the service account can do), and audit logging cannot distinguish which end-user initiated which request.

Neither option is acceptable for production deployments that require both per-user access control and a proxy architecture.

This CEP proposes adding **proxy execution** support to Apache Cassandra: a mechanism by which a trusted proxy role can execute individual requests on behalf of specific end-users, with Cassandra enforcing the target user's permissions and maintaining an audit trail that captures both the proxy identity and the effective user.

## Audience

- **Proxy/router operators** — Teams building or operating CQL routing layers, connection poolers, or API gateways in front of Cassandra clusters.
- **SQL layer developers** — Teams building [SQL-to-CQL translation layers](https://github.com/geico/cassandra-sql) where the SQL layer authenticates users independently and forwards operations to Cassandra storage.
- **Managed service providers** — Organizations offering Cassandra-as-a-service where the service infrastructure handles user requests through intermediary services.
- **Security/compliance teams** — Teams requiring per-user audit trails and authorization enforcement even when database access flows through shared infrastructure.

## Scope

### Goals

- Allow a trusted proxy role to execute CQL requests (QUERY, EXECUTE, BATCH) on behalf of a specific target user on a **per-request** basis.
- Enforce the **target user's permissions** for the operation — the proxy role's data permissions are irrelevant; only the target user's grants determine whether the operation is allowed.
- Require explicit authorization — the proxy role must be granted the `PROXY` permission on the target role (or `ALL ROLES`) before it can proxy requests.
- Validate that the target role exists at request time — fail fast with a clear error if the proxied identity doesn't exist.
- Capture both the proxy identity and the effective user in **audit logging**.
- Expose basic **metrics** for proxy execution (request counts, authorization failures).
- Require **no protocol version bump** — use the existing custom payload mechanism in the native protocol.
- Require **no configuration changes for non-superuser proxying** — gated by the `PROXY` permission. Proxying as a superuser is blocked by default by the `proxy_superuser_enabled` guardrail (`false` in `cassandra.yaml`) and requires explicit opt-in (`proxy_superuser_enabled: true`).

### Non-Goals

- **Token-based or signed requests** — Cryptographic proof that the end-user actually authorized the request (e.g., signed JWTs, request hashing) is out of scope. This is a natural future extension but adds significant complexity (mTLS requirements, key management, token validation). The initial design uses a trusted-proxy model.
- **Sticky/session-level proxy (PROXY.LOGIN)** — Switching the effective identity for the lifetime of a connection (DSE's `PROXY.LOGIN` / `EXECUTE AS` statement) is not included. The initial design is per-request only. Session-level proxy is a natural future extension.
- **Protocol changes** — No new native protocol messages, opcodes, or frame fields. The feature uses the existing `CUSTOM_PAYLOAD` mechanism.
- **CQL grammar changes** — No new CQL statements (e.g., no `EXECUTE AS` command). The mechanism is entirely at the protocol/payload level.

## Description of Approach

### Overview

The design introduces three components:

1. **A new `PROXY` permission** on the existing `ROLE` resource — controls which roles are allowed to proxy.
2. **A `ProxyExecute` custom payload key** — carries the target user identity per-request.
3. **Authorization and audit integration** — enforces target user permissions and logs both identities.

### Permission Model

A new `PROXY` permission is added to Cassandra's permission enum. It is applicable to the `ROLE` resource (both individual roles and `ALL ROLES`).

```sql
-- Grant proxy_svc the ability to execute as any non-superuser role
GRANT PROXY ON ALL ROLES TO proxy_svc;

-- Grant proxy_svc the ability to execute as a specific role only
GRANT PROXY ON ROLE alice TO proxy_svc;

-- Revoke proxy capability
REVOKE PROXY ON ROLE alice FROM proxy_svc;

-- View proxy grants
LIST ALL PERMISSIONS OF proxy_svc;
```

Unlike `ALTER`, `DROP`, `AUTHORIZE`, and `DESCRIBE` on the `ROLE` resource, `PROXY` must be granted explicitly by name with `GRANT PROXY ON ALL ROLES TO <role>` or `GRANT PROXY ON ROLE <target> TO <role>`. `GRANT ALL` (`GRANT ALL PERMISSIONS`) on `ALL ROLES` or `ROLE <role>` — whether the target is a superuser or not — excludes `PROXY`, granting every other applicable permission on the role resource. `CREATE ROLE` also excludes `PROXY` from automatic creator grants; the creator still receives `ALTER`, `DROP`, `AUTHORIZE`, and `DESCRIBE` on the new role. `REVOKE ALL` (`REVOKE ALL PERMISSIONS`) on `ALL ROLES` or `ROLE <role>` does revoke `PROXY` if it was previously granted, so `GRANT ALL` and `REVOKE ALL` are not symmetric for `PROXY`. On `REVOKE ALL`, Cassandra removes `PROXY` only if the caller holds `PROXY` on the same resource. Superusers always satisfy this check, while non-superusers without `PROXY` revoke the other permissions and leave `PROXY` intact. `LIST ALL PERMISSIONS OF <role>` includes `PROXY` grants, and `LIST PROXY [PERMISSION] [ON <resource>] [OF <role>] [NORECURSIVE]` filters for `PROXY` grants only.

The hierarchical semantics work naturally: granting on `ALL ROLES` allows proxying to any **non-superuser** role; granting on a specific `ROLE` restricts to that target only. Any target role with **effective superuser status** — whether direct (`SUPERUSER = true`) or inherited via role membership (e.g., `GRANT su_group TO alice`) — is excluded from `ALL ROLES` and requires both `proxy_superuser_enabled: true` and an explicit per-role `PROXY ON ROLE <target>` grant. Explicit per-role `PROXY ON ROLE <target>` grants are inherited through normal role membership (e.g., granting `PROXY ON ROLE <su>` to a `LOGIN = false` group role and granting that group role to a login role authorizes that login role to proxy as `<su>`, provided `proxy_superuser_enabled` is `true`).

### Request Flow

When a request arrives with a `ProxyExecute` custom payload:

```
┌────────┐          ┌───────┐          ┌───────────┐
│  User  │──auth──▶│ Proxy │──CQL────▶│ Cassandra │
│  (U1)  │          │ (P1)  │          │           │
└────────┘          └───────┘          └───────────┘
                         │
                    Authenticates as P1
                    Sends QUERY/EXECUTE/BATCH with
                    custom_payload: {"ProxyExecute": "U1"}
```

Cassandra processes the request as follows:

1. **Authentication** — The connection is authenticated as `P1` (standard auth flow, unchanged).
2. **Proxy payload detection** — The request handler checks for `ProxyExecute` in the custom payload.
3. **Proxy authorization** — If `P1` is a superuser, it bypasses permission checks and the `proxy_superuser_enabled` guardrail at `ProxyExecute` time (it can proxy as any login-capable role without an explicit `PROXY` grant). Otherwise, Cassandra checks whether `P1` has `PROXY` permission on `ROLE U1`; if not, return `Unauthorized`. If `U1` has effective superuser status (direct or inherited via role membership), `proxy_superuser_enabled` must be `true` AND `P1` must hold an explicit `PROXY ON ROLE U1` grant (directly or inherited via role membership) — an `ALL ROLES` grant is **not** sufficient.
4. **Target role validation** — Cassandra checks: does role `U1` exist? If not, return an error.
5. **Operation authorization** — Cassandra checks: does `U1` have permission for the requested operation (e.g., `SELECT` on the target table)? If not, return `Unauthorized` error.
6. **Execution** — The request executes normally.
7. **Audit logging** — The audit entry records `user=P1`, `executed_as=U1`.

If no `ProxyExecute` payload is present, the request executes as `P1` directly (standard behavior, unchanged).

### Custom Payload Specification

| Key | Value | Encoding |
|-----|-------|----------|
| `ProxyExecute` | Target role name | UTF-8 bytes in a `ByteBuffer` |

This matches the key name used by DSE's proxy authentication, enabling existing DSE-compatible drivers and tooling to work without modification.

### Audit Logging

When proxy execution is active, audit log entries include both identities:

| Field | Value (proxied) | Value (direct) |
|-------|-----------------|----------------|
| `user` | `P1` (authenticated proxy) | `alice` (authenticated user) |
| `executed_as` | `U1` (effective user) | `null` / absent |

- **`user`** always means "who authenticated to this connection" — unchanged semantics from today.
- **`executed_as`** is a new nullable field that is populated only when proxy execution is active.

This design ensures:
- Existing audit log consumers are not broken — `user` retains its current meaning.
- Security teams can query "all activity by the proxy service" (`WHERE user = 'P1'`).
- Compliance teams can query "all activity on behalf of a user" (`WHERE executed_as = 'U1'`).
- Forensic investigation can correlate both: "proxy P1 issued this request claiming to be U1."

### Metrics

Two new metrics are exposed:

| Metric | Type | Description |
|--------|------|-------------|
| `proxy_execute_requests` | Counter | Total requests processed with `ProxyExecute` payload |
| `proxy_execute_unauthorized` | Counter | Requests rejected due to missing `PROXY` permission |

These provide operational signal without per-role cardinality explosion. 

To maintain operational visibility the connection based metrics should have a faked connection per client; this makes sure existing client visibility still works when the client was actually proxied.  Detailed per-role breakdowns are also available via audit logging.

### Error Handling

| Condition | Error | Code |
|-----------|-------|------|
| `P1` lacks `PROXY` permission on target role | `Unauthorized: Role 'P1' is not authorized to proxy as 'U1'` | `0x2100` |
| Target role has effective superuser status (direct or inherited) and `P1` holds only an `ALL ROLES` grant (no explicit per-role grant) | `Unauthorized: Role 'P1' is not authorized to proxy as 'U1'` | `0x2100` |
| `proxy_superuser_enabled` is `false` and a caller runs `GRANT PROXY ON ROLE <target>` or a non-superuser runs `ProxyExecute` against an effective superuser target | Guardrail violation (`InvalidRequest`) / `Unauthorized` | — / `0x2100` |
| Target role does not exist | `Unauthorized: Role 'U1' does not exist` | `0x2100` |
| Target user lacks permission for operation | `Unauthorized: U1 does not have permission to ...` | `0x2100` |

Authorization errors use the standard `Unauthorized` error code (`0x2100`) consistent with existing permission failures. The error messages distinguish between proxy authorization failure and operation authorization failure.

### Superuser Handling

- **`proxy_superuser_enabled` guardrail** — Controlled by `proxy_superuser_enabled` in `cassandra.yaml` (default `false`), which blocks proxying as a superuser by default (opt-in by setting `proxy_superuser_enabled: true`).
  - Enforced for **all** callers (including superusers) at `GRANT PROXY ON ROLE <target>` time whenever `<target>` has effective superuser status (direct `SUPERUSER = true` or inherited via role membership).
  - Enforced at `ProxyExecute` time for non-superuser callers whenever `<target>` has effective superuser status (for example, if `PROXY ON ROLE <target>` was granted before `<target>` later gained superuser status via `ALTER ROLE` or `GRANT <su_role> TO <target>`).
- **Superuser as proxy role (caller)** — At `ProxyExecute` time, superuser callers bypass permission checks and the `proxy_superuser_enabled` guardrail. A superuser role can proxy as any login-capable role without an explicit `PROXY` grant. (At `GRANT PROXY ON ROLE <target>` time, superuser callers are still subject to `proxy_superuser_enabled`.)
- **Superuser as target role** — `GRANT PROXY ON ALL ROLES` excludes any target role with **effective superuser status** — whether direct (`SUPERUSER = true`) or inherited via role membership (e.g., `GRANT su_group TO alice`). For a non-superuser caller to proxy as an effective superuser target, `proxy_superuser_enabled` must be `true` **and** the caller must hold an explicit `PROXY ON ROLE <target>` grant.
- **Role inheritance of explicit `PROXY` grants** — Explicit per-role `PROXY ON ROLE <target>` grants are inherited through normal role membership. For example, granting `PROXY ON ROLE <su>` to a `LOGIN = false` group role and granting that group role to a login role authorizes that login role to proxy as `<su>`, provided `proxy_superuser_enabled` is `true`.

The check at `ProxyExecute` time is therefore:

1. If the caller is a superuser, permission checks and `proxy_superuser_enabled` are bypassed (target must still be a valid login-capable role).
2. If the target role does **not** have effective superuser status, either `PROXY ON ALL ROLES` or `PROXY ON ROLE <target>` authorizes the request.
3. If the target role **does** have effective superuser status (direct or inherited), `proxy_superuser_enabled` must be `true` **and** the caller must hold an explicit `PROXY ON ROLE <target>` grant (directly or via role membership). An `ALL ROLES` grant alone results in `Unauthorized`.

> **Security Note:** Because `proxy_superuser_enabled` defaults to `false` and `GRANT PROXY ON ALL ROLES` excludes effective superusers, a proxy with a broad `ALL ROLES` grant cannot escalate to superuser privileges by naming an arbitrary superuser role. Superuser proxy access requires explicit operator opt-in in `cassandra.yaml` plus an explicit per-role grant, keeping the escalation path auditable and intentional:

> ```sql
> -- ALL ROLES covers every non-superuser role, but NOT effective superusers:
> GRANT PROXY ON ALL ROLES TO proxy_svc;
>
> -- Requires proxy_superuser_enabled: true in cassandra.yaml:
> GRANT PROXY ON ROLE cassandra TO proxy_svc;
> ```

## New or Changed Public Interfaces

### CQL Changes

**New permission keyword:** `PROXY`

Added to the `permission` grammar production:

```bnf
permission ::= CREATE | ALTER | DROP | SELECT | MODIFY | AUTHORIZE | DESCRIBE | EXECUTE | UNMASK | SELECT_MASKED | PROXY
```

**New grant/revoke syntax (follows existing patterns):**

```sql
GRANT PROXY ON ALL ROLES TO <role>;
GRANT PROXY ON ROLE <target_role> TO <role>;
REVOKE PROXY ON ALL ROLES FROM <role>;
REVOKE PROXY ON ROLE <target_role> FROM <role>;
```

### Native Protocol Changes

None. The feature uses the existing custom payload mechanism which is already part of the native protocol specification. No protocol version bump required.

### Audit Log Schema Changes

A new optional field `executed_as` is added to audit log entries. When not proxied, this field is null/absent.

### JMX / Metrics

Two new metrics under the `Client` metric group:
- `ProxyExecuteRequests` (counter)
- `ProxyExecuteUnauthorized` (counter)

## Operational Implications

### Configuration

- Proxying as non-superuser roles requires no configuration changes and is gated by the `PROXY` permission — until `GRANT PROXY` is issued to a role, no non-superuser proxy execution is possible.
- Proxying as an effective superuser target is gated by the `proxy_superuser_enabled` guardrail in `cassandra.yaml`, which defaults to `false`. Operators who want to allow `GRANT PROXY ON ROLE <su>` and non-superuser `ProxyExecute` as effective superuser roles must explicitly set `proxy_superuser_enabled: true`.

### Migration

- **Upgrade from older version** — No impact. No new tables are introduced (permissions are stored in the existing `system_auth.role_permissions` table). No schema migration needed.
- **Downgrade to older version** - If the feature was not used yet, then no impact. If a PROXY permission had been granted it must either be revoked or manually deleted from the table prior to downgrading.
- **Existing roles** — Unchanged behavior. No role has `PROXY` permission unless explicitly granted.
- **Existing audit log consumers** — The `user` field retains its existing meaning. The new `executed_as` field is additive.

### Operational Procedures

Operators enabling proxy execution for the first time:

1. Create (or designate) the proxy service role: `CREATE ROLE proxy_svc WITH LOGIN = true AND PASSWORD = '...';`
2. Grant proxy permission: `GRANT PROXY ON ALL ROLES TO proxy_svc;` (or scope to specific roles)
3. Configure the proxy application to authenticate as `proxy_svc` and include `ProxyExecute` in request payloads.

Revoking proxy access:
```sql
REVOKE PROXY ON ALL ROLES FROM proxy_svc;
```

## Compatibility, Deprecation, and Migration Plan

- **Fully backward compatible** — No existing behavior changes. No new tables, no schema migrations, and no required config file changes (`proxy_superuser_enabled` defaults to `false`).
- **Native protocol compatible** — Custom payloads are already supported in protocol v4+. No version bump.
- **Driver compatible** — All existing CQL drivers support custom payloads. No driver changes are required to use this feature (applications set the payload directly).
- **DSE compatible** — The `ProxyExecute` custom payload key matches DSE's convention, enabling ecosystem tooling compatibility.
- **Inter-node communication** — Not affected. Proxy execution is resolved at the coordinator; replica communication uses standard messaging.
- **Rolling upgrade** — During a mixed-version rolling upgrade, requests with `ProxyExecute` that land on old-version coordinators will have the custom payload ignored (existing behavior for unrecognized custom payload keys). Operators should complete the rolling upgrade before enabling proxy execution in production.

## Test Plan

- Fuzz testing: testing allowed and unallowed users
- Stateful testing: how we handle when roles / permissions change over time

## Timeline

TBD — dependent on community discussion and shepherd assignment.

## Rejected Alternatives

### New IResource type (ProxyResource)

Creating a dedicated `ProxyResource` (e.g., `GRANT EXECUTE ON PROXY TO role`) was considered. This would introduce a new resource type that models the same underlying object (a role) under a different name. The `ROLE` resource already exists and supports hierarchical permissions. Adding `PROXY` as a permission on `ROLE` is simpler, requires less implementation work, and provides per-user scoping for free via the existing hierarchy (`ALL ROLES` vs `ROLE <name>`).

### Role option (PROXY = true)

Making proxy capability a boolean role option (e.g., `CREATE ROLE svc WITH PROXY = true`) was considered. This is a dead-end: it provides no per-user scoping (binary on/off), hides authorization relationships outside the permission system (invisible to `LIST PERMISSIONS`), and would require bolting on GRANT/REVOKE syntax later anyway when per-user scoping is needed.

### Protocol version bump / new frame fields

Adding a first-class "execute as" field to the native protocol was considered. This would require a protocol version bump, driver updates across all languages, and coordination with the broader driver ecosystem. The custom payload mechanism already exists, is supported in protocol v4+, and all maintained drivers support it. The cost of a protocol change is not justified when the existing mechanism is sufficient.

### CQL grammar changes (EXECUTE AS statement)

Adding an `EXECUTE AS <role>` CQL statement (as DSE does for session-level proxy) was considered. This CEP specifically targets per-request proxy execution. A CQL statement would require session state management and is more naturally suited to sticky/session-level proxy — a future extension, not the initial scope.

### Per-query CQL clause (WITH EXECUTE AS)

Embedding the proxy identity in CQL syntax (e.g., `SELECT ... WITH EXECUTE AS 'alice'`) was considered. This would require CQL grammar changes for every statement type, is not extensible, and conflates the transport mechanism with the query language.

## Future Extensions

The following are explicitly out of scope for this CEP but are natural evolutions of the proxy execution design:

### Sticky Session Proxy (PROXY.LOGIN)

A session-level variant where the proxy switches identity for the lifetime of a connection. This maps to DSE's `PROXY.LOGIN` permission and `EXECUTE AS` statement. It would require a separate permission (or a `PROXY.LOGIN` sub-permission) and connection-level state tracking.

### Token-Based Request Signing

Cryptographic proof that the end-user authorized the request — e.g., the proxy forwards a signed JWT or request hash produced by the end-user's private key. This eliminates the "fully trusted proxy" assumption and protects against compromised proxy services. It requires mTLS infrastructure, key management, and token validation logic, making it a significantly larger effort suited to a follow-up CEP.

This work is planned but requires changes to client code, and possible CQL protocol level changes, so was intentionally left as a follow up CEP to hardness proxy security work.

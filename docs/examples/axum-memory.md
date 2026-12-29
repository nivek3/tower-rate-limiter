# Axum with nested policies

Every request first passes through `global-limit` (10 requests per peer IP per 60 seconds).
Only auth routes check the IP allowlist. Allowlisted peers skip `auth-limit` (3 requests per IP
per 60 seconds). Both `IpKeyExtractor` and the allowlist read the peer IP from `ConnectInfo<SocketAddr>`.

```mermaid
%%{init: {"themeVariables": {"fontSize": "10px"}, "flowchart": {"curve": "basis", "useMaxWidth": false, "padding": 5, "nodeSpacing": 15, "rankSpacing": 20}}}%%
flowchart TD
    request["Request"] --> global["global-limit"]
    global -- "Rejected" --> rejected["429 Too Many Requests"]
    global -- "Allowed" --> auth_route{"Auth route matched?"}
    auth_route -- "No" --> global_response["Handler response<br/>Global fields only"]
    auth_route -- "Yes" --> allowlisted{"Peer IP allowlisted?"}
    allowlisted -- "Yes" --> global_response
    allowlisted -- "No" --> auth["auth-limit"]
    auth -- "Rejected" --> rejected
    auth -- "Allowed" --> auth_response["Handler response<br/>Auth and global fields"]

    classDef entry fill:#ede9fe,stroke:#8b5cf6,color:#3b0764,stroke-width:2px
    classDef decision fill:#fef3c7,stroke:#f59e0b,color:#78350f,stroke-width:1.5px
    classDef policy fill:#dbeafe,stroke:#3b82f6,color:#172554,stroke-width:1.5px
    classDef success fill:#dcfce7,stroke:#22c55e,color:#14532d,stroke-width:1.5px
    classDef danger fill:#ffe4e6,stroke:#f43f5e,color:#881337,stroke-width:1.5px

    class request entry
    class allowlisted,auth_route decision
    class global,auth policy
    class global_response,auth_response success
    class rejected danger
```

```sh
cargo run --example axum_memory --features axum,memory
```

The server listens on `http://127.0.0.1:3000`.

## Complete source

```rust,ignore
{{#include ../../examples/axum_memory.rs}}
```

The allowlisted address `127.0.0.1` still consumes global quota on `/auth/login` and receives
the global rate-limit fields, just as on `/health`. Other peers face both limits on `/auth/login`.
If `auth-limit` rejects a request, the global charge is not refunded.

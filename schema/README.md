# Schema

This directory holds the Cloud Spanner DDL that serves as the sole contract between the Go control plane (`controlplane/`) and the Python agent SDK (`sdk/`).

- Place migrations in `migrations/` named `0001_<name>.sql`, `0002_<name>.sql`, and so on, applied in lexical order.
- No DDL exists yet; task **M0.1** in [tasks/m0-foundations.md](../tasks/m0-foundations.md) adds the initial schema and documents every object here.
- Any migration added or changed here must update this README and any affected Go and Python code in the same commit.

---
name: hacos-mesh
description: Operate local Hacos Control Mesh, sessions, IM bridge rules, and delivery receipts via the `hacos` CLI and UDS/HTTP endpoints.
---

# Hacos Mesh Skill

Use the `hacos` CLI (`apps/hacos-cli`) against a running `hacosd` daemon (`$HACOS_HOME/state/daemon.json` and `$HACOS_HOME/state/mesh.sock`):

- Inspect status & local external adapters: `hacos mesh status` / `hacos mesh discover`
- Inspect routing topology: `hacos mesh topology`
- Queue or steer an internal session: `hacos mesh send --session-id <ID> --text "..." --busy-policy queue`
- Queue or steer a discovered external instance: `hacos mesh send --instance-id <INSTANCE_ID> --session-id <SESSION_ID> --text "..." --busy-policy queue`
- Read conversation context & rules: `hacos mesh read --conversation-id <ID>` / `hacos mesh rules --target-key <KEY>`
- Reply or complete delivery leases: `hacos mesh reply --reply-context-id <ID> --text "..."` / `hacos mesh complete --delivery-id <ID>`
- Expose MCP tools over stdio: `hacos mcp serve`

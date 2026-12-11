---
name: a4mc-host
description: Compose Adapters for Message Channels dialects in a Rust host — pass the CustodyPort and LanePort explicitly to each channel instance, then run each dialect's channel loop against the normalized contract.
---

# a4mc host mode

Embed `a4mc` and the `a4mc-<channel>` dialects the product serves;
pass the two ports explicitly to each channel instance and run the
channel loops. No process-wide port registry exists.

## When to use

- The host wants message channels reaching its local agent work
  through one normalized contract: inbound updates, outbound sends with
  idempotency keys, delivery receipts.
- The host owns token custody, agent admission and pairing approval —
  the adapters only render those decisions.

## Canonical calls

```rust
let custody = Arc::new(MyCustody);        // impl CustodyPort: channel_token(&ChannelId)
let lane = LanePort::new(scan_targets, conversation_list, open_or_resume, dispatch);

let transport = a4mc_telegram::live_transport(custody.as_ref(), None)?;
let store = a4mc_telegram::BindingStore::open_in(&dir)?;     // per-chat pairing/bindings
let identity = a4mc_telegram::run_channel_loop(transport, store, lane, config)?;
```

`RuntimeConfig` carries `poll_timeout_secs`, `worker_count`,
`max_admitted`, `turn_deadline`, `max_poll_failures`, the shared `stop`
flag and `on_started` — the host's readiness hook invoked once after
the Bot API handshake. The loop runs until `stop` and returns the bot
identity it served under.

## Rules that keep the contract

- `CustodyPort::channel_token` decides where tokens live (keyring, file,
  vault) and whether the caller may have them; `Ok(None)` means custody
  holds no token for the channel — configuration, not an error.
- Ports are explicit constructor/loop inputs: custody and lane state are
  instance-scoped, and two channel instances in one process may use
  different implementations without interference.
- `SecretToken` has no `Serialize` and a redacted `Debug` — tokens
  travel only from the custody port to the transport that consumes
  them.
- Channel identity (`ChannelUser`, `ChannelChat`, `ChatKind`) is what
  the platform asserts; mapping it to a host principal is host policy,
  never the adapter's.

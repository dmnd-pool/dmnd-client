# DMND Stratum V2 Client — Getting Started Guide

For local mining integration tests, use the [Docker runner](tests/README.md), which
includes the TP simulator and cpuminer binaries.

## 1. Introduction

This guide walks you through setting up the DMND Stratum V2 Client and connecting it to the DMND pool. When you're done, you will have a fully functional Stratum V2 mining setup with **Job Declaration** — meaning *you* build your own block templates from your own Bitcoin node, instead of the pool deciding which transactions you mine.

**Your ASICs do not need to support Stratum V2.** The DMND Client accepts standard Stratum V1 connections from your miners and handles the SV2 protocol to the pool. Any stock-firmware miner works.

### How the pieces fit together

```
┌─────────┐  SV1 (stratum+tcp)  ┌──────────────┐   SV2 + Job Declaration   ┌───────────┐
│  ASICs  │ ──────────────────► │ DMND Client  │ ────────────────────────► │ DMND Pool │
└─────────┘       :32767        └──────┬───────┘          :20000           └───────────┘
                                       │ templates
                                ┌──────┴───────┐    IPC     ┌──────────────┐
                                │    sv2-tp    │ ◄────────► │ Bitcoin Core │
                                │ (Template    │  (unix     │  (your node) │
                                │  Provider)   │   socket)  └──────────────┘
                                └──────────────┘
                                     :8336
```

### Default ports

| Component | Port | Direction | Notes |
|---|---|---|---|
| sv2-tp (Template Provider) | 8336 | local only | DMND Client connects to it |
| DMND Client (stratum) | 32767 | LAN | Point your miners here |
| DMND Client (tx API) | 3001 | local only | Optional — see Section 7. **Do not expose publicly** |
| DMND Pool | 20000 | outbound | Client → pool |

Your firewall only needs to allow **outbound** connections to the pool, and LAN access from your miners to port 32767. Nothing here requires inbound internet access.

### System requirements

- Release binaries are published for multiple platforms and architectures — grab the one matching your system from the releases page, or build from source (see [Note B](#notes))
- A machine capable of running a Bitcoin node — a **pruned node works fine**. 4 GB+ RAM recommended. See [Note A](#notes)
- Bitcoin Core **v30 or later** with multiprocess/IPC support

## 2. What You Need Before Starting

To mine with the DMND pool you first need a **DMND token**. Complete the registration form at https://join.dmnd.work and wait for our confirmation email — it contains your token (an alphanumeric string you'll use in Section 4). If you don't see the email, check your spam folder before contacting support.

## 3. Enable Job Declaration Support

Job Declaration is the key Stratum V2 feature that lets miners build their own block templates, improving decentralization, censorship resistance, and latency. To use it, you run two components on your own infrastructure:

1. **Bitcoin Core** (v30+) with IPC enabled — your own node.
2. **Stratum V2 Template Provider (`sv2-tp`)** — a separate binary that connects to Bitcoin Core via IPC and serves block templates to the DMND Client.

Follow the setup instructions in the sv2-tp README — it covers both running Bitcoin Core with IPC enabled and running the Template Provider, and is always up to date:

**https://github.com/stratum-mining/sv2-tp#readme**

The Template Provider listens on port **8336** by default — you'll need that in the next section.

**✅ Verify:** the sv2-tp log should show a successful IPC connection to Bitcoin Core and new templates being generated as blocks arrive.

### Dashboard

The client serves a local dashboard at `http://127.0.0.1:3001` (set the port with `--api-server-port`). It shows pool and miner status and the block templates sv2-tp is offering, and lets you ask bitcoind to prioritise a transaction. In its **Template rule** card, above the block templates, you choose in advance which transactions your node puts in its templates (see [Auto declare policy](#auto-declare-policy)). The client then declares every new template automatically, so you do not pick a template each time. Click a template to see its transactions and the strictest rule that it follows. It opens in a browser on start; set `HEADFUL=false` to stop that.

Use the sidebar to open the **mempool.space accelerations** or **RSK merge mining** page. Both need the client's `API_TX_TOKEN`.

- **mempool.space accelerations:** This page shows the accelerated transactions the client has fetched from mempool.space.
- **RSK merge mining:** This page shows whether merge mining is running and how many RSK candidates your miners have found. A candidate is a proof that meets the RSK target; the bridge collects them and sends them to RSK.

The RSK page refreshes every five seconds, the accelerations page every thirty. Neither refreshes while you are looking at another page or another tab.

## 4. Run the DMND Client

### 4.1 Download the DMND Stratum V2 Client

Download the release binary for your platform from:

https://github.com/dmnd-pool/dmnd-client/releases

#### Signatures and verification

Each release includes `sha256-checksums.txt`, which you can use to confirm that your downloaded binary is byte-for-byte identical to the published release artifact.

Each binary also has a detached Minisign signature that verifies it as an authentic DMND release. Download the binary and its `.minisig` file, then verify the signature using [`release-signing.pub`](release-signing.pub), replacing the filename as needed:

```bash
minisign -Vm dmnd-client-linux -x dmnd-client-linux.minisig -p release-signing.pub
```

Automatic updates perform signature verification before installing a new binary.


Make the binary executable and run it:

```
chmod +x dmnd-client
TOKEN=<DMND-token> ./dmnd-client -l info -d <hashrate> --tp-address="127.0.0.1:<port>"
```

Where:

- `<DMND-token>` — the token you received by email during registration (Section 2).
- `<port>` — the Template Provider port (default **8336**).
- `<hashrate>` — the hashrate of the **least powerful machine** that will connect to this client. As a rule of thumb: use `250T` if your miners connect directly, or `20P` if you connect aggregator proxies. This only seeds the starting difficulty; the dynamic difficulty adjustment algorithm handles the rest.

Example (miners connecting directly):

```
TOKEN=abc123 ./dmnd-client -l info -d 250T --tp-address="127.0.0.1:8336"
```

**✅ Verify:** the client log should show a successful connection to the Template Provider and to the DMND pool, and templates being declared.

> **Building from source instead?** See [Note B](#notes).

### Configuration precedence

Every setting in this guide can be provided three ways, with the following precedence (highest wins):

1. CLI flags (e.g. `--api-base-url`)
2. `config.toml`
3. Environment variables (e.g. `API_BASE_URL`)

### 4.2 Endpoint configuration (optional)

By default, the client discovers pool addresses from the dashboard API and sends worker telemetry to the same API. You only need this section if you run behind a private gateway, proxy, or custom deployment.

- **Dashboard API base URL:** `--api-base-url` / `api_base_url` / `API_BASE_URL` / `DMND_CLIENT_API_BASE_URL`. Provide the base URL only; the client appends `/api/pool/urls` (pool discovery) and `/api/worker/entry` (telemetry).
- **Direct pool addresses:** `--pool-address` (repeatable) / `pool_addresses` / `POOL_ADDRESSES` / `POOL_ADDRESS` / `DMND_CLIENT_POOL_ADDRESSES`. When set, the client skips dashboard pool discovery and connects directly.

Example `config.toml`:

```toml
api_base_url = "https://api.example.com"
pool_addresses = ["pool-a.example.com:20000", "pool-b.example.com:20000"]
```

Example environment variables:

```
TOKEN=<DMND-token> \
API_BASE_URL=https://api.example.com \
POOL_ADDRESSES=pool-a.example.com:20000,pool-b.example.com:20000 \
./dmnd-client -l info -d 250T --tp-address="127.0.0.1:8336"
```

### Mining token

The client sends the current DMND token in `OpenExtendedMiningChannel.user_identity`
for mining and in `AllocateMiningJobToken.user_identifier` for job declaration.
The token can use up to 255 bytes.

### Miner coinbase tag

The coinbase tag defaults to `/DMND/<miner_name>/`. Set `--miner-name` (or `miner_name` in
`config.toml`, or `MINER_NAME`) to provide the name. The prefix defaults to `/DMND/` and can be
overridden with `--tag-prefix`, `tag_prefix` in `config.toml`, or `TAG_PREFIX`. For example,
`--tag-prefix "/POOL/" --miner-name alice` produces `/POOL/alice/`.

### 4.3 RSK merge mining

See [MERGE_MINING.md](MERGE_MINING.md) for the proxy design, safety model, complete bridge HTTP
contract, RskJ proof format, byte-order rules, and a bridge conformance checklist.

RSK merge mining requires Job Declaration mode (`--tp-address`), a Template Provider that honors
the advertised coinbase-output allowance, RskJ, and the `demand-rsk-op-return-bridge` service from
the adjacent DEMAND repository. The client reserves 100 additional serialized coinbase-output
bytes when it advertises capacity to the Template Provider. If that reservation or an RSK
operation fails, the original Bitcoin template and Bitcoin share paths remain authoritative.

Before an RSK proof can be queued, the client also enforces RskJ's raw-coinbase rule: the desired
payload must start at the last raw `RSKBLOCK:` marker and no more than 128 bytes may follow its hash
in the witness-stripped coinbase. It validates the prospective outputs plus locktime before
publishing the job, including markers that could be assembled across serialized field boundaries.

Configure a non-empty secret on the DMND client and run it with the Template Provider:

```sh
API_BIND_ADDRESS=127.0.0.1 \
API_SECRET=<shared-secret> \
TOKEN=<DMND-token> \
./dmnd-client -l info -d 250T --tp-address="127.0.0.1:8336"
```

RskJ's HTTP RPC configuration must enable both merge-mining work and the miner server:

```text
-Drpc.modules.mnr.enabled=true -Dminer.server.enabled=true
```

From `../demand/rust-backend`, run the bridge with the same secret:

```sh
DMND_CLIENT_API_SECRET=<shared-secret> \
DMND_CLIENT_OP_RETURN_URL=http://127.0.0.1:3001/api/coinbase/op-return \
DMND_CLIENT_FOUND_JOB_URL=http://127.0.0.1:3001/api/merge-mining/found-job \
RSK_RPC_URL=http://127.0.0.1:4444 \
cargo run -p demand-rsk-op-return-bridge
```

The companion bridge interoperates with this proxy but currently relies on the proxy and RskJ for
some proof-coherence validation, and its pending proof retry queue has no hard item cap. See the
production validation and bounded-state requirements in
[MERGE_MINING.md](MERGE_MINING.md#5-byte-order-and-proof-validation) when building or hardening a
bridge across a separate trust boundary.

The bridge posts each atomic RSK payload/target pair to the first endpoint and destructively polls
proof candidates from the second. The client keeps at most 32 proof candidates in memory and drops
the oldest candidate on overflow; no merge-mining queue operation blocks Bitcoin share handling.
Merge mining never lowers a miner's normal Bitcoin difficulty. The bounded MM observer evaluates
every authenticated, structurally valid share the miner submits before normal Bitcoin-difficulty
filtering. If the RSK target is easier than the miner's assigned target, however, the ASIC does not
report every RSK-only hash and those unreported hashes cannot be observed. This intentional
stability-first policy avoids increasing miner traffic or changing Bitcoin difficulty.

Run the bridge and DMND client as separate supervised processes. A bridge crash or restart must not
restart the DMND client. Whenever the DMND client process restarts, restart the bridge after the
client API is healthy so the bridge reposts the current RSK work. Pool or Job Declaration
reconnects inside the same DMND client process retain the desired pair. Synchronize the client and
bridge hosts to UTC with NTP or chrony because proof expiration uses the client's
`observed_at_unix_ts` value.

The merge-mining endpoints use a shared secret in request data and do not provide TLS. Keep the API
on a trusted network or place it behind an authenticated TLS reverse proxy and firewall; do not
expose port 3001 directly to the Internet.

### 4.4 Run with Docker (optional)
The `latest` tag is the newest stable release with a published image. To build the image yourself, run `docker build -t dmndcorp/dmnd-client .` in the repository folder.

**Linux (Intel/AMD or ARM):**

```
docker run -d --name dmnd-client --restart unless-stopped --network host -e TOKEN=<DMND-token> -e API_BIND_ADDRESS=127.0.0.1 dmndcorp/dmnd-client -d 250T --tp-address=127.0.0.1:8336
```

- `--network host`: the container uses the network of the computer. `127.0.0.1:8336` is sv2-tp, and miners connect to port 32767 of the computer.
- `API_BIND_ADDRESS=127.0.0.1`: the dashboard at `http://127.0.0.1:3001` is available only on this computer.

**macOS (Apple Silicon or Intel) with Docker Desktop:**

```
docker run -d --name dmnd-client --restart unless-stopped -p 32767:32767 -p 127.0.0.1:3001:3001 -e TOKEN=<DMND-token> dmndcorp/dmnd-client -d 250T --tp-address=host.docker.internal:8336
```

- `host.docker.internal` is the Mac. In the container, `127.0.0.1` is the container itself.
- `-p 32767:32767`: miners connect to port 32767 of the Mac.
- `-p 127.0.0.1:3001:3001`: the dashboard at `http://127.0.0.1:3001` is available only on this Mac. Do not set `API_BIND_ADDRESS` here: Docker can send port 3001 to the client only if the client listens on all addresses in the container.

**Windows:** run the tools inside WSL, install Docker Engine inside WSL, and use the Linux
command. Docker Desktop for Windows is not tested.

**sv2-tp on a different computer:** use the command for your platform, and change only `--tp-address=<template-provider-ip>:8336`.

Configuration and files:

- The client runs as user ID 1000 in the folder `/home/dmnd`. To use a `config.toml`, mount it at `/home/dmnd/config.toml`, for example `-v "$PWD/config.toml:/home/dmnd/config.toml:ro"`. The client ignores the file and shows no error if the file is not at this path, if user ID 1000 cannot read it, or if it has a TOML syntax error.
- With `FILE_LOGGING=true`, the client writes logs to `/home/dmnd/logs`. To keep the logs, mount a folder at this path that user ID 1000 can write to.
- The image sets `HEADFUL=false` and `AUTO_UPDATE=false`. A `config.toml` has priority over these variables (see [Configuration precedence](#configuration-precedence)). Do not set `auto_update = true` in it: in a container the update cannot replace the binary, and the client logs an error.
- To update the client, pull a new image tag and create the container again.

Publishing (maintainers): the Docker jobs run after the existing Release workflow creates the
GitHub release. They need the repository secrets `DOCKERHUB_USERNAME` and `DOCKERHUB_TOKEN`.
Missing Docker settings stop the Docker jobs; they do not stop the existing release jobs.
The workflow updates `latest` one release at a time.

## 5. Connect Your Miners

With Bitcoin Core, sv2-tp, and the DMND Client all running, point your ASICs at the machine running the DMND Client:

```
stratum+tcp://<dmnd-client-machine-ip>:32767
```

- **URL:** the LAN IP of the machine running the DMND Client, port **32767** (default).
- **Password:** your DMND token.
- **Username / worker name:** anything you like, or leave empty.

This is a standard Stratum V1 connection — no special firmware needed. The client handles all SV2 communication with the pool.

**✅ Verify:** miners should connect almost immediately. Expect the first shares to be accepted **within about 6 minutes** of the miner submitting its first share — this is normal, not a fault.

## 6. Track Hashrate and Earnings

Track hashrate and earnings on the DMND dashboard:

https://dashboard.dmnd.work

Log in with the credentials you used during registration.

> Hashrate statistics are averaged over time — the dashboard typically reflects your full hashrate well within the first hour after your miners connect. A low reading right after connecting is normal.

## 7. Prioritize Transactions (optional)

The DMND Client can expose an API endpoint that asks your Bitcoin Core node to prioritize a transaction for block template selection (via the `prioritisetransaction` RPC).

> **Priority ownership:** Do not manually prioritize a txid while it is present in the mempool.space accelerator feed. If a txid has a fee delta from both sources, a restore takes out both fee deltas, but it does not take out a change that you made to that txid with `bitcoin-cli`.

There is no global fee-delta setting. Manual fee deltas are supplied per API request, while mempool.space fee deltas come from the accelerator feed.

The feature is enabled **only when all** of the following are configured:

| Setting | CLI flag | config.toml | Env var | Description |
|---|---|---|---|---|
| RPC URL | `--rpc-url` | `rpc_url` | `RPC_URL` | Bitcoin Core RPC, e.g. `http://127.0.0.1:8332` |
| RPC user | `--rpc-user` | `rpc_user` | `RPC_USER` | Bitcoin Core RPC username |
| RPC password | `--rpc-pwd` | `rpc_pwd` | `RPC_PWD` | Bitcoin Core RPC password |
| API token | `--api-tx-token` | `api_tx_token` | `API_TX_TOKEN` | Bearer token required by this API |

Background transaction prioritization runs in production and local mode. It remains disabled in
staging and testnet3 mode.

> **Startup reset:** Whenever all four settings are configured, the client resets every non-zero fee delta currently reported by Bitcoin Core to zero at startup. This reset runs in every environment, including staging, testnet3, and local. If this reset fails, the [Auto declare](#auto-declare-policy) task finishes it after your node has loaded its mempool.

> **Security:**
> - The tx API (default port **3001**) should never be exposed to the public internet. Bind it to localhost or protect it behind your own gateway.
> - `config.toml` stores RPC credentials in plaintext — restrict file permissions (`chmod 600 config.toml`).
> - Treat `API_TX_TOKEN` like a password.

Example environment variables:

```
TOKEN=<DMND-token> \
RPC_URL=http://127.0.0.1:8332 \
RPC_USER=<bitcoin-rpc-user> \
RPC_PWD=<bitcoin-rpc-password> \
API_TX_TOKEN=<api-token> \
./dmnd-client -l info -d 250T --tp-address="127.0.0.1:8336"
```

Example `config.toml`:

```toml
rpc_url = "http://127.0.0.1:8332"
rpc_user = "<bitcoin-rpc-user>"
rpc_pwd = "<bitcoin-rpc-password>"
api_tx_token = "<api-token>"
```

### Using the API

Prioritize a transaction by txid and fee delta:

The `<fee-delta>` value is a signed virtual fee adjustment in satoshis. It affects template selection on your node but does not spend funds. The client refuses a request that makes the total of the fee deltas that you set with this API for the transaction 10,500,000 BTC or more, positive or negative. A larger value could hide an [Auto declare](#auto-declare-policy) hold-back.

```
curl -X POST \
  -H "Authorization: Bearer <api-token>" \
  "http://127.0.0.1:3001/api/tx/prioritize/<txid>/<fee-delta>"
```

Restore a transaction's DMND-managed fee delta to zero and remove it from the client's local ownership stores:

```
curl -X POST \
  -H "Authorization: Bearer <api-token>" \
  "http://127.0.0.1:3001/api/tx/prioritize/restore/<txid>"
```

List all transactions currently prioritized in Bitcoin Core:

```
curl \
  -H "Authorization: Bearer <api-token>" \
  "http://127.0.0.1:3001/api/tx/prioritized"
```

The response is the result of Bitcoin Core's `getprioritisedtransactions`, divided by ownership. Transactions that the [Auto declare policy](#auto-declare-policy) holds back, and that are in neither of these stores, are reported as `declaration_policy`. Transactions absent from all of these are reported as `unknown`. Each category is keyed by txid; `modified_fee` is present only for transactions currently in the mempool:

```json
{
  "success": true,
  "message": null,
  "data": {
    "mempool_space": {
      "<accelerated-txid>": {
        "fee_delta": 100000,
        "in_mempool": true,
        "modified_fee": 110000
      }
    },
    "manually_prioritized": {},
    "declaration_policy": {},
    "unknown": {}
  }
}
```

The API server port defaults to **3001** and can be changed with `--api-server-port`, `api_server_port`, or `API_SERVER_PORT`.

If the prioritization configuration is incomplete, these endpoints are disabled: the client logs that transaction prioritization is not enabled and the endpoints return `503 Service Unavailable`.

### Auto declare policy

The **Auto declare** policy sets which transactions your node puts in the templates that it builds. sv2-tp builds every template from your node, so the client applies the policy in your node with `prioritisetransaction`. A **hold-back** is a fee delta of −21,000,000 BTC (in satoshis). Your node then does not put the transaction, or a transaction that spends it, in a template.

This fee delta is virtual. It changes only the choice of your node. No funds move, and other nodes do not see it.

| Policy | API value | What your node does |
|---|---|---|
| Highest fees (default) | `highest_fees` | Bitcoin Core chooses: the highest fee rate first. The client changes nothing. |
| No inscriptions | `no_inscriptions` | Holds back transactions that have an ordinals inscription in a tapscript. A tapscript is the script that a taproot input runs when it spends with a script, as ord reads it. |
| No data | `no_data` | Holds back transactions that have an inscription, an OP_RETURN output or a bare multisig output. |

Set the policy in the dashboard or with the API (see below). The client always starts with Highest fees. It does not keep a change after a restart.

The policies other than Highest fees need the four settings in the table above (`RPC_URL`, `RPC_USER`, `RPC_PWD` and `API_TX_TOKEN`). Without them, the client accepts only Highest fees. The policies never hold back a transaction that you or mempool.space prioritised with a positive fee delta. A positive fee delta that you set with `bitcoin-cli` is also a prioritisation. The policies also never hold back the unconfirmed parents of a prioritised transaction, because your node puts a transaction in a block only together with its parents (child pays for parent). The policies hold back only a transaction that has no fee delta in your node. The client changes only the fee deltas that it applied itself. It does not change a fee delta that you set with the API or with `bitcoin-cli` after the start, except when it finishes the reset at start (see "Things to know").

Do not take out a hold-back with `bitcoin-cli`. If the transaction also has a fee delta that you set with `bitcoin-cli`, the client does not see that the hold-back is gone. When it releases the hold-back, it then adds +21,000,000 BTC to the fee delta of the transaction. To get a held-back transaction into your blocks, prioritise it.

The client applies a policy with a background task:

1. With a policy other than Highest fees, the task reads the fee deltas of your node every 30 s. It also runs at once when you change the policy, and when you or mempool.space prioritise a transaction.
2. The task gets the next block of your node (`getblocktemplate`) and holds back each transaction that breaks the policy. It does this again after 6 s, until the next block of your node follows the policy.
3. The task removes a hold-back when the policy does not need it, when the transaction leaves the mempool, or when you or mempool.space prioritise the transaction or a transaction that spends it. When you change the policy, the task keeps the hold-backs that the new policy also needs.
4. The task waits 10 s after each new block. This prevents extra load on your node while it builds the first template for the block.
5. When your node starts, it loads `mempool.dat` and the fee deltas in that file. The task changes nothing until your node has loaded that file.

> **When the change shows:** In the same block, sv2-tp sends a new template only when the real fees go up by `-sv2feedelta`. The policies other than Highest fees lower the real fees. Thus the change usually shows in the templates from the next block. After you set one of these policies, the dashboard shows a notification that the policy starts at the next block.

> **Things to know:**
> - The policies other than Highest fees put fewer fees in your templates. A block that you find pays less.
> - The client declares every template that sv2-tp sends. A transaction that arrives between two task runs can be in a template. The task holds it back in its next run, but the template stays in use until sv2-tp sends a new one. In the same block, sv2-tp does that only when the real fees go up by `-sv2feedelta`, which can take most of the block.
> - The task checks only the transactions in the next block of your node. When your mempool has more than one block of transactions and a new block arrives, sv2-tp puts the transactions that did not fit in the last block into the first template for the new block. The task has not checked them yet, so this template can break the policy. The task holds them back in its first run after the 10 s wait, but this template also stays in use until sv2-tp sends a new one. The block size that sv2-tp uses can also be a little different from that of `getblocktemplate`, so a transaction at the end of a template can get in without a check.
> - The task adds work for your node every 6 to 30 s: a `getblocktemplate` call, and a `getmempoolancestors` call for each prioritised transaction.
> - When the mempool of your node is full, your node removes held-back transactions first.
> - When bitcoind restarts, it does not load held-back transactions, or the transactions that spend them, back into its mempool, because the fee of a held-back transaction with its hold-back is below the minimum relay fee. The client then removes their hold-backs. These transactions come back only when a peer or a wallet sends them again.
> - Bitcoin Core 29 and later does not accept a fee delta for a transaction that has a dust output (ephemeral dust). The policies cannot hold back such a transaction. While one of them breaks the policy, the task runs every 30 s.
> - Bitcoin Core compares a replacement (RBF) with the fee and the fee delta of the transaction that it replaces. Thus your node accepts a replacement of a held-back transaction that pays a very small fee, and removes the held-back transaction from its mempool.
> - Bitcoin Core keeps fee deltas after a restart (`mempool.dat`). The client removes its own fee deltas when it stops normally, and it resets all fee deltas when it starts. The reset at start can fail, or it can run before your node has loaded `mempool.dat`, for example when your node and the client start at the same time. Then, after your node has loaded that file, the task finishes the reset one time: it sets each fee delta back to the sum of the fee deltas that you and mempool.space applied with the client in this run. In this case only, the client cannot tell the fee deltas in `mempool.dat` from a fee delta that you set with `bitcoin-cli` before the task finishes the reset, so it also resets yours.
> - Bitcoin Core writes `mempool.dat` only when it stops normally. If bitcoind crashes while the client runs, it loads the file of its last normal stop. That file can bring back hold-backs that the client removed after that stop. The client cannot tell these hold-backs from a fee delta that you set with `bitcoin-cli`, so it keeps them. Restart the client to reset them.

To set the policy through the API (`highest_fees` needs no bitcoind RPC; the other policies return `503 Service Unavailable` without it):

```
curl -X POST \
  -H "Authorization: Bearer <api-token>" \
  -H "Content-Type: application/json" \
  -d '{"policy": "no_inscriptions"}' \
  "http://127.0.0.1:3001/api/declaration-policy"
```

`GET /api/templates/recent` reports the policy in `policy`. Each template has `followed_policy`: the strictest policy that all the transactions of the template follow. It is `null` until the client has checked the template.

## 8. Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| sv2-tp can't connect to Bitcoin Core | IPC not enabled, or custom datadir | Follow the sv2-tp README setup exactly; check the socket path |
| DMND Client can't reach Template Provider | Wrong `--tp-address` or sv2-tp not running | Confirm sv2-tp is listening on 8336 (`ss -tlnp \| grep 8336`) |
| DMND Client in Docker can't reach Template Provider | Wrong command for the platform: in a container, `127.0.0.1` is the container | Linux: use `--network host`. macOS: use `--tp-address=host.docker.internal:8336` (Section 4.4) |
| Client stops at start with "TP address ... is not valid" | `--tp-address` has no port, the port is not a number from 1 to 65535, the host name has a space, or an IPv6 address has no brackets | Use the format `host:port`, for example `127.0.0.1:8336` or `[::1]:8336` |
| Client runs but no templates | Bitcoin Core still syncing | Wait for full sync (`bitcoin-cli getblockchaininfo`) |
| Miner connects but no shares yet | Normal within the first ~6 min | Wait; first share acceptance takes about 6 minutes |
| Still no shares after 10+ min | Wrong token in password field, or `-d` far off | Re-check token; set `-d` to your least powerful machine (250T direct / 20P proxies) |
| Dashboard shows zero / low hashrate | Statistics lag | Give it up to an hour after connecting |
| tx API returns 503 | Prioritization config incomplete | All four settings in Section 7 must be set |

Still stuck? Reach out through the support channel listed in your registration confirmation email.

Happy mining!

## Notes

**Note A — Node disk requirements.** A pruned Bitcoin node needs only a few GB of disk and is fully sufficient for Job Declaration. A full archival node needs ~800 GB. Running a node is outside the scope of this guide — see the [Bitcoin Core documentation](https://bitcoincore.org/en/download/) for details.

**Note B — Building from source.** Install the Rust toolchain via [rustup](https://rustup.rs), clone the repository, and build a production binary with:

    cargo build --release

The binary is produced at `./target/release/dmnd-client` — use it exactly as shown in Section 4.1.

## Native SRI migration

The CLI uses [`roles_logic_sv2` 4.0.0](https://github.com/dmnd-pool/roles-logic/tree/95839819d259fedf80d69cbfba5eab4f7857c206).
The revision is `95839819d259fedf80d69cbfba5eab4f7857c206`. Cargo fetches this
library from Git. Its source is not copied into this repository.

Production uses `binary_sv2` 7.0.0, `codec_sv2` 7.0.0, `framing_sv2` 8.0.0,
`noise_sv2` 2.0.0, and `sv1_api` 6.0.0. The production dependency graph contains
no crates from the old DMND Stratum repository. The existing development
dependencies remain available to the independent mining test runner.

The SRI binary, codec, framing, and noise crates come from crates.io. The
client has no local source overrides for these dependencies.

`src/sv2_connection` connects the native SRI codec to Tokio TCP streams. Each
connection owns its handshake and encryption state. Messages in queues own
their data. Received frames retain their buffer owner until they are released,
including after a connection stops. Both connection tasks stop when either
side closes. Message and frame size queries do not serialize data or allocate
heap memory.

`src/share_accounter/protocol` contains the client-specific share-accounting
messages. It preserves extension ID 32, message IDs, field order, and payload
validation. Standard messages use the native SRI parser. The protocol types
come from the DMND share-accounting extension; the client does not keep a
separate copy of that dependency package.

Job Declaration uses transaction witness IDs, `PushSolution`, and the native
coinbase output constraints. Token and custom-job output lists include their
Bitcoin count field. Template output lists retain the separate count field.
Channel group changes pass to the translator. Share validation uses the native
Merkle-root helper after hashing the assembled coinbase.

Coinbase output limits use BIP141 signature-operation cost. A P2PKH output
reserves four units. Costs that do not fit the protocol field are rejected.
Each token is checked against both advertised limits. If either limit must
increase, the CLI retains the larger limits and restarts the mining session
with the same pool. The new template connection advertises those limits before
it uses a template. This prevents queued templates from using the earlier,
smaller reservation. Smaller tokens do not reduce the limits. Merge-mining
output space remains reserved.

The translator stores miner channels and extranonce prefixes in hash indexes.
Channel setup and removal use constant expected lookup time. Disconnects remove
both records. The native factory keeps the job, previous-hash, and group state;
the CLI uses the native version, target, and Merkle helpers to check shares.
This avoids the upstream factory's scan through all existing miner prefixes.
It also avoids per-miner job copies because SV1 miners use the existing job
broadcast. Unit tests compare channel assignments and share results with the
native factory, including serialized bytes and protocol rejections.

### Checks without the mining suite

Run these commands from the repository root:

```sh
rustfmt --edition 2021 src/lib.rs src/main.rs
cargo check --locked --lib --bin dmnd-client
cargo clippy --lib --bin dmnd-client --all-features -- -D warnings
cargo test --locked --lib -- --test-threads=1
cargo test --locked --bin dmnd-client
cargo test --locked --lib sv2_connection
cargo test --locked --lib protocol_tests
```

Library unit tests check message bytes, malformed payloads, invalid headers,
version rejection, channel assignments, and transaction selection. Transport unit tests also check encrypted frames, fragmented reads,
large messages, concurrent handshakes, authentication rejection, and connection
closure. The `native_transport_interface_roundtrip` unit test checks both
handshake roles, encrypted send and receive, frame conversion, headers,
payload access, and extension messages.

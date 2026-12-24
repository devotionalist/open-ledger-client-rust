# open-ledger-client-rust

[![ci](https://github.com/devotionalist/open-ledger-client-rust/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/devotionalist/open-ledger-client-rust/actions/workflows/ci.yml?query=branch%3Amain)

open-ledger 的 Rust 客户端，与 [open-ledger-client-go](../open-ledger-client-go) 同一套 quorum 规则。

Bookie 只存 entry。本库负责选 write quorum、等 Qa、fence coverage、向前读修并 CAS `CLOSED`。

`BookieAsync` 是 Callback API（投递 + 完成回调）；`Bookie` 是阻塞适配。`MemoryBookie` 供测试；`GrpcBookie`（`dial_bookie`）连 `openledgerd`，Async* 为主、同步方法直接实现 `Bookie`。

## Layout

```text
.
├── src/                 # ledgerclient 根 crate
├── proto/bookie/v1/     # 与 open-ledger 同步
├── src/bin/traffic.rs   # 持续写/读（k8s fault companion）
└── build.rs             # tonic 生成 stubs
```

## In-process

```rust
use std::collections::HashMap;
use std::sync::Arc;
use open_ledger_client::{Bookie, LedgerWriter, MemoryBookie, MemoryMetaStore, Quorum};

let nodes: Vec<MemoryBookie> = (0..3).map(|_| MemoryBookie::new()).collect();
let ids: Vec<String> = (0..3).map(|i| format!("b{i}")).collect();
let bookies: HashMap<String, &dyn Bookie> = ids
    .iter()
    .cloned()
    .zip(nodes.iter().map(|n| n as &dyn Bookie))
    .collect();
let metas = MemoryMetaStore::new();
let mut writer = LedgerWriter::create(
    &metas,
    &bookies,
    1,
    Quorum { e: 3, qw: 3, qa: 2 },
    ids,
    b"secret",
).unwrap();
writer.append(b"hello").unwrap();
writer.close().unwrap();
```

Pipeline（`submit` 投到共享 pipe 线程池发 write-set，避免每条 `spawn`；pending 未清空时换 ensemble 会失败）：

```rust
use std::sync::Arc;
use open_ledger_client::{bookie_refs, PipelineWriter, /* ... */};

let bookies: Arc<HashMap<_, Arc<dyn Bookie>>> = /* owned map */;
let mut w = PipelineWriter::create(&metas, bookies, /* ... */)?;
let id = w.submit(b"a")?;
w.confirm(id)?;
```

## gRPC (Callback API)

```rust
use open_ledger_client::{dial_bookie, Bookie, BookieAsync};

let b0 = dial_bookie("127.0.0.1:3181")?;

// Async (preferred on hot path)
b0.add_entry_async(ledger_id, entry_id, lac, payload, key, Box::new(|res| { /* Finish */ }));

// Sync Bookie surface (process edges / quorum helpers)
let bookies = HashMap::from([("bookie-0".into(), &b0 as &dyn Bookie)]);
```

## Continuous traffic (fault companion)

```bash
# port-forward three bookies, then continuous append/read (E=Qw=3,Qa=2)
cargo run --release --bin traffic -- \
  --addrs=127.0.0.1:13181,127.0.0.1:13182,127.0.0.1:13183 \
  --ids=bookie-0,bookie-1,bookie-2 \
  --duration=60s \
  --pipeline
```

## Tests

```bash
cargo test
```

## License

Apache-2.0

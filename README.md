# open-ledger-client-rust

open-ledger 的 Rust 客户端，与 [open-ledger-client-go](../open-ledger-client-go) / [open-ledger-client-java](../open-ledger-client-java) / [open-ledger-client-ts](../open-ledger-client-ts) 同一套 quorum 规则。

Bookie 只存 entry。本库负责选 write quorum、等 Qa、fence coverage、向前读修并 CAS `CLOSED`。

`Bookie` 是单 bookie 传输接口。`MemoryBookie` 供测试和进程内嵌入；连 `openledgerd` 的 RPC 实现该 trait 即可。

## Features

| 能力 | API |
|---|---|
| 同步写 | `LedgerWriter`（上一条 Qa 后才发下一条） |
| Pipeline 写 | `PipelineWriter`（`submit` / `confirm`；pending 时禁止换 ensemble，BK #4924） |
| Recover | `recover_ledger`（coverage + **RecoveryReadsFence** #2614） |
| 换 ensemble | `change_ensemble`；Writer 要求 `first == next` |

## Usage

```rust
use std::collections::HashMap;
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

Pipeline（pending 未清空时换 ensemble 会失败）：

```rust
use open_ledger_client::PipelineWriter;
// ...
let mut w = PipelineWriter::create(/* ... */)?;
let id = w.submit(b"a")?;
w.confirm(id)?;
w.change_ensemble(new_ensemble)?;
```

```bash
cargo test
```

## License

Apache-2.0

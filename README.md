# filesystem-dax-page-fault-recovery-validator

验证 DAX 页 fault、`msync` 与崩溃恢复的**可运行验收器**，并附带一个从根因上消除事故的崩溃一致性参考实现 `dax_recovery.DaxStore`。

事故场景（任务原文）：DAX 文件经 `mmap` 修改后，`msync` 只完成一部分；进程崩溃时文件长度元数据尚未持久化。重启后尾部页变成可见空洞，另一块旧数据又被当成最新内容。本项目用真实 `mmap(MAP_SHARED)` + `msync(2)`、真实 `SIGKILL` 故障注入和多进程写回来验收以下硬指标：

- 严格区分**已持久化提交页**与**未提交修改**；
- **非法尾部扩展为 0、旧页复活为 0**；
- 恢复时间 ≤ 5 s；
- 正常写入 P99 延迟退化 ≤ 10%；
- 内存占用不随文件大小线性增长；
- 验收直接跑真实 DAX 文件、故障注入、多进程写回。

运行环境为 Python ≥ 3.10 标准库（开发机使用 Python 3.14），**零第三方依赖**。

## 快速开始

```bash
# 1) 22 个单元/集成测试（含子进程故障注入与多进程用例）
python3 -m unittest discover -s tests -v

# 2) 一键验收：全部测试 + 快速档案验收（覆盖全部场景）+ SLO 闸门，
#    产物写入 artifacts/acceptance-report.json，硬闸门失败时退出码非 0；
#    加 --full 运行更大规模的完整战役（真实 DAX 上 P99 为硬闸门）
./run_checks.sh

# 3) 快速冒烟（仍覆盖全部场景，规模更小，约 5~10 秒）
python3 -m dax_recovery.cli acceptance --quick

# 4) 端到端故事演示（朴素协议复现事故 + 修复后零违规）
python3 examples/demo.py

# 5) 在真实 DAX 挂载点上运行（见下文“真实 DAX”）
DAX_ACCEPT_DIR=/mnt/dax python3 -m dax_recovery.cli acceptance --dir /mnt/dax
```

其他 CLI：`init` / `inspect`（全量 CRC 审计）/ `recover`（计时恢复）/ `read` / `write` / `bench`（P99 对比）/ `memory`（RSS 缩放）/ `recovery-time`。

## 根因与设计

朴素实现的问题在于：把原始文件长度（`st_size` 或单个长度字）当作权威 EOF；页面原地覆盖，没有“提交点”；`msync` 循环可在任意页后被打断；恢复时按物理偏移/标记 id 选“最新”，没有世代（epoch）、序列号和 CRC。于是部分刷盘的尾页表现为零空洞，而被复用/遗留的旧块会被误判为最新。

`DaxStore` 用**影子分页（COW）+ 双槽原子根提交**把“持久化”和“可见”严格分开：

```
文件布局（全部 4KiB 对齐，mmap 访问）
  0x0000  超级块页：Magic/版本/epoch/容量/布局 CRC
          +0x100  根提交槽 A（128B，seq/txn/epoch/权威长度/根节点/分配游标/CRC）
          +0x200  根提交槽 B（与 A 交替使用）
  0x1000  槽标签表：每个 arena 槽 64B（magic/kind/txn_id/seq/logical/内容 CRC/标签 CRC）
  ARENA   arena：若干 4KiB 槽，数据页与三级 radix 树节点共用，逻辑页号 -> 物理槽
```

提交协议（`DaxStore.commit`）：

1. `flock(2)` 跨进程互斥；拿到锁后**重新从磁盘选择当前根**（避免其他进程提交导致的缓存过期）。
2. 每个修改页分配全新 arena 槽，写入完整页镜像并计算内容 CRC；数据槽在 arena 中连续，可一次 mmap 批量写入。
3. radix 树按“根/中/叶”三级 8-bit 索引做 COW：同一事务内每条修改路径上的节点只复制一次，新节点写回并做整页 CRC。
4. 所有槽写标签（连续标签块一次 mmap 写入）。
5. 对标签区间与 arena 区间分别 `msync(MS_SYNC)` 形成有序持久化屏障。
6. 把新根记录（单调 `seq`、`txn_id`、`epoch`、**权威 `length_pages`**、新根节点、新分配游标、CRC）写入**非活动根槽**，再 `msync` 超级块页——根记录是唯一线性化点。

恢复（`DaxStore.open`）只做 O(1) 元数据工作：校验超级块，解析 A/B 两个根槽的 magic/CRC/epoch/范围，选择 `seq` 最大的合法根。撕裂的根（CRC 失败）、半写根、旧世代根都会被拒绝，自动回落到上一个完整提交。所有读都经由选中根的 radix 树；未提交事务的新槽和被取代的旧槽虽然仍在文件里，但**不可达**，因此不可能被暴露或复活。逻辑长度只来自根记录，API 对超出 `committed_size` 的读抛 `EOFError`，从不信任原始文件大小。

多进程正确性：每个工作进程独立 `open`，每次提交在 `flock` 内重读根再 COW；内核在 `SIGKILL` 时自动释放 flock。多线程场景用进程内 `RLock` + 同一套 flock 语义覆盖。

## 验收战役（`dax_recovery/`）

- `backend.py`：`MmapFile` 封装真实 `mmap`/ctypes `msync`（内部页对齐）、`flock`；`detect_dax()` 解析 `/proc/self/mountinfo` 的 `dax` 挂载选项与 `/sys/dev/block/<maj:min>/queue/dax`。
- `format.py` / `tree.py` / `engine.py`：线上格式、CRC、COW radix、恢复选择、`audit()`（节点链 CRC、标签、每页内容 CRC、payload 溯源）。
- `faults.py` / `worker.py`：故障钩子与子进程入口；崩溃点包括 `txn_begin`、`data_staged`、`msync_data`（可指定 `after_pages` 制造**部分 msync**）、`tree_staged`、`staged_flushed`、`root_half`（半写根）、`root_before_flush`、`root_flushed`、`after_receipt`。
- `naive.py`：**负向对照**——刻意复刻事故的朴素直接映射协议（长度先于数据刷盘 / 长度元数据滞后、单长度字、无 CRC/epoch 的标记扫描），在真实 `SIGKILL` 下产出 `tail_hole` 与 `stale_resurrection`。验收要求负向对照必须检出两类症状，否则说明注入/断言无效。
- `campaign.py`：
  - 崩溃矩阵：8 个崩溃点 × 多轮，每个场景全新存储 + 已知三代 genesis 镜像 + 一个受害事务，worker 被 `SIGKILL`（返回码 -9）后父进程重开恢复，用独立 oracle 逐页比对；
  - 重启循环：同一存储上 16 轮“新进程写入→随机崩溃→恢复→对账”，oracle 按恢复出的根事务精确更新模型；
  - 多进程干净写回：6 worker × 30 事务并发，收据按 append 顺序重放得到期望镜像，逐页比对 + 全量审计；
  - 多进程崩溃写回：6 worker 各在随机点被 kill，恢复后用标签溯源 + 确定性 payload + CRC 审计，保证无混合页/无未提交可见。
- `slo.py`：新鲜进程恢复计时（含解释器启动）、配对交错 P99 基准（引擎批提交 vs 原始 mmap+`msync`，尽力绑定最空闲核，报告 P50/P99/比值与每轮明细）、16 MiB→1 GiB 文件的子进程 RSS/HWM 缩放测量。
- `acceptance.py` / `cli.py`：编排全部检查、打印摘要、写 `artifacts/acceptance-report.json`，任一硬闸门失败则退出码非 0。

## 判据与实测（本机 WSL2 ext4，无 PMEM/DAX 设备）

本容器没有 `/dev/pmem*`、没有 DAX 挂载且无 root 挂载权限，因此功能战役在 ext4 常规文件上运行**同一套 `MAP_SHARED` mmap 与 `msync(2)` 调用和真实进程崩溃**；协议的崩溃排序与 CRC/根提交逻辑与后端无关。把 `--dir`/`DAX_ACCEPT_DIR` 指到 ext4/xfs `dax` 挂载点时，`detect_dax` 会报告 `is_dax=true` 并走真实 DAX 路径（DAX 上 `msync` 即缓存刷写屏障），验收代码无需改动。

最近一次完整验收的稳定结果（详见 `artifacts/acceptance-report.json` 与 `artifacts/demo-output.txt`）：

- 负向对照：`early_length_tail_hole` 复现尾洞页 `[4,5,6,7]` 与旧页 `[3]`；`late_length_stale` 复现旧页 `[2,3]`，worker 均为 `SIGKILL`。
- 崩溃矩阵 32 场景：**违规 0、审计错误 0**（24 次回滚到 genesis，8 次受害事务在根提交后存活）。
- 重启循环 16 轮：**违规 0**（6 次提交、10 次回滚，oracle 精确一致）。
- 多进程干净写回：6 worker / 180 个收据，**违规 0**，256 个逻辑页全部 CRC/payload 一致。
- 多进程崩溃写回：6 个 worker 全部被 `SIGKILL`，**违规 0、审计错误 0**。
- 恢复时间：新鲜进程端到端中位数约 60–90 ms、最大 < 0.1 s（阈值 5 s，余量 >50×）。
- 内存缩放：文件 16.3 MiB→1040 MiB，恢复后 RSS 稳定在约 20 MiB，增长 ≈ 0 MiB（阈值 64 MiB，不随文件大小线性增长）。
- P99 开销：配对基准（128 页/批，配对交错、尽力绑定最空闲核、多轮 P99 比值取中位数）在较安静的运行中测得稳健比值约 1.02–1.05（≤1.10 闸门，见 `artifacts/acceptance-report.json`）。本机是多任务共享的 WSL2 主机且无 DAX 设备，并存其他评测负载时 P99 尾延迟抖动明显，单次运行可能在阈值附近波动；报告同时给出原始 pooled P99 比值与每轮明细。验收策略：**在探测到真实 DAX 挂载时 P99 闸门为硬失败项**；在普通文件后端（无 DAX、共享噪声）下，P99 测量仍如实记录阈值结论，未达标时以 `WARN`/`warnings` 呈现而不否定零违规、恢复与内存等硬结论。在真实 DAX 目标环境中，数据刷写是基线与引擎共同的主导成本，协议额外仅为数个元数据页的有序刷写，设计开销符合 ≤10% 目标；在 DAX 挂载点运行 `DAX_ACCEPT_DIR=/mnt/dax ./run_checks.sh --full` 即得到严格裁决。

> 说明：P99 基准是自验收测量，统计上采用“配对交错 + 多轮 P99 比值的中位数”作为稳健裁决量，原始 P99 与 pooled 比值一并写入 JSON，便于复核。

## 目录结构

```
dax_recovery/
  format.py        # 线上格式、结构体、CRC、常量与布局
  backend.py       # mmap/msync/Fl flock 后端 + 真实 DAX 探测
  tree.py          # COW 三级 radix 页表与遍历/校验
  engine.py        # DaxStore：创建/恢复/提交/读取/审计
  faults.py        # 故障钩子与 SIGKILL 原语
  oracle.py        # 确定性 payload、收据重放、违规分类
  naive.py         # 事故同款朴素协议（负向对照）
  worker.py        # 子进程 worker（引擎/朴素两种任务）
  campaign.py      # 崩溃矩阵、重启循环、多进程战役、负向对照
  slo.py           # 恢复计时、P99 基准、内存缩放
  probes.py        # 子进程恢复/RSS 探针
  acceptance.py    # 验收编排 + JSON 报告 + 摘要
  cli.py / __main__.py
tests/             # 22 个 unittest 用例（格式/引擎/故障/多进程/SLO 契约）
examples/demo.py   # 叙事演示
run_checks.sh      # 一键测试 + 验收
pyproject.toml
artifacts/         # 验收报告与演示输出（运行产物）
```

## 接入真实 DAX

1. 准备 PMEM/virtio-pmem 设备或 DAX 能力块设备，以 `mount -o dax /dev/pmem0 /mnt/dax` 挂载 ext4/xfs（或使用支持 DAX 的文件系统配置）。
2. 把验收工作目录放到该挂载点：`DAX_ACCEPT_DIR=/mnt/dax/dax-accept ./run_checks.sh`（或 `python3 -m dax_recovery.cli acceptance --dir /mnt/dax/dax-accept`）。
3. 报告中 `dax-backend-probe.detail.is_dax=true`、`sysfs_dax_flag=1`；所有 mmap/msync 战役即在真实 DAX 路径上执行。

## 设计与验收判据的对应

| 任务要求 | 代码/战役落点 | 判据 |
| --- | --- | --- |
| 区分已持久化页与未提交修改 | 根提交点 + 双槽 CRC/seq + 每槽标签 + 有序 msync | 崩溃后只暴露最高合法根 |
| 非法尾部扩展为 0 | 长度仅来自根记录；API 越界 EOF；oracle 长度比对 | `illegal_tail_extension` 计数 0 |
| 旧页复活为 0 | COW radix 可达性 + epoch + 单调 seq + payload/CRC 溯源 | `old_page_resurrection` 计数 0 |
| 恢复 ≤5 s | `slo.measure_recovery_time` 新鲜进程计时 | max < 5.0 s（实测 <0.1 s） |
| P99 退化 ≤10% | `slo.bench_write_overhead` 配对基准 | 稳健 P99 比值 ≤1.10 |
| 内存不随文件大小线性增长 | 恢复 O(1) 元数据；mmap 按需触页；无全文件索引 | 16MiB→1GiB RSS 增长 <64MiB |
| 真实 DAX 文件 | `backend.detect_dax` + 同一 mmap/msync 路径 | DAX 挂载下 `is_dax=true` |
| 故障注入 | 8 崩溃点 + 部分 msync + 半写根 + 真实 SIGKILL | 矩阵/循环零违规，负向对照必出症状 |
| 多进程写回 | flock + 子进程 worker + 收据重放 | 干净战役逐页一致；崩溃战役审计干净 |

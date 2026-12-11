# ROADMAP

mesh 的方向：个人网格，小步快跑，不做账号体系、不做节点直连（见 README「已知限制」里写的取舍）。

## P1 —— 已做（0.5.4）

- **流式差分**：`mesh/delta.py` 新增 `block_signature_file` / `diff_ops_with_sig_stream` /
  `diff_files_stream`；`diff_files` 在新文件超过 64MB 时自动走流式路径，不再报错。
  内存占用与文件大小无关（签名表除外，见下）。`patch_file` 本来就是流式的，不用动。
- **令牌加过期时间**：`mesh token add --expires 30d`，过期令牌直接 401；`mesh token ls` 显示过期时间。
- **隔夜节点兜底**：hub 启动时把 `failed` 的补送行翻回 `pending` 再试一轮；`mesh sync --all-pending` 也可以随时手动触发。
- **回滚上限可配**：`mesh node --backup-max-files`（默认 20000，体积上限早就有 `--backup-max-mb`）。
- **CI 跑端到端演示**：`ci.yml` 加一步 `python3 tools/demo.py`。

## P1 的边界（实话）

- 流式差分只解决了“算差分”这一步。**单个文件 32MB 的分发上限（`hub.MAX_PUSH_BYTES`）还在**：
  分发走 JSON + base64，超了还是拒绝。想推大模型文件，要么先 `exec` 搬过去，要么以后再做流式推送。
- 签名表本身还在内存里（文件大小 / 块大小 个条目）。1GB 文件、4KB 块 ≈ 26 万条，约几十 MB。
  真要连签名表也流式化，得改接收方协议，不在这轮。

## P2 —— 下一步候选

- 流式推送：把 32MB 分发上限也拿掉（分块传 delta，不走整文件 base64）。
- 内容哈希快照：解决“同一秒内同大小改写漏判”。代价是每次作业多扫一遍所有文件，性价比低，先放着。

## P3 —— 刻意不做

- 账号体系、审计日志：个人网格不需要。
- 节点直连（去掉 hub 中转）：两跳是省掉一整套发现和直连鉴权的取舍。
- 协议 PROTO 2 → 3：没有触发新协议版本的改动就不升。

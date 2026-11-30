# 2026-11-29 christop release/1126 独立部署

## 目的

在 `spark/christop` 上，从官方 tag `spark-ds41f-1126`（commit `890f8654`）独立部署四机 TP4 环，
不再依赖 `spark/deepseek` 源码；验收目标是 decode（prose/code c1/c2/c4）与 prefill（32K..1M）
两次 boot 均值达到官方 1126 README 性能的 99% 以上。

## 基线

- 源码：`release/1126` 基于官方 `spark-ds41f-1126`（annotated `8475efe3` → commit `890f8654`）；
  本站适配提交 `d8e51615`
- vLLM：`19f2c20ed4d6`，742 patches，tree `f3783b0ec618`
- TileLang `2123e412ce22` / tree `741806c7`；TileKernels `66258df6175d` / tree `cb2fa41c`
- sparknet `b01f350d061a` / tree `173940770627`；NCCL `73cf112295c3` / tree `6af10aa730a6`
- 模型：`deepseek-ai/DeepSeek-V4.1-Flash-1017@1bae0e10`（476 GiB，四机）
- GLP：`GLP-27 alpha=2.0`，sha256 `24e97d41…`

## 与 1126 的差异（本次携带）

vLLM 源码保持 1126 原样（742 patches，tree `f3783b0ec618`），**不携带 post-tag `0872`**。
本站只改父级编排与 christop 自有脚本：

1. `scripts/kv_capacity.py: required_kv_cache_bytes`：按 8 并发计算固定池。
2. `container.name_pattern`：`christop-r{rank}` 多 rank 容器名。
3. `scripts/topology.py`：站点 /30 点对点环网通过 sparknet 校验。
4. `scripts/recipe.py`：overlay 修改并发后重算 capture ladder 与 long-prefill 阈值。
5. `scripts/site_serve.py`：把 `common + engines.christop` 业务键映射到 vLLM 原生 argv。
6. `spark_ds41f/cluster.py`：`defragment_buddy_memory` 增加 2 MiB 扫描。
7. `spark_ds41f/build.py`：把宿主 proxy 显式注入 BuildKit，避免构建阶段 PyPI 半包。
8. `scripts/site_serve.py`：用父级 `MODEL_DIR` / `MODEL_CONTAINER_PATH` 改写模型挂载和 vLLM 模型参数。
9. `start.sh`：API readiness `curl` 携带父级 `API_KEY`，避免 401 被误判为未就绪。
10. `scripts/tool_gate.py`：支持 `--api-key`，并自动创建结果目录。

## 8 并发固定 KV

| 项 | 值 |
| --- | ---: |
| `max_num_seqs` | 8 |
| `kv_cache_memory_bytes` | 8,421,422,080（7.8431 GiB） |
| pool blocks | 36,962（227,840 B/block） |
| 启动报告 | 4,864,750 tokens / 8 个满 1M 上下文 |
| `long_prefill_token_threshold` | 16,336 |
| `max_cudagraph_capture_size` | 48 |
| 相对 16.5 GiB 让渡 | 9,295,318,016 B（8.6569 GiB） |

## 产物

- 生产/验收 profile 已迁出本目录，受管源码位于 `config/site-tp4-ring.json`
  （dev 变体 `config/site-tp4-ring-dev.json`）；本目录只保留历史快照，
  保留的 `tp4-ring*.json` 仅作复现证据，不再作为启动参数来源。
- `deployment-record.json`：部署后填写
- `validation/`、`performance/`：证据目录

## 验收

见 `spark/christop/ds_deploy.md` §10–§12；本目录只保存证据。

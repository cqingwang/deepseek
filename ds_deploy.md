# spark/christop 部署与验收计划（release/1126）

> 日期：2026-12-12（共享环网修订；2026-11-29 的部署与性能记录保留为历史）
> 状态：已部署；环网已由 SparkRing 接管，target 不再自建环网
> 源码：`spark/christop` 分支 `release/1126`（官方 tag `spark-ds41f-1126` = commit `890f8654`；
> 本站适配提交 `d8e51615`）
> 部署形态：父级 `spark/deploy.sh` + christop 自带 `start.sh`/`stop.sh`（薄封装 `bin/spark render`）；
> rsync 到 `spark-a:/opt/doc/spark/christop`；
> 四机 TP4 共享环网由 `spark/ring_mesh` / `/usr/bin/sparkring` 统一维护；target 只消费派生字段，不搭建第二套环网。
> 镜像 `spark-ds41f:o1129`（二进制改动才重建）。
> 本文只描述**本次 christop 独立部署**，不依赖 `spark/deepseek` 源码，不复用其容器/JIT 缓存。

## 0. 一页结论

| 项 | 取值 |
| --- | --- |
| 源码基线 | `offical` tag `spark-ds41f-1126`，commit `890f8654`（annotated tag `8475efe3`）；本站适配提交 `d8e51615` |
| vLLM 基线 | 严格保持 1126 的 742 个补丁，tree `f3783b0ec61851ba481f6a3a316d0a76d0e171d8`；**不混入 post-tag `0872`** |
| 部署目标 | 父级 engine `christop`，`engine_dir=christop`，远程 `/opt/doc/spark/christop` |
| 共享环网 | `config.yaml.common.ring` 唯一拓扑源；`spark/ring_mesh` 唯一主机执行层；所有 target 共用一套物理环和主机服务 |
| 容器 | `christop-r0..3`，独立 runtime assets `/opt/runtime_assets/christop`（独立 JIT 缓存） |
| 并发 | `engines.christop.max_request=4`（target 覆盖）；KV 由 4 路重算，下文 8 路数值作为上一版参考 |
| 内存让渡 | 相对官方 32 并发池 17,716,740,096 B，少申请 **9,295,318,016 B（8.6569 GiB）** 还给系统 |
| 派生值 | rows `48`；`long_prefill=16,336`；capture ladder `1..48`；pool blocks `36,962` |
| 镜像 tag | `spark-ds41f:o<MMDD>`，本次 `spark-ds41f:o1129`；tag 已存在则 `o1129-2` |
| 验收 | 2 次独立 boot；prose/code `c1,c2,c4` + prefill `32K..1M` 两次均值 ≥ 官方 99% |
| 本站适配（非 vLLM 源） | `required_kv_cache_bytes`、`name_pattern`、`/24` 校验、派生参数重算、`site_serve.py` 业务键映射、模型路径重挂载、API 健康检查鉴权、2 MiB defrag、BuildKit 代理注入 |
| 部署窗口中转 | Magpie `192.168.2.3:3001`：`DeepSeek` 已启用、`spark` 已关闭（2026-11-29 实测） |

## 1. 边界与原则

1. **源码只认 christop**：launcher、环境模板、stop 脚本、site 适配全部落在 `spark/christop` 内；
   不 `source`、不复制任何 `spark/deepseek` 文件或 candidate 补丁。
2. **父级与环网仍是编排 SSOT**：`spark/config.yaml` 的 `common.ring` 唯一登记节点、
   接口、HCA、GID、网段与管理网 `lan_ip`；`spark/ring_mesh` 是共享主机环网的唯一执行层；
   各 target 只拥有自己的容器前缀、runtime assets、端口、镜像和业务参数，不得自建环网。
3. **二进制改动 vs 运行参数**：只有源码/依赖/镜像输入变化才重建镜像；业务参数、GLP、launcher 变化只
   stop/start。见 §5.4。
4. **每次启动前必先 stop**：`deploy.sh stop` → 四机零 target 容器、零 GPU compute → `deploy.sh start`。
5. **红先绿后**：每个“参数被真实消费”的结论，先写会失败的断言（RED），再补实现/配置使其通过（GREEN）；
   不接受只看配置文件下结论。
6. **证据落盘**：每次有收益的参数变化都写入 `deployment-record.json`，含旧值/新值/原因/证据路径。

### 1.1 与已退役 deepseek target 的隔离边界

“思想和原则对齐，源码完全基于 christop”：下面每一行都是**独立的**，任何一项共用都会造成互相干扰。

| 维度 | deepseek（已退役，历史） | christop（当前） | 共用会怎样 |
| --- | --- | --- | --- |
| 源码目录 | `/opt/doc/spark/deepseek` | `/opt/doc/spark/christop` | 改一处影响另一处 |
| 容器名 | `deepseek-r{rank}` | `christop-r{rank}` | `deploy.sh stop` 按前缀清理，会误删 |
| runtime assets / JIT | `/opt/runtime_assets/deepseek/cache` | `/opt/runtime_assets/christop/cache` | 切镜像后复用错误 kernel |
| 环境文件 | `.env.deepseek` | `.env.christop` | 受管块互相覆盖 |
| 环境模板 | `.env.deepseek.example` | `.env.christop.example` | 白名单键集漂移 |
| launcher | `start-tp4.sh`（77 项内嵌 argv） | `start.sh` + `scripts/site_serve.py` | 一份 argv 两处维护 |
| 端口 | `8888`（历史） | `8888`（christop 自有；pico 已退役） | 端口属于 target，不属于环网 |
| 镜像 | `spark-ds41f:x1129`（已删除） | `spark-ds41f:o1129` | tag 互相覆盖 |
| site profile | `experiments/2026-11-29-x1129/tp4-ring.json`（历史） | `config/site-tp4-ring.json` + `config/nodes-ring4.json`（受管源码） | 业务参数串味；experiments 只存证据 |

共用且**只应共用**的：`spark/config.yaml` 的 `common.ring`（物理节点、网段、HCA、GID、管理网 `lan_ip`）
与 `common` 业务键。deepseek 和 pico 均已从当前部署面退役；christop 与任何未来 target
都不拥有自己的环网、netplan、relay、marker 或 hairpin unit。`deploy.sh stop --target=<target>`
只停维护任务指定的 target，`deploy.sh stop` 才停全部已登记 target；
`deploy.sh start --target=christop` 只起 christop，且先检查共享环网，正常时不会 setup。
- `spark/ring_mesh` 子模块（安装后 `/usr/bin/sparkring`）独占主机环网生命周期：
  `sparkring-hairpin.service`、`sparkring-fabric.service`、`sparkring-relay-marker.service`、
  `sparkring-agent.service` 和 `/etc/sparkring`、`/var/lib/sparkring` 不属于任何 target。
- `ring_mesh_adapter.py` 只从 `common.ring` 派生 rank/HCA/GID/NCCL/peer-HCA 给 target；
  `ring_mesh_contract.py` 只校验 live SparkRing fabric document，二者都不安装主机网络。

**独立性审计结论（2026-11-29）**：

- `spark/config.yaml` 的 `engines.christop` 只读取 christop 的 `engine_dir`、env 模板、launcher、
  profile、镜像 tag 和端口；`program.py` 的 `_christop_managed_env` 不读取 `engines.deepseek`。
- `spark/doctor.py` 有独立 `validate_christop_target`，仅复用父级通用的环网拓扑校验，不使用
  deepseek target 的镜像、端口、profile 或容器前缀。
- `engines.christop` 和 christop launcher 不得新增 `sparkring setup`、netplan、marker、
  relay、hairpin 或 fabric document 生成逻辑；这些只属于 `spark/ring_mesh`。
- 本文后续命令不复制、不指向、不修改 `spark/deepseek` 或 `candidate-77`；deepseek 只作为隔离
  边界和回滚 target 出现在说明中。
- 原先把 `0872` 列为“必带”会改变 1126 的 vLLM tree，现已删除；本次构建必须得到
  `vllm.tree=f3783b0e…`。

## 2. 历史部署前事实（2026-11-29，仅作历史快照；当前以 §2.1 为准）

| 项 | 证据 | 结论 |
| --- | --- | --- |
| 分支/标签 | `git rev-parse HEAD` / `git rev-parse spark-ds41f-1126` | 适配提交 `d8e51615` 基于官方 tag commit `890f8654` |
| 远端 | `git remote -v` | `offical=christopherowen/spark-ds41f`，`origin=cqingwang/deepseek` |
| 官方 main | `git log offical/main` | 已前进到 candidate-77；**本次只认 tag 1126，不跟 main、不搬 post-tag 补丁** |
| 四机 | `ssh chan@192.168.2.{180,161,102,238}` | spark-a/b/c/d，head=spark-a |
| 远程 christop | `test -x /opt/doc/spark/christop/start.sh` | 四机已同步；`config/site.json` 与 `nodes-ring4.local.json` 已就位 |
| 远程镜像 | `docker image inspect spark-ds41f:o1129` | 四机均为 `sha256:7ae0a4ca…` |
| 当前运行 | `docker ps` | spark-a 仅 `pico-vision-encoder`；四机无 `christop-r*` / `deepseek-r*` 容器 |
| Magpie | `ssh chan@192.168.2.3 magpie providers` | `DeepSeek ●`、`spark custom ○ switched off` |
| 环网 | `ip -4 addr` | /30 双平面：`10.251.20.x`、`10.100.241.x`；GID index 3 |
| 管理网 | `ip -4 addr` | `wlP9s9` 192.168.2.x；parent 用它做 GLOO/NCCL/TP socket |
| 内核 | `uname -r` / `getconf PAGESIZE` | `7.0.0-1019-nvidia-64k` / 65536 |
| memory saver | `uvm_pack_sysmem_leaf_tables` | `Y`；`/swap-64k.img` 已启用（spark-a） |
| 模型 | `ls /opt/models/deepseek-ai/DeepSeek-V4.1-Flash-1017` | 476G，四机齐全 |
| GLP-27 | 四机 `sha256sum` 路径存在 | 四机齐全 |
| 本地 Python | `python3 --version` | 3.9.6 无法解析 `cluster.py`（PEP 701）；**用 3.14** |
| 远程 Python | `python3 --version` | 3.12.3，可解析 |
| 代理 | `curl -x` | `192.168.2.172:7890`（Mac）与 `192.168.2.3:7890` 均 200 |
| 构建内存 | `MemAvailable` | 四机 15.4 / 18.3 / 17.7 / 17.1 GiB；构建前必须停 pico/其他计算负载并复核 ≥64 GiB |

### 2.1 当前共享环网事实（2026-12-12，优先于上表历史记录）

当前站点不是“每个 target 各自一套环网”，而是四台 Spark 共用一套由 SparkRing 管理的主机环网：

| 项 | 当前值/证据 |
| --- | --- |
| 拓扑源 | `spark/config.yaml.common.ring`；节点、rank、管理网 `lan_ip`、双平面接口/HCA、邻居、CIDR、MTU、GID、hairpin 全部只在这里登记 |
| 主机执行层 | `spark/ring_mesh` 子模块；安装后 `/usr/bin/sparkring`；`/etc/sparkring` 与 `/var/lib/sparkring` 是运行态 |
| target 派生 | `spark/ring_mesh_adapter.py` 只输出 rank/HCA/NCCL/peer-HCA/逐跳字段；不在 target 内生成环网 |
| 合同检查 | `spark/ring_mesh_contract.py` 对照 `config.yaml.common.ring` 与 `sparkring fabric show --json` |
| 集群 | `cluster=spark`，`fabric_cidr=198.18.0.0/21`，`control_cidr=10.253.255.0/29` |
| 物理顺序 | A→B→C→D→A；A/B/C/D rank 为 0/1/2/3 |
| 管理面 | `chan@192.168.2.180`、`.161`、`.102`、`.238`；SSH/rsync/Docker 控制只走 `lan_ip` |
| 数据面 | 双平面、每链路两个 `/24`；当前地址见 `spark/README.md` 的“环网与双平面地址”表；旧 `10.251.20.x` / `10.100.241.x` /30 已废弃 |
| 共同参数 | MTU `9000`、RoCE MTU `4096`、RoCE GID index `3`、hairpin queues `4`、hairpin queue size `8192` |
| 主机服务 | `sparkring-hairpin`、`-fabric`、`-relay-marker`、`-agent`、`-access`、`-control`、`-dns`；不属于任何 target |
| 已验证 | `sparkring fabric verify` 返回 healthy、0 problems；4 条 cable、16 relay rules/routes、reboot-persistent；合同返回 `contract=ok` |

当前双平面端点由 `config.yaml.common.ring` 唯一提供：

| rank / 节点 | 主平面（到 next / prev） | 副平面（到 next / prev） |
| --- | --- | --- |
| 0 / spark-a | `enp1s0f0np0` `198.18.0.1/24` ↔ B；`enp1s0f1np1` `198.18.6.2/24` ↔ D | `enP2p1s0f0np0` `198.18.1.1/24` ↔ B；`enP2p1s0f1np1` `198.18.7.2/24` ↔ D |
| 1 / spark-b | `enp1s0f0np0` `198.18.2.1/24` ↔ C；`enp1s0f1np1` `198.18.0.2/24` ↔ A | `enP2p1s0f0np0` `198.18.3.1/24` ↔ C；`enP2p1s0f1np1` `198.18.1.2/24` ↔ A |
| 2 / spark-c | `enp1s0f0np0` `198.18.4.1/24` ↔ D；`enp1s0f1np1` `198.18.2.2/24` ↔ B | `enP2p1s0f0np0` `198.18.5.1/24` ↔ D；`enP2p1s0f1np1` `198.18.3.2/24` ↔ B |
| 3 / spark-d | `enp1s0f0np0` `198.18.6.1/24` ↔ A；`enp1s0f1np1` `198.18.4.2/24` ↔ C | `enP2p1s0f0np0` `198.18.7.1/24` ↔ A；`enP2p1s0f1np1` `198.18.5.2/24` ↔ C |

完整端口/HCA/邻居字段仍由 `config.yaml.common.ring` 给出；需要时运行：

```bash
# 本地/控制机只读派生
python3 spark/program.py ring-topology --config spark/config.yaml
python3 spark/program.py ring-transfer-route --config spark/config.yaml

# Node A live 检查
ssh chan@192.168.2.180 'cd /opt/doc/spark && sudo -n /usr/bin/sparkring fabric verify'
ssh chan@192.168.2.180 'cd /opt/doc/spark && sudo -n /usr/bin/sparkring fabric show --json' | \
  python3 spark/ring_mesh_contract.py --config spark/config.yaml
```

当前 target 的 managed env 也由同一拓扑派生：`NCCL_IB_GID_INDEX=3`、
`NCCL_IB_HCA`、`SPARKNET_ROCE_PEER_HCAS_BY_RANK`、`NCCL_IB_SUBNET_PREFIX_LEN=24`
均来自 `common.ring`。`GLOO_SOCKET_IFNAME`、`NCCL_SOCKET_IFNAME`、
`TP_SOCKET_IFNAME` 当前派生为空，由运行时按管理面路由选择；不要把旧的
`wlP9s9` 当成环网或 target 的长期拓扑字段。

## 3. 目标形态（多 target 共享环网）

```
spark/config.yaml
  common.user / common.ring             # 管理面 + 唯一环网 SSOT
  engines.christop   (1126, 8888)       # 当前 target；只拥有业务/容器参数
  engines.<future>                      # 未来 target 复用同一套 SparkRing 主机环网
```

| 字段 | 取值 | 说明 |
| --- | --- | --- |
| `engines.christop.engine_dir` | `christop` | 远程 `/opt/doc/spark/christop` |
| `env_dir` | `christop` | 环境文件 `/opt/doc/spark/christop/.env.christop`，模板 `.env.christop.example`（christop 自有） |
| `start` / `stop` | `start.sh serve` / `stop.sh` | 本次新增于 christop 内（§3.2），不依赖 deepseek |
| 容器前缀 | `christop-r{rank}` | 由 `TARGET_CONTAINER_PREFIX=christop` 派生 |
| runtime assets | `/opt/runtime_assets/christop` | **独立 JIT 缓存**，不得与 x1129 共用 |
| 端口 / api_key | `8888` / `deepseek` | 当前 christop 服务入口；端口属于 target，不属于环网 |
| 模型 | `/opt/models/deepseek-ai/DeepSeek-V4.1-Flash-1017` | 容器内 `/models/DeepSeek-V4.1-Flash-1017` |
| 镜像 | `spark-ds41f:o1129` | 见 §8 |

> `christop` 与任何未来 target 共用同一套物理环网和 `sparkring-*` 主机服务；
> `deploy.sh stop --target=<target>` 只停该 target 的容器，`deploy.sh stop` 停全部
> 已登记 target；环网服务不由 target 的 stop 脚本管理。切换 target 前由操作者
> 显式停止旧 target，部署入口不自动停止另一个服务。

### 3.0 共享环网的启动与修复合同

1. `spark/config.yaml.common.ring` 是物理拓扑、管理面、rank、接口/HCA、邻居、CIDR、
   MTU、RoCE GID、hairpin 和 flow steering 的唯一源。target profile 只能引用其派生结果，
   不能保存第二套物理环或自行生成 Netplan。
2. `spark/ring_mesh`（安装后 `/usr/bin/sparkring`）是主机环网唯一执行/恢复层；
   `ring_mesh_adapter.py` 只是 config → target 字段的适配器；`ring_mesh_contract.py`
   只做 live fabric document 合同检查。
3. `deploy.sh start --target=X` 的顺序是：清理 X 的旧容器 → `sparkring fabric verify`
   → `sparkring fabric show --json | ring_mesh_contract.py` → 启动 X launcher。
   环网健康时**不得**重复执行 setup。
4. 只有 verify 或 contract 失败时才允许执行一次集群级：

   ```bash
   sudo -n /usr/bin/sparkring setup --apply --yes --skip-enroll --stop-workloads \
     --name spark --fabric-cidr 198.18.0.0/21
   ```

   随后必须再次 verify 和 contract，全部通过后才启动 X。`--stop-workloads`
   会影响站点内其他 target，多 target 同时运行时必须先在集群维护窗口协调。
5. `deploy.sh stop --target=X` 只清理 X 的推理容器；不停止、不删除、不重建
   `sparkring-*` 主机服务。`deploy.sh stop` 也只清理 target 容器，环网继续运行。
6. 不允许在 target 目录新增自己的 netplan、marker、relay、hairpin、fabric document
   或 `sparkring setup` 调用；也不允许把 `/etc/sparkring`、`/var/lib/sparkring`
   放进 target 的 `/opt/runtime_assets` 清理范围。
7. `sparkring fabric tune` 是独立的集群调优步骤，不属于 target 启动；必须先满足
   SparkRing package 与目标镜像的 SIRCL layer 身份一致，不能在目标启动器中隐式执行。

### 3.1 christop target 接入历史（2026-11-29）

> 以下是 christop 首次接入父级的历史记录；当前环网已由 §3.0 的共享
> SparkRing 合同接管。新增 target 只需要登记 engine 业务参数，不得复制
> target 自建环网、站点 netplan 或 `sparkring setup` 步骤。

| 文件 | 改动 | 验收 |
| --- | --- | --- |
| `spark/deploy.sh` | `configure_env` 的 `case` 增加 `christop)`，校验分支与 deepseek **同形**（nnodes=4/TP=4/rank 0..3/skip_build），但调用 `program.py query-managed-env --target christop`；不复制 deepseek 的任何常量 | `./deploy.sh start --target=christop --dry-run` |
| `spark/program.py` | `query-managed-env` 分派 `christop`；`_christop_managed_env` 输出 §9.2 的键（`IMAGE`/`IMAGE_ID` 取自 christop engine，`DS41F_*` 取自 common/engines.christop） | 见 §9.2 期望输出 |
| `spark/doctor.py` | 新增 `validate_christop_target`：**独立函数**，不调用 `validate_deepseek_target`；校验镜像 tag/image_id、业务键范围、ring 合同、端口 8888 | `python3 program.py query-managed-env --target christop` |
| `spark/sync_to.sh` | 使用 Git tracked 清单同步；不维护 target staging、`SYNC_SCOPE` 或手工 scp | `bash spark/sync_to.sh --list` 含 `spark/christop/` |
| 站点文件 | `config/site.json`、`config/site-tp4-ring.json`、`config/nodes-ring4.json` 是受管源码，随 Git tracked 清单同步 | 远端 `/opt/doc/spark/christop/config/` 下文件存在且 `bin/spark render` 可解析 |

> deepseek target 已退役，当前部署与回退只使用 `engines.christop`；不要复活旧 deepseek
> target 或共用其已删除的 `/opt/runtime_assets/deepseek/cache`。

### 3.2 christop 自带启动器（已落地）

`bin/spark cluster start --apply` 要求远端是干净 Git checkout；父级用 rsync 部署后远端没有 `.git`，
因此不能直接用它。christop 已新增两个薄脚本，argv 只有一个来源（`bin/spark render`）：

| 文件 | 行数 | 作用 |
| --- | ---: | --- |
| `start.sh` | ~170 | 读受管 env → 校验固定模板键齐全 → 停旧 memguard → 预置 startup guard → 按 rank 0..3 执行渲染后的 argv → 等 API → 切 steady guard |
| `stop.sh` | ~60 | 四机停 memguard、`docker rm -f christop-r0..3`，head 校验端口无应答 |
| `scripts/site_serve.py` | ~250 | 把 `common` / `engines.christop` 的业务键映射到 vLLM 原生 flag（见 §4） |
| `.env.christop.example` | 88 键 | 容器环境白名单，由 `config/cluster.json` 的 tp4-ring 解析结果生成；`start.sh` 拒绝缺键的受管 env |

关键点：

- `render` 已包含 `--name christop-r{rank}`、`--master-addr 192.168.2.180`、`--master-port 25000`、
  GLP 挂载和全部固定环境变量；launcher 不再维护 argv 副本，改 profile 即改启动参数。
- 业务键（并发/上下文/输出/思考预算/图片上限/API key）由 `site_serve.py` 注入；KV 池与
  capture ladder 由 `required_kv_cache_bytes` + `capture_sizes(rows)` 计算，不信任 profile 手写值。
  站点派生变量（`GLOO/NCCL/TP_SOCKET_IFNAME`、`NCCL_IB_SUBNET_PREFIX_LEN`、`NCCL_IB_GID_INDEX`）
  也由它覆盖 recipe 的上游默认值（`enP7s7`、`/24`），否则容器会用错接口和网段。
- 节点名从受管的 `config/nodes-ring4.json` 按 rank 解析（`recipe.overlay` 解析 profile），不硬编码顺序。
- 启动顺序：rank 1..3 先起（`--headless`），rank 0 最后；与官方 `cluster start` 一致。
- 渲染在干净环境中执行（`env -i`），避免受管 env 里的 `/cache/...` 容器路径污染控制机。
- 本地自检：`ENV_FILE=<env> ./start.sh serve --dry-run` 打印四个 rank 的完整 docker 命令；
  其中 `--env` 的 `NCCL_IB_SUBNET_PREFIX_LEN` 必须为 `24`，当前 managed env 的
  `GLOO/NCCL/TP_SOCKET_IFNAME` 必须为空。`wlP9s9`、`enP7s7` 和旧 `/30` 都不能作为环网 SSOT。

> 为什么不复制 deepseek 的 `start-tp4.sh`：它内嵌 77 项固定 argv，1126 之后改 profile 会漂移；
> christop 的 `render` 直接读 `config/cluster.json` + site profile，argv 只有一份来源。
> `site_serve.py` 也只读 christop 自己的 `state/config.json` 与 `DS41F_*` 变量，不引用任何 deepseek 文件。

## 4. 官方 1126 基线与本站适配

官方 tag 1126 = candidate-74（vLLM `0001..0869`，742 patches，tree
`f3783b0ec61851ba481f6a3a316d0a76d0e171d8`）。本次不修改 vLLM 源码树，只携带站点适配；
每条站点适配都要有红→绿用例：

| 修复 | 现状 | 作用 | 红→绿用例 |
| --- | --- | --- | --- |
| `kv_capacity.required_kv_cache_bytes` | christop 1126 无（官方 1126 也没有） | 按 `max_request×resident+prefill+1` 计算最小固定池，落实“8 并发固定申请” | `tests/test_kv_capacity.py`：8 并发断言 `8,421,422,080`；函数缺失先 RED |
| `container.name_pattern` | christop 1126 无 | 多 rank 容器名 `christop-r{rank}`，供 doctor/bench 读取 | `tests/test_doctor.py`：profile 含 `name_pattern` 不再报 unknown key |
| `scripts/topology.py` `/24` 校验 | christop 1126 只接受 /24 | 本站当前共享环网是双平面 `/24`；节点图必须与 `common.ring` 一致 | `topology.problems(profile, nodes)` 对当前节点图返回 `[]`；旧 `/30` 图不再接受 |
| `scripts/recipe.py` 派生参数重算 | christop 的 overlay 只改 argv 值，ladder/threshold 仍按 32 并发 | 8 并发时 capture ladder 必须是 1..48、threshold 16,336 | `render` 断言 48/16336；改回旧版为 192/16192 |
| `scripts/site_serve.py` 业务键映射 | christop 的 `render` 不含 `--default-chat-template-kwargs`，`--override-generation-config` 也无 `max_new_tokens`/`thinking_token_budget` | 否则 `common`/`engines.christop` 的业务参数只写在 YAML 里，容器根本没消费 | `tests/test_site_serve.py`：映射前缺 flag/值为 1.0/1.0；映射后 `65536`/`32768`/`enable_thinking=false` |
| `defragment_buddy_memory` 2 MiB 扫描 | christop 为旧版（仅 512 MiB） | 连续重启时把 unmovable pageblock 翻回 movable，避免 O13 归零 | 连续两次 stop/start，`O13` 不归零、启动不触发 buddy sponge 回退 |
| BuildKit 代理注入 | 构建命令只把 proxy 放在宿主环境，BuildKit 的 `RUN pip` 实际直连 | 显式把 `HTTP(S)_PROXY/NO_PROXY` 转为 build args，避免 PyPI 半包 | `tests/test_build.py`：非空 proxy 进入 `proxy_build_args()`，空值不进入 |
| 模型路径重挂载 | 1126 profile 的 `v41-flash-1017` 指向空 HF hub 快照 | 用父级 `MODEL_DIR` 把 `/hub` 挂载改写为 `/models`，并用 `MODEL_CONTAINER_PATH` 替换 argv 模型路径 | `tests/test_site_serve.py`：`/opt/models/deepseek-ai:/models:ro` 且模型参数为 `/models/DeepSeek-V4.1-Flash-1017` |
| API 健康检查鉴权 | 启动器 readiness `curl` 未带 Bearer，服务已 200 仍被当 401 未就绪 | 两条健康检查都带 `Authorization: Bearer $API_KEY` | 第二次 `deploy.sh start` 在 API ready 后立即进入 steady guard |

> 1126 已包含 `0656/0674/0679`（循环检测）、`0868`（decode RoPE）、`0869`（contiguous pool）、
> `scripts/memguard.sh` 瞬时读重试（candidate-74 已含）。本次**不携带** candidate-77 的 `0872`：
> 它会改变 vLLM tree 和镜像 provenance，属于后续独立 candidate，不属于纯净 1126 部署。

## 5. 配置口径

### 5.1 `spark/config.yaml` 新增 target

字段形状与 deepseek target 对齐（便于 deploy.sh 复用同一套校验），但**所有值都来自 christop**：
镜像来自 christop 的 tag，profile 来自 christop 的 `experiments/`，env 模板是 christop 自己的
`.env.christop.example`，launcher 是 christop 自己的 `start.sh`。

```yaml
engines:
  christop:
    enabled: true
    engine_dir: christop
    env_dir: christop
    start: start.sh serve
    stop: stop.sh
    remote_head: true
    env_file: .env.christop
    env_template: .env.christop.example
    image: spark-ds41f:o1129
    image_version_label: o1129
    image_id: sha256:<BUILD_IMAGE_ID>      # §8 构建后回填
    allow_unverified_image: true
    ds41f_config_file: config/site-tp4-ring.json
    expected_image:
      source: releases/spark-ds41f-1126/upstreams.lock.json
      vllm_tree: f3783b0ec61851ba481f6a3a316d0a76d0e171d8
    skip_build: true
    nnodes: 4
    tensor_parallel_size: 4
    num_speculative_tokens: 5
    max_images_per_request: 67
    thinking_token_budget: 32768
    model_container_path: /models/DeepSeek-V4.1-Flash-1017
    nccl_ib_subnet_prefix_len_from_ring: true
    api_url: http://0.0.0.0:8888/v1/models
    api_key: deepseek
    models:
      - id: deepseek-ai/DeepSeek-V4.1-Flash-1017
        role: target
```

`common` 业务键保持：`max_token=1048576`、`max_tokens=65536`、
`max_num_batched_tokens=16384`、`default_thinking=false`、`reasoning_effort=50`、`master_port=25000`。
**2026-12-13 本站覆盖：**`engines.christop.max_request=4`，christop 优先使用该 target 值并映射为
`DS41F_MAX_NUM_SEQS=4`；`common` 已不再登记 `max_request`，q4_lite 只使用每 worker 的
`max_running=2`。**不要**新增 `engines.christop.max_num_seqs`，christop
并发唯一来源是 target 的 `max_request`。

### 5.2 8 并发固定 KV（本次核心）

| 项 | 8 并发（本次） | 官方 32 并发（参照） |
| --- | ---: | ---: |
| `max_num_seqs` | 8 | 32 |
| `kv_cache_memory_bytes` | **8,421,422,080**（7.8431 GiB） | 17,716,740,096（16.5 GiB） |
| pool blocks（227,840 B/block） | 36,962 | 77,759 |
| 启动报告 tokens / contexts | 8,379,843 / 7.99x 1M 上下文 | 10,234,243 / 17 |
| 每序列可占 | 1,048,576 | 579,840 |
| `long_prefill_token_threshold` | 16,336（=16384−48） | 16,192（=16384−192） |
| `max_cudagraph_capture_size` | 48 | 192 |
| capture ladder | `1,2,3,4,6,8,12,16,20,24,28,32,40,48` | `1..192` |
| 相对 16.5 GiB 让渡 | **8.6569 GiB** | — |

> 语义：8 并发各占满 1M 上下文时池刚好够用；不再按 32 并发预留，剩余 8.6569 GiB 归还宿主机，
> 供其他模型/系统调度。`required_kv_cache_bytes` 必须由 launcher 计算，不能手写死值。

### 5.3 site profile（受管源码，`doctor` 硬校验）

`christop/config/site-tp4-ring.json`（运行时契约；`experiments/` 只存历史证据）：

```json
{
  "notes": "christop release/1126 site profile: tp4-ring node map, own container namespace. Business limits (streams, context, KV pool, port, api key) are owned by the parent config.yaml and mapped onto argv by scripts/site_serve.py, so this file carries none of them. It keeps the recipe's NCCL_IB_SUBNET_PREFIX_LEN=24; the parent launcher derives the site's /24 fabric from config.yaml.",
  "extends": {
    "config": "config/cluster.json",
    "shape": "tp4-ring"
  },
  "set": {
    "container": {
      "name": "christop-r0",
      "name_pattern": "christop-r{rank}",
      "image": "spark-ds41f:o1129"
    },
    "nodes_config": "config/nodes-ring4.json",
    "host": {
      "fan_control": false
    },
    "environment": {
      "GLOO_SOCKET_IFNAME": "wlP9s9",
      "NCCL_SOCKET_IFNAME": "wlP9s9",
      "TP_SOCKET_IFNAME": "wlP9s9",
      "NCCL_IB_SUBNET_PREFIX_LEN": "24"
    },
    "distributed": {
      "master_addr": "192.168.2.180",
      "master_port": "25000"
    }
  }
}
```

site profile **不带** `serve_options`：端口/并发/上下文/KV 池/API key 由
`common` 与 `engines.christop` 经 `program.py` → `.env.christop` → `site_serve.py`
注入。`doctor.validate_christop_site_profile` 会拒绝：位于 `experiments/`、
`--port`/`--max-num-seqs`/`--kv-cache-memory-bytes`/`--api-key` 等父级业务参数、
以及节点图与 `common.ring` 不一致的 profile。

节点图 `christop/config/nodes-ring4.json` 是受管源码（不再是被 `.gitignore`
排除、靠手工 `scp` 的 `*.local.json`）；`doctor` 会逐项核对它与 `common.ring`
的接口、邻居、`/24` 与 head 管理地址。`site-tp4-ring.json` 中可能留有上游
`wlP9s9` 默认字符串，但父级 `query-managed-env` 必须以 `common.ring` 派生值为准；
不要把 `wlP9s9` 当作目标环网地址。

验收专用 dev profile（只多一行，供 release suite 的 engine grid 使用）：

```json
{
  "notes": "tp4-ring.json + dev-mode collective RPC for the release suite's engine grid.",
  "extends": { "config": "config/site-tp4-ring.json" },
  "set": { "environment": { "VLLM_SERVER_DEV_MODE": "1" } }
}
```

> `scripts/site_serve.py` 在 overlay 之后重算业务参数：capture ladder 结尾等于
> `max_request × (1 + drafts)`，`long_prefill_token_threshold = max_num_batched_tokens − rows`。
> 这些值全部从父级 `common`/`engines.christop` 派生，profile 不再手写。
>
> profile 保留 `NCCL_IB_SUBNET_PREFIX_LEN=24` 是因为 christop 自带校验要求 oneshot-ring4 为 24；
> 父级 launcher 会用 `common.ring` 派生的站点值（`/24`）覆盖容器环境；当前 managed env
> 的 `GLOO/NCCL/TP_SOCKET_IFNAME` 为空，由运行时按管理面路由选择，二者不冲突。

### 5.4 改动类型与是否重建镜像

| 改动 | 示例 | 重建镜像 |
| --- | --- | --- |
| 二进制/源码 | vLLM patch、TileLang、sparknet、NCCL、CUDA、`docker/Dockerfile`、`requirements/` | 是 |
| 运行参数 | `max_request`、`max_token`、`max_tokens`、`max_num_batched_tokens`、`reasoning_effort`、端口、节点图 | 否 |
| GLP | GLP 文件、alpha、generation defaults | 否 |
| launcher/env | `start.sh`、`scripts/site_serve.py`、`.env.christop.example`、`stop.sh` | 否 |
| 父级 image tag/ID | `spark/config.yaml` 的 `image`/`image_id` | 否 |
| 任何 vLLM patch（含 `0872`） | 改变 `expected_labels.vllm.tree` | 是；但**不属于本次 1126 部署** |

## 6. 部署前检查

### 6.1 本地（Mac，Python 3.14）

```bash
cd /Users/chan/Documents/project/doc/spark/christop
/Users/chan/miniforge3/bin/python3.14 -m unittest \
  tests.test_kv_capacity tests.test_recipe tests.test_doctor \
  tests.test_topology tests.test_site_serve \
  tests.test_source_locks tests.test_running_images
/Users/chan/miniforge3/bin/python3.14 scripts/render_docs.py --check
/Users/chan/miniforge3/bin/python3.14 bin/spark \
  --cluster-config config/site-tp4-ring.json doctor
git diff --check
```

必须 `configuration OK`，且 `git status` 只剩 `ds_deploy.md`（或已提交）。

### 6.2 渲染断言（profile + 业务键映射）

两步：先看 recipe/profile 渲染出的 argv，再看 `site_serve.py` 注入业务键后的最终 argv。
第二步才等于容器真正执行的命令。

```bash
cd /Users/chan/Documents/project/doc/spark/christop
PROFILE=config/site-tp4-ring.json

# a) profile 渲染（上游固定面）
/Users/chan/miniforge3/bin/python3.14 bin/spark --cluster-config "$PROFILE" render spark-a |
  tr ' ' '\n' | grep -A1 -E '^--(name|port|max-num-seqs|kv-cache-memory-bytes|long-prefill-token-threshold|max-cudagraph-capture-size|master-addr|master-port)$'

# b) 业务键映射（需要 §9.2 的 DS41F_* 变量；dry-run 会读取受管 env）
ENV_FILE=/opt/doc/spark/christop/.env.christop ./start.sh serve --dry-run > /tmp/christop-dry.txt
grep -c '^== rank' /tmp/christop-dry.txt                       # 4
grep -oE -- '--(name|port|api-key|max-num-seqs|kv-cache-memory-bytes|max-cudagraph-capture-size|long-prefill-token-threshold) [^ ]+' \
  /tmp/christop-dry.txt | sort | uniq -c
grep -oE -- '--env (GLOO_SOCKET_IFNAME|NCCL_SOCKET_IFNAME|TP_SOCKET_IFNAME|NCCL_IB_SUBNET_PREFIX_LEN)=[^ ]+' \
  /tmp/christop-dry.txt | sort | uniq -c
```

期望：

- a) `--name christop-r0`、`--port 8888`、`8` / `8421422080` / `16336` / `48`、
  `--master-addr 192.168.2.180`（不是 `10.0.1.71`）、`--master-port 25000`。
- b) 四个 rank 各一份；`--api-key deepseek` ×4；`NCCL_IB_SUBNET_PREFIX_LEN=24`；
  当前 managed env 的三个 `GLOO/NCCL/TP_SOCKET_IFNAME` 应为空值。若 dry-run 仍显示
  `wlP9s9`，说明读取了旧 env/profile，先修正生成链，不要继续启动。
- b) 的 argv 里必须有 `"max_new_tokens":65536`、`"thinking_token_budget":32768`、
  `"enable_thinking":false`、`"reasoning_effort":50`。

### 6.3 远程

```bash
# 集群窗口
ssh chan@192.168.2.180 'cat ~/spark-hold.json 2>/dev/null || echo NO-HOLD'

# 四机内核/页/内存策略
for h in 192.168.2.180 192.168.2.161 192.168.2.102 192.168.2.238; do
  echo "== $h =="
  ssh chan@"$h" 'uname -r; getconf PAGESIZE; cat /sys/module/nvidia_uvm/parameters/uvm_pack_sysmem_leaf_tables; swapon --show'
done

# 模型与 GLP
for h in 192.168.2.180 192.168.2.161 192.168.2.102 192.168.2.238; do
  echo "== $h =="
  ssh chan@"$h" 'test -f /opt/models/deepseek-ai/DeepSeek-V4.1-Flash-1017/config.json && echo model=ok || echo model=MISSING
    f=~/.cache/huggingface/hub/models--msuiche--DeepSeek-V4.1-Flash-1017-abliterated-cyber-GLP-27-L11-37-a3.5/snapshots/4d570926e9dd4fa7247d126072c34e249c89abd7/glp.deepseek-v41-flash-1017-GLP-27-L11-37-a3.5.gguf
    test -f "$f" && echo glp=ok || echo glp=MISSING'
done
```

## 7. 同步到四机（Git-tracked rsync）

```bash
cd /Users/chan/Documents/project/doc

# 1) 先确认管理目标和 Git-tracked 清单
bash spark/sync_to.sh --targets
bash spark/sync_to.sh --list | grep -E '^spark/christop/' | head

# 2) 预览
PYTHON_BIN=/Users/chan/miniforge3/bin/python3.14 bash spark/sync_to.sh --dry-run

# 3) 执行
PYTHON_BIN=/Users/chan/miniforge3/bin/python3.14 bash spark/sync_to.sh
```

要点：

- `sync_to.sh` 只同步 Git tracked 文件；`christop` 已初始化并纳入父仓/子模块清单。
- `PYTHON_BIN` 必须显式给 3.14：本地 3.9 解析不了 `spark_ds41f/cluster.py` 的 PEP 701 f-string。
- 同步只发 Git 清单内文件，`.env.christop` 实文件不上传；远端由 `deploy.sh` 生成。
- 站点文件和节点图是受管源码，不再靠手工 `scp`：`config/site.json`、
  `config/site-tp4-ring.json`、`config/nodes-ring4.json` 均随 Git tracked 清单同步。
- 不要为某个 target 单独复制 Netplan、relay、marker 或 SparkRing 主机文件；
  这些不属于 `/opt/doc/spark/christop`。

- 同步后校验：

```bash
ssh chan@192.168.2.180 '
  ls /opt/doc/spark/christop/start.sh /opt/doc/spark/christop/stop.sh \
     /opt/doc/spark/christop/.env.christop.example \
     /opt/doc/spark/christop/config/site.json \
     /opt/doc/spark/christop/config/site-tp4-ring.json \
     /opt/doc/spark/christop/config/nodes-ring4.json
  sha256sum /opt/doc/spark/christop/config/site-tp4-ring.json'
```

## 8. 构建与分发

### 8.1 构建前：停服务、选构建机

```bash
ssh chan@192.168.2.180 'cd /opt/doc/spark && ./deploy.sh stop'
```

确认四机零 target 容器、零 GPU compute：

```bash
for h in 192.168.2.180 192.168.2.161 192.168.2.102 192.168.2.238; do
  echo "== $h =="
ssh chan@"$h" 'docker ps -a --format "{{.Names}}" | grep -E "^christop-r[0-9]+$" || true
    nvidia-smi --query-compute-apps=pid,process_name,used_memory --format=csv,noheader || true
    awk "/MemAvailable/{printf \"MemAvailable %.1f GiB\\n\", \$2/1048576}" /proc/meminfo'
done
```

构建机要求：`MemAvailable ≥ 64 GiB`、`/` 剩余 ≥ 480 GiB。选满足条件的空闲节点（通常 stop 后任一节点）。

> 构建前先完成 §9.3 的 Magpie 供应商切换；`deploy.sh stop` 会停掉 `spark` 供应商的上游（本集群），
> 没有切换的话正在使用的会话会断。

### 8.2 准备与检查（构建机上）

```bash
ssh chan@192.168.2.180 '
  cd /opt/doc/spark/christop
  python3 bin/spark --cluster-config config/site-tp4-ring.json build prepare
  python3 bin/spark --cluster-config config/site-tp4-ring.json build check'
```

`build prepare` 需要 GitHub/HF/PyPI；先在该机导出代理（已核实可达）：

```bash
export HTTPS_PROXY=http://192.168.2.172:7890
export HTTP_PROXY=$HTTPS_PROXY
export NO_PROXY=localhost,127.0.0.1,192.168.0.0/16,10.0.0.0/8
```

（备选 `http://192.168.2.3:7890`。BuildKit 会自动把代理变量注入 `RUN`。）

### 8.3 构建

```bash
ssh chan@192.168.2.180 '
  cd /opt/doc/spark/christop
  python3 bin/spark --cluster-config config/site-tp4-ring.json \
    build image --apply --tag spark-ds41f:o1129'
```

- `build image` 要求本地 checkout 干净；先把 christop 改动提交到 `release/1126`。
- 不覆盖已有 tag；`o1129` 已存在时改用 `o1129-2` 并在部署记录写明原因。
- 记录 image ID 与 labels：

```bash
ssh chan@192.168.2.180 "docker image inspect spark-ds41f:o1129 --format '{{.Id}}'"
ssh chan@192.168.2.180 "docker image inspect spark-ds41f:o1129 --format '{{json .Config.Labels}}'" | jq .
```

必须与 `config/cluster.json` 的 `expected_labels` 一致：
`vllm.tree=f3783b0e…`、`nccl.tree=6af10aa7…`、`tilelang.tree=741806c7…`、
`tile_kernels.tree=cb2fa41c…`、`sparknet.tree=17394077…`。

### 8.4 分发（按当前 SparkRing 环序 a→b→c→d）

镜像约 27 GB，走 CX7 直连，避免管理网。逐跳 `docker save | ssh docker load`：

```bash
# 先由 common.ring 派生当前相邻路径；不要使用旧的 /30 地址
python3 spark/program.py ring-transfer-route --config spark/config.yaml

# a -> b（当前主平面 b 端 198.18.0.2）
ssh chan@192.168.2.180 \
  'docker save spark-ds41f:o1129 | ssh -o StrictHostKeyChecking=accept-new chan@198.18.0.2 docker load'

# b -> c（当前主平面 c 端 198.18.2.2）
ssh chan@192.168.2.161 \
  'docker save spark-ds41f:o1129 | ssh -o StrictHostKeyChecking=accept-new chan@198.18.2.2 docker load'

# c -> d（当前主平面 d 端 198.18.4.2）
ssh chan@192.168.2.102 \
  'docker save spark-ds41f:o1129 | ssh -o StrictHostKeyChecking=accept-new chan@198.18.4.2 docker load'
```

旧 `10.251.20.x` / `10.100.241.x` 地址属于历史 `/30` 配方，不再作为当前环网或
target 启动输入。实际邻居地址始终从 `config.yaml.common.ring` 和
`ring-transfer-route` 读取。

四机 image ID 必须一致：

```bash
for h in 192.168.2.180 192.168.2.161 192.168.2.102 192.168.2.238; do
  echo -n "$h "
  ssh chan@"$h" "docker image inspect spark-ds41f:o1129 --format '{{.Id}}'"
done
```

> 备选：`python3 bin/spark --cluster-config … build distribute --apply --tag spark-ds41f:o1129`
> （head→每节点，校验 ordered layers；不走环序，但更省事）。

## 9. 更新 config.yaml、受管环境、stop → start

### 9.1 回填 image

把 §8 的 `<BUILD_IMAGE_ID>` 写入 `spark/config.yaml` 的
`engines.christop.image_id`，并把 `image_version_label` 改为 `o1129`。

### 9.2 生成并核对受管环境

```bash
ssh chan@192.168.2.180 '
  cd /opt/doc/spark
  python3 program.py query-managed-env \
    --config config.yaml --target christop \
    --model deepseek-ai/DeepSeek-V4.1-Flash-1017'
```

必须看到：

```text
IMAGE=spark-ds41f:o1129
IMAGE_ID=sha256:<BUILD_IMAGE_ID>
TARGET_CONTAINER_PREFIX=christop
DS41F_MAX_NUM_SEQS=8
DS41F_MAX_MODEL_LEN=1048576
DS41F_MAX_NEW_TOKENS=65536
DS41F_THINKING_TOKEN_BUDGET=32768
DS41F_MAX_NUM_BATCHED_TOKENS=16384
DS41F_NUM_SPECULATIVE_TOKENS=5
DS41F_REASONING_EFFORT=50
DS41F_MASTER_PORT=25000
```

业务键不得作为同名容器环境泄漏：`site_serve.py` 只把它们写进 argv；`.env.christop.example` 里没有
`DS41F_MAX_*` / `DS41F_REASONING_EFFORT` 这类业务键（只有容器固定环境）。

受管 env 还会带 `API_KEY`、`DS41F_CONFIG_FILE`、`DS41F_ALLOW_UNVERIFIED_IMAGE` 等宿主键；
`start.sh` 用 `.env.christop.example` 做白名单比对，缺任何一个固定键就拒绝启动。
`GLOO_SOCKET_IFNAME`、`NCCL_SOCKET_IFNAME`、`TP_SOCKET_IFNAME` 当前应为空值；
`NCCL_IB_SUBNET_PREFIX_LEN=24`；这些值由父级从 `common.ring` 派生，不从 target 的
`site-tp4-ring.json` 手工复制。

### 9.3 切中转供应商（Magpie，192.168.2.3:3001）

`spark` 供应商的上游就是这台四节点集群本身：部署会停掉它，所以**启动前**先切到外部
`DeepSeek` 官方订阅供应商，否则正在用 Codex/Work 的会话会在部署窗口里断流。

顺序（不可颠倒）：

1. 打开 `http://192.168.2.3:3001`，进入供应商/路由设置。
2. **启用** `DeepSeek`（官方订阅）供应商。
3. **关闭** `spark` 供应商。
4. 确认当前生效供应商是 `DeepSeek`（请求一次，返回来自 192.168.2.180:8888）。
5. 再执行 §9.4 的 `deploy.sh stop`。

验收（切完、部署前）：

```bash
# 端口 3001 需要浏览器 cookie 才返回 200；未登录会返回 401 和说明文本，属正常。
curl -s -o /dev/null -w '%{http_code}\n' http://192.168.2.3:3001/
```

- 浏览器里供应商列表：`DeepSeek` = 启用，`spark` = 关闭。
- 部署完成、`christop` 起来后，按同样顺序反向恢复：启用 `spark`、关闭 `DeepSeek`
  （christop 使用 8888/deepseek；部署时只需确认当前上游是 Spark 而不是其他供应商）。

> 这一步只改 Magpie 的供应商开关，不碰集群；它和 `deploy.sh` 是两条独立链路。

### 9.4 stop → 零残留 → start

```bash
ssh chan@192.168.2.180 'cd /opt/doc/spark && ./deploy.sh stop'
```

四机零 target 容器、零 GPU compute 后（§9.3 的供应商切换已完成）：

```bash
ssh chan@192.168.2.180 'cd /opt/doc/spark && ./deploy.sh start --target=christop'
```

`deploy.sh start` 会先 `configure_env`、检查共享环网和 contract，再
`cleanup_before_start`（只停 christop 容器）再启动；四机 rank 由 launcher 按
rank 0..3 起，head 最后 ready。环网健康时不会执行 `sparkring setup`。

> 若 launcher 默认在启动前做 buddy defrag，可用 `DS41F_DEFRAGMENT_BEFORE_START=0` 临时关闭；
> 正常情况下保持开启（含 2 MiB 扫描）。

## 10. 运行态：参数是否被真实消费（红→绿）

### 10.1 容器状态

```bash
ssh chan@192.168.2.180 '
  docker inspect christop-r0 \
    --format "{{.Image}} {{.State.Status}} OOMKilled={{.State.OOMKilled}} RestartCount={{.RestartCount}}"'
```

期望：`sha256:<BUILD_IMAGE_ID> running OOMKilled=false RestartCount=0`。

### 10.2 argv（硬断言）

```bash
ssh chan@192.168.2.180 '
  docker inspect christop-r0 --format "{{json .Args}}" | python3 -c "
import json,sys
a=json.load(sys.stdin)
want={\"--max-num-seqs\":\"8\",\"--max-model-len\":\"1048576\",\"--max-num-batched-tokens\":\"16384\",
      \"--kv-cache-memory-bytes\":\"8421422080\",\"--long-prefill-token-threshold\":\"16336\",
      \"--max-cudagraph-capture-size\":\"48\",\"--master-port\":\"25000\",\"--port\":\"8888\",
      \"--api-key\":\"deepseek\"}
for k,v in want.items():
    i=a.index(k); assert a[i+1]==v,(k,a[i+1],v)
gen=json.loads(a[a.index(\"--override-generation-config\")+1])
assert gen[\"max_new_tokens\"]==65536 and gen[\"thinking_token_budget\"]==32768, gen
tmpl=json.loads(a[a.index(\"--default-chat-template-kwargs\")+1])
assert tmpl[\"enable_thinking\"] is False and tmpl[\"reasoning_effort\"]==50, tmpl
spec=json.loads(a[a.index(\"--speculative-config\")+1])
assert spec[\"num_speculative_tokens\"]==5, spec
comp=json.loads(a[a.index(\"--compilation-config\")+1])
assert max(comp[\"cudagraph_capture_sizes\"])==48, comp
assert \"/models/DeepSeek-V4.1-Flash-1017\" in a, a[:4]
print(\"argv OK\")
"'
```

### 10.3 环境（不得泄漏业务键）

```bash
ssh chan@192.168.2.180 '
  docker inspect christop-r0 --format "{{json .Config.Env}}" | python3 -c "
import json,sys
e=dict(x.split(\"=\",1) for x in json.load(sys.stdin))
for k in (\"DS41F_MAX_NUM_SEQS\",\"DS41F_MAX_MODEL_LEN\",\"DS41F_MAX_NEW_TOKENS\"):
    assert k not in e, k
assert e[\"VLLM_HOST_IP\"]==\"192.168.2.180\"
assert e[\"NCCL_IB_SUBNET_PREFIX_LEN\"]==\"24\", e[\"NCCL_IB_SUBNET_PREFIX_LEN\"]
assert e[\"GLOO_SOCKET_IFNAME\"]==\"\", e[\"GLOO_SOCKET_IFNAME\"]
assert e[\"NCCL_SOCKET_IFNAME\"]==\"\"
assert e[\"TP_SOCKET_IFNAME\"]==\"\"
assert e[\"NCCL_IB_GID_INDEX\"]==\"3\"
print(\"env OK\")
"'
```

### 10.4 启动日志关键行

```bash
ssh chan@192.168.2.180 '
  docker logs christop-r0 2>&1 |
  grep -E "non-default args|GPU KV cache size|Maximum concurrency|Copy drafts widen|GLP (file|steering on)"'
```

必须看到：

- `max_num_seqs=8`、`kv_cache_memory_bytes=8421422080`、`max_cudagraph_capture_size=48`
- `GPU KV cache size: 8,379,843 tokens`，`Maximum concurrency ... 7.99x`
- `Copy drafts widen ... from 16384 to <N>`（N>16384；官方 32 并发时是 16395，8 并发会更小，
  以实际日志为准，只要大于 16384 即说明 draft 行已被计入）
- `GLP file ... sha256=24e97d41...`、`GLP steering on ... alpha=2.0`

### 10.5 API

```bash
curl -fsS -H 'Authorization: Bearer deepseek' http://127.0.0.1:8888/v1/models
```

期望 `deepseek-v4.1-flash` 与 `deepseek-v4.1-flash-weightless`。

### 10.6 红→绿用例清单（必须实际跑）

| 用例 | RED（先） | GREEN（后） |
| --- | --- | --- |
| KV 固定池 | `required_kv_cache_bytes` 不存在 → AttributeError | 8 并发返回 `8,421,422,080`；32 并发返回 `17,716,740,096` |
| argv 映射 | launcher 仍输出 32/192/16192 | 输出 8/48/16336/8421422080 |
| 业务键不泄漏 | `DS41F_MAX_NUM_SEQS` 出现在容器 Env | 仅 argv 出现，Env 无 |
| vLLM 基线完整性 | 混入 post-tag `0872` 会改变 tree，doctor/build provenance 拒绝 | labels 为 `vllm.tree=f3783b0e…`；1126 自带循环检测测试通过 |
| name_pattern | doctor 报 unknown container key | profile 解析通过，四机按 rank 命名 |
| 模型/GLP | 容器挂载空 hub 或 GLP 缺失 | 权重可加载、GLP 启动行存在 |
| 业务键映射 | `render` 原始 argv：`--override-generation-config {"temperature":1.0,"top_p":1.0}`、无 `--default-chat-template-kwargs` | `site_serve.py` 后：`max_new_tokens=65536`、`thinking_token_budget=32768`、`enable_thinking=false` |

## 11. 功能门禁

### 11.1 live doctor（christop 自身，允许已知 mount 差异）

```bash
ssh chan@192.168.2.180 '
  cd /opt/doc/spark/christop
  python3 bin/spark --cluster-config config/site-tp4-ring.json doctor --live'
```

> 若因“父级 launcher 单挂载 vs christop 期望双挂载”报 mount 差异，记录为已知差异；
> 硬门禁以 §10 的 docker inspect 断言为准。

### 11.2 tool_gate

```bash
ssh chan@192.168.2.180 '
  cd /opt/doc/spark/christop
  python3 scripts/tool_gate.py --base http://127.0.0.1:8888/v1 \
    --api-key deepseek --temperatures 0.0,0.3 \
    --out results/private/o1129/tool-gate.json'
```

期望 `80/80 strict PASS`、`0 derailments`。

### 11.3 determinism

```bash
ssh chan@192.168.2.180 '
  cd /opt/doc/spark/christop
  python3 scripts/sonar_determinism.py --tokens 192 --long-lines 700 --wide \
    http://127.0.0.1:8888'
```

期望 `token_diffs=0`、`logprob_diffs=0`、`identical=true`。

### 11.4 release tests（镜像内）

- 1126 官方参考：174 文件 `12,082 passed / 356 skipped / 0 failed`。
- 必须包含并跑 1126 自带的：
  `tests/v1/core/test_repetition_detection.py`、`tests/v1/worker/test_gpu_thinking_budget.py`。
- 记录 manifest 与 verdict 到 `experiments/2026-11-29-christop-1126/validation/release-tests/`。

### 11.5 循环与输出预算（1126 自带 `0656/0674/0679`）

```bash
ssh chan@192.168.2.180 '
  docker exec christop-r0 python3 -c "
from vllm.v1.core.sched.utils import detect_thinking_loop
assert detect_thinking_loop([44, 48] * 12) == (\"contiguous_short\", 2, 12)
print(\"1126 loop detector OK\")"'
```

Responses API `max_output_tokens=65536` 必须 `status=completed`、`incomplete_details=null`；
`--override-generation-config` 含 `"thinking_token_budget":32768`。

## 12. 性能验收（2 次 boot）

### 12.1 口径

- 两次独立 boot：`b1`、`b2`；每次先 `deploy.sh stop`，确认零残留，再 start。
- 同一参数点取两轮合并均值；**≥ 官方 99%** 为 PASS，允许 ≤1% 负浮动。
- `c1` 同时记录两种口径：single-stream suite（README 的 89.5）与 decode matrix prose/code c1。
- prefill 只认 release suite 的 source-text 冷预填（32K/131K/262K/524K/1M，每尺寸 3 样本）。
- 性能验收使用 dev profile（`VLLM_SERVER_DEV_MODE=1`），完成后恢复生产 profile（0）再启动一次。

### 12.2 官方 1126 参照（tp4-ring）

| decode matrix（thinking off，256 tok） | 官方 tok/s | 99% 下限 |
| --- | ---: | ---: |
| prose c1 / c2 / c4 | 84.823 / 147.468 / 280.741 | 83.975 / 145.993 / 277.934 |
| code c1 / c2 / c4 | 105.375 / 168.679 / 321.064 | 104.321 / 166.992 / 317.853 |
| single-stream c1（README 89.5） | 89.543 | 88.648 |

| source-text prefill | 官方 tok/s | 99% 下限 |
| ---: | ---: | ---: |
| 32K | 9,729.189 | 9,631.897 |
| 131K | 10,272.493 | 10,169.768 |
| 262K | 10,252.712 | 10,150.185 |
| 524K | 10,067.243 | 9,966.571 |
| 1M | 9,685.897 | 9,589.039 |

suite digest：release `2c169872…`、single-stream `7c59b27e…`、sampled `ab647d38…`。
参照文件：`manifests/suites/2026-11-26-spark-ds41f-1126-tp4*/`、
`manifests/benchmarks/2026-11-26-spark-ds41f-1126-tp4.json`。

### 12.3 每轮命令

每轮 **两次启动**：先生产 profile 测 single-stream + decode（不需要 dev RPC），再 dev profile 跑 release
suite（engine grid 需要 `VLLM_SERVER_DEV_MODE=1`）。切换 profile 时同样先 stop。

```bash
# ---- 启动 A：生产 profile（dev mode = 0） ----
ssh chan@192.168.2.180 '
  cd /opt/doc/spark
  ./deploy.sh stop
  ./deploy.sh start --target=christop'

# 1) c1（README 口径）
ssh chan@192.168.2.180 '
  cd /opt/doc/spark/christop
  SPARK_DS41F_API_KEY=deepseek python3 bin/spark \
    --cluster-config config/site-tp4-ring.json \
    bench --suite single-stream --url http://127.0.0.1:8888 \
    --compare manifests/suites/2026-11-26-spark-ds41f-1126-tp4-single-stream \
    --tolerance 1 --output results/private/o1129/b1-single-stream'

# 2) decode matrix c1/c2/c4（prose/code）
ssh chan@192.168.2.180 '
  cd /opt/doc/spark/christop
  SPARK_DS41F_API_KEY=deepseek python3 bin/spark \
    --cluster-config config/site-tp4-ring.json \
    bench --suites decode --concurrency 1,2,4 --url http://127.0.0.1:8888 \
    --compare manifests/benchmarks/2026-11-26-spark-ds41f-1126-tp4.json \
    --tolerance 1 --output results/private/o1129/b1-decode'

# ---- 启动 B：dev profile（dev mode = 1），跑 release suite 的 prefill ----
# dev profile 与 site profile 同目录（受管源码）；把 config.yaml 的
# engines.christop.ds41f_config_file 临时指向 config/site-tp4-ring-dev.json，
# 再 stop/start；验收后改回 config/site-tp4-ring.json。
ssh chan@192.168.2.180 '
  cd /opt/doc/spark
  ./deploy.sh stop
  ./deploy.sh start --target=christop'

ssh chan@192.168.2.180 '
  cd /opt/doc/spark/christop
  SPARK_DS41F_API_KEY=deepseek python3 bin/spark \
    --cluster-config config/site-tp4-ring-dev.json \
    bench --suite release --url http://127.0.0.1:8888 \
    --compare manifests/suites/2026-11-26-spark-ds41f-1126-tp4 \
    --tolerance 1 --output results/private/o1129/b1-release'
```

> `DS41F_CONFIG_FILE` 由父级 `deploy.sh` 写入受管 env（`program.py query-managed-env` 的
> `DS41F_CONFIG_FILE`）；直接改 `config.yaml` 的 `ds41f_config_file` 更稳，避免临时变量与
> `deploy.sh stop` 读到的旧值不一致。推荐做法：验收前把 `engines.christop.ds41f_config_file`
> 临时改为 dev profile，验收后改回生产 profile 再 stop/start 一次。

`b2` 重复上述两次启动与三组命令，输出前缀改 `b2-*`。若 `bench` 因 live doctor 的已知 mount 差异拒绝，
加 `--allow-mismatch` 并在记录中写明原因。

### 12.4 结果记录模板

| 指标 | 官方 | b1 | b2 | 两轮均值 | 差值 | 99% 门禁 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| prose c1/c2/c4 | 84.823/147.468/280.741 | | | | | |
| code c1/c2/c4 | 105.375/168.679/321.064 | | | | | |
| single-stream c1 | 89.543 | | | | | |
| prefill 32K/131K/262K/524K/1M | 9,729/10,272/10,253/10,067/9,686 | | | | | |

判定：全部 ≥99% 为 PASS；任一项 <99% 记为 HOLD，并附原始 JSON 路径与差值，不得写 PASS。

### 12.5 收尾

```bash
# 恢复生产 profile（dev mode=0）并重新启动
ssh chan@192.168.2.180 '
  cd /opt/doc/spark
  ./deploy.sh stop
  ./deploy.sh start --target=christop'
# 重新锁定 GPU 频率
for h in 192.168.2.180 192.168.2.161 192.168.2.102 192.168.2.238; do
  ssh chan@"$h" 'sudo -n nvidia-smi -lgc 2400,3003'
done
```

## 13. 证据落盘

```text
spark/christop/experiments/2026-11-29-christop-1126/
  README.md
  deployment-record.json
  tp4-ring.json
  tp4-ring-dev.json
  validation/
    doctor-live.txt
    tool-gate.json
    determinism-wide.jsonl
    argv.txt
    env.txt
    startup-keylines.txt
    api-smoke.json
    loop-detector.txt
    responses-max-output-tokens.json
    release-tests/
  performance/
    b1-single-stream/ b1-decode/ b1-release/
    b2-single-stream/ b2-decode/ b2-release/
    summary.json
```

`deployment-record.json` 至少记录：

- 源码：`release/1126` / `890f8654` / 官方 tag `spark-ds41f-1126`
- 镜像：tag、image ID、四机 ID、labels（vllm/tilelang/tilelang/tile_kernels/sparknet/nccl）
- 业务参数：`engines.christop.max_request=4`、`max_token=1048576`、`max_tokens=65536`、
  `max_num_batched_tokens=16384`、`thinking_token_budget=32768`、`reasoning_effort=50`
- 派生：KV `8,421,422,080`、rows `48`、long-prefill `16,336`、capture ladder、pool blocks `36,962`
- 让渡内存：`9,295,318,016 B（8.6569 GiB）`
- 基线：官方 1126 的 vLLM tree `f3783b0e…`（742 patches，不含 post-tag `0872`）
- 站点适配：`required_kv_cache_bytes`、`name_pattern`、`/24` 校验、派生参数重算、
  `site_serve` 业务键映射、模型路径重挂载、API 健康检查鉴权、2 MiB defrag、BuildKit 代理注入
- 隔离：源码 `/opt/doc/spark/christop`、容器 `christop-r{rank}`、assets `/opt/runtime_assets/christop`、
  env `.env.christop`、端口 `8888`、api_key `deepseek`
- 门禁：API、tool_gate、determinism、release tests、loop detector、Responses 65536
- 性能：b1/b2 原始路径、两轮均值、逐点差值、99% 判定
- 运行态：最低 `MemAvailable`、swap、OOM/restart

## 14. 验收清单

### 源码与配置
- [ ] christop 在 `release/1126`，工作区干净（`ds_deploy.md`、profile、修复已提交）
- [ ] 9 项站点适配已补（含 `/24` 校验、派生参数重算、`site_serve` 映射、模型路径重挂载、API 健康检查鉴权、BuildKit 代理注入），红→绿用例通过
- [ ] vLLM 源码树保持 1126 原样，未混入 `0872` 或任何 deepseek/candidate-77 补丁
- [ ] `.env.christop.example` 存在且 88 个固定键完整
- [ ] `start.sh serve --dry-run` 四个 rank 都含 `--api-key deepseek`、`--port 8888`
- [ ] `config/site.json`=`tp4-ring`，受管 `nodes-ring4.json` head=`192.168.2.180`
- [ ] site profile `doctor` = `configuration OK`
- [ ] `render dgx1` 断言 8/48/16336/8421422080 通过

### 父级 target
- [ ] `deploy.sh` / `program.py` / `doctor.py` / `sync_to.sh` 已接入 christop
- [ ] christop `start.sh` / `stop.sh` 已新增，`render` 输出与 §6.2 断言一致
- [ ] `query-managed-env --target christop` 输出 §9.2 全部键
- [ ] `bash spark/sync_to.sh --list` 含 `spark/christop/`
- [ ] rsync 后远端文件 sha256 与本地一致

### 镜像
- [ ] `build prepare/check` 通过
- [ ] `spark-ds41f:o1129` 构建成功，labels 与 `expected_labels` 一致
- [ ] 四机 image ID 一致（a→b→c→d 分发）
- [ ] 镜像 `vllm.tree=f3783b0e…`，并含 `test_repetition_detection.py` / `test_gpu_thinking_budget.py`

### 运行
- [ ] Magpie（192.168.2.3:3001）已启用 `DeepSeek`、关闭 `spark`，再执行 stop/start
- [ ] 每次启动前 `deploy.sh stop`，四机零残留
- [ ] `christop-r0..3` 全部 running，`OOMKilled=false`、`RestartCount=0`
- [ ] argv/env 断言通过，业务键未泄漏
- [ ] 容器 env 的 `NCCL_IB_SUBNET_PREFIX_LEN=24`、三个 `*_SOCKET_IFNAME` 为空
- [ ] 日志 KV `8,379,843 tokens`、concurrency 7.99x、GLP alpha 2.0
- [ ] API `/v1/models` 返回两个模型名

### 门禁
- [ ] `tool_gate` 80/80
- [ ] determinism 0 token / 0 logprob
- [ ] release tests 0 failed；`test_repetition_detection.py` 通过
- [ ] 1126 loop detector `("contiguous_short",2,12)`
- [ ] Responses `max_output_tokens=65536` → `completed`、`incomplete_details=null`

### 性能
- [ ] b1/b2 两次 boot 完成
- [ ] prose/code c1/c2/c4 两轮均值 ≥99%
- [ ] single-stream c1 ≥88.648
- [ ] prefill 32K..1M 两轮均值 ≥99%
- [ ] 结果写入 `summary.json`，PASS/HOLD 如实标注
- [ ] 收尾恢复生产 profile，GPU 频率锁 `2400,3003`

## 15. 回滚

```bash
# 回到 christop 当前生产配方
ssh chan@192.168.2.180 'cd /opt/doc/spark && ./deploy.sh stop'
ssh chan@192.168.2.180 'cd /opt/doc/spark && ./deploy.sh start --target=christop'
```

- 不删除 `spark-ds41f:o1129` 与 `experiments/2026-11-29-christop-1126/`，保留复现证据。
- JIT 缓存独立在 `/opt/runtime_assets/christop/cache`，回滚不影响 x1129。

## 16. 与已退役 deepseek 的“同思想、不同源码”对照表

| 检查项 | deepseek（历史）的做法 | christop（当前）的对齐方式 | 是否共用代码 |
| --- | --- | --- | --- |
| 固定 argv 来源 | `start-tp4.sh` 内嵌 77 项 | `bin/spark render` 从 `config/cluster.json` + site profile 渲染 | 否 |
| 业务键 → vLLM flag | `site_common_serve_rows()`（bash+python 内联） | `scripts/site_serve.py`（独立模块，可单测） | 否 |
| 固定容器环境 | `.env.deepseek.example`（87 键） | `.env.christop.example`（88 键，由 christop recipe 生成） | 否 |
| 受管 env 键完整性 | 启动器 `container_env_rows()` 比对模板 | `start.sh` 的 `missing` 比对 + `site_serve.py` 必填校验 | 否 |
| KV 固定池 | `kv_capacity.required_kv_cache_bytes` | 同一算法，但由 christop 自己的 `scripts/site_serve.py` 调用 | 算法相同，文件独立 |
| 8 并发派生 | `site_common_serve_rows` 算 rows/threshold | `site_serve.py` + `recipe._recompute_derived_serve_args` | 否 |
| 循环检测 | vLLM `0656/0674/0679`（x1129 另带 `0872`） | 1126 自带 `0656/0674/0679`，不携带 `0872` | 否 |
| 启动顺序 | rank 1..3 → rank 0 | 同 | 否（各自脚本） |
| 内存守卫 | `scripts/memguard-start.sh` | 复用同一脚本（上游文件，非 target 代码） | 是（上游脚本） |
| 停服务 | `stop.sh` + `deploy.sh stop` | 同形，但容器前缀 `christop-` | 否 |
| 环网 | 旧 target 曾各自维护 mesh/netplan | `config.yaml.common.ring` + `spark/ring_mesh` 唯一共享；christop 不建自己的环网 | 仅共享父级环网 |

**允许共用的只有上游/父级**：`scripts/memguard-start.sh`、`scripts/recipe.py`、`scripts/kv_capacity.py`、
`spark/config.yaml` 的 `common.*`。已退役 `deepseek/` 不再作为当前部署或回退 target；
其 launcher、env 模板、site profile 和实验结果只在历史记录中保留。

## 17. 执行顺序（一页流）

```text
[本地] 9 项站点适配 + 单测 + doctor + dry-run 断言
   ↓
[父级] config.yaml 新增 christop；deploy.sh/program.py/doctor.py/sync_to.sh 接入
   ↓
[同步] bash spark/sync_to.sh --dry-run → bash spark/sync_to.sh；站点/节点图均来自 Git tracked 源码
   ↓
[环网] sparkring fabric verify + ring_mesh_contract；健康不 setup，多 target 先协调窗口
   ↓
[Magpie] 192.168.2.3:3001 启用 DeepSeek、关闭 spark        ← 部署窗口的断流保护
   ↓
[构建] deploy.sh stop → build prepare/check → build image --tag o1129 → 记录 image ID/labels
   ↓
[分发] docker save | ssh docker load：a→b→c→d；四机 image ID 一致
   ↓
[配置] config.yaml 回填 image_id；query-managed-env --target christop 核对
   ↓
[启动] deploy.sh stop（零残留）→ deploy.sh start --target=christop
   ↓
[验证] argv/env/日志断言 → tool_gate → determinism → release tests → loop detector
   ↓
[性能] b1/b2 两次 boot：prose/code c1,c2,c4 + prefill 32K..1M，≥官方 99%
   ↓
[收尾] 恢复生产 profile；GPU 频率锁 2400,3003；证据落盘；按需恢复 Magpie 供应商
```

## 18. 相对旧 `ds_deploy.md` 的删减

已删除：x1128/x1129 历史与 32 并发验收配方、`tp3-triangle` N/A 讨论、deepseek 子模块专属路径、
deepseek `start-tp4.sh` 的 77 项内嵌 argv、旧 12.4 的固定结果表（改为本轮模板）、
post-tag `0872` 补丁、`bge` 手工 target 长说明（保留一句“bge/inkling 手动控制”）。

保留并强化：stop→start、二进制/参数二分、`docker save|load` 环序分发、代理、红→绿参数消费、
两轮性能均值、部署记录落盘。

## 19. 部署后清理（已完成）

2026-11-30 清理只删除可重建的构建缓存与明确的临时文件，不触碰生产/回滚镜像或运行容器：

- 删除构建专用 clone `/home/chan/christop-build-a8af1ae5`（约 4.8 GiB）。
- 删除四节点 Docker Build Cache：spark-a 15.43 GiB，b/c/d 无缓存。
- 删除 pending 测试镜像 `f06b409ddbd5`（`python:3.12-slim` 测试层；无 tag）。
- 删除本地与 spark-a 的 christop Git bundle、dry-run/argv/env 临时文件、空计划目录，
  以及 `/tmp` 中本次构建创建的 proxytest 与 SSH 临时 socket 目录。
- 构建 receipt 先保存为 `experiments/2026-11-29-christop-1126/build/o1129-build-receipt.json`。

保留 `spark-ds41f:o1129`（运行镜像）。旧 `spark-ds41f:x1129`、`spark-ds41f:x1128`
已按用户要求从四机删除，不再作为回滚镜像。保留 `/opt/runtime_assets/christop/cache`：
这是运行服务的 JIT 缓存，不是 Docker Build Cache，在线删除会增加下一次启动耗时。

> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 喀斯特溶洞探洞线路精排与洞穴形态打散及水位重排引擎 (`caving_karst_rank`)

面向洞穴探险领队与喀斯特地下河线路调度人员的纯 Python 3.11 标准库后端排序与风控引擎。系统接收领队探洞简报（SRT 单绳技术等级、防浸水等级、期望洞穴形态与人数/垂深约束），对溶洞候选线路执行地下河水文特征 Welford 稳健归一化、批不变性精排与自由能 OOD 拒判、竖井/水洞/旱洞形态均衡打散及最大余额配额分配、暗河涨水 UTC 半开区间 `[start, end)` 拦截与时效重排，并基于 SQLite WAL 乐观锁管理策略版本与 SHA-256 哈希链审计日志。

## 核心子包架构

| 子包 | 职责 |
|---|---|
| `caver_pref_prep` | 领队简报清洗（BOM/零宽/全角数字）、SRT 等级、防浸水等级、洞穴形态偏好与人数/垂深解析 |
| `siphon_welford_norm` | 单趟 Welford 水文特征（流量、虹吸水位、浊度、滴水量、温度）均值方差归一化，防 `1e5` 大偏移相消与零方差除零 |
| `passage_match_ranker` | 批不变性候选评分（`batch=1` 与补齐 `batch=8` 一致）、`±500` 平移 LogSumExp/Softmax、温度缩放校准、Helmholtz 自由能 OOD 拒判与内容寻址缓存（补报水位即换键，重试不命中旧排位） |
| `morph_div_mix` | 竖井（`shaft`）、暗河水洞（`stream`）、旱洞廊道（`dry_gallery`）滑动窗口打散与 `Decimal` Hamilton 最大余额法配额守恒分配 |
| `flood_surge_rerank` | 暗河涨水 UTC 半开区间 `[start, end)` 剔除、多涨水窗重叠检测与临期避险重排（涨水窗/全局拉黑纳入缓存指纹） |
| `karst_policy_vault` | SQLite WAL `BEGIN IMMEDIATE` 乐观锁策略发布/回滚，生成 `config_hash` 并广播失效下游缓存 |
| `cavern_rank_journal` | SHA-256 哈希链排序日志、链条防篡改核验与临时文件 `fsync + os.replace` 原子导出；发排程与版本核验同事务提交，并发回滚下失效策略不出单 |
| `karst_ranking_eval` | 离线 `NDCG@k`、`MRR`、`Recall@k`、形态多样性与校准 ECE 评估（安全处理空相关集/全负例分桶） |

## 合报与补报一致性保障

- **补报水位即重排**：评分/涨水缓存以简报内容、候选水文载荷与 Welford 快照指纹寻址；`POST /api/v1/hydro/report`（或 `KarstRankPipeline.apply_water_level_reports`）合入晚到水位后，重试自动重新评分，安全分与最终排位即时反映新水位。
- **多队合报 = 逐队办理**：`run_batch_ranking` / `POST /api/v1/rerank/batch` 逐队流式处理，候选乱序或夹空位（`null` 槽）时各队得分与排位与逐队办理逐分一致；单队异常不阻塞其余队伍按时出单。
- **回滚发单门禁**：排程在 `BEGIN IMMEDIATE` 事务内核验策略版本仍是生效版才落账发出；并发回滚命中时按新策略重算（有界重试），仍无法出单的队伍标记 `emitted=false` 并由系统判定放行范围。
- **千队合报内存有界**：批处理逐队即产即抛，千队合报峰值内存不超过逐队收齐结果的两倍。

## 快速运行

### 运行全部单元测试
```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### CLI 子命令
```bash
PYTHONPATH=src python3 -m caving_karst_rank.cli demo
PYTHONPATH=src python3 -m caving_karst_rank.cli degraded
PYTHONPATH=src python3 -m caving_karst_rank.cli rerank --brief "L3 队员6人 IPX7 竖井 水洞 垂深120m" --target-time "2026-06-15T10:00:00+08:00"
PYTHONPATH=src python3 -m caving_karst_rank.cli batch --briefs-file briefs.json
PYTHONPATH=src python3 -m caving_karst_rank.cli policy show
PYTHONPATH=src python3 -m caving_karst_rank.cli eval --bench sample_data/karst_eval_bench.json
```

### 启动 HTTP 服务
```bash
PYTHONPATH=src python3 -m caving_karst_rank.server --host 0.0.0.0 --port 8000
```
或通过 Docker Compose 在端口 `20015` 启动：
```bash
docker compose up --build
```

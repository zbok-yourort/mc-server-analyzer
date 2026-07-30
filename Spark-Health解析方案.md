# Spark Health 解析方案（基于实际输出）

> 基于 Spark v1.10.152 在 Paper 服务端上的实际 `/spark health` 输出

---

## 实际输出格式分析

### 原始输出

```
> TPS from last 5s, 10s, 1m, 5m, 15m:
    20.0, 20.0, 19.68, 19.93, 19.98
> Tick durations (min/med/95%ile/max ms) from last 10s, 1m:
    9.4/14.0/25.6/92.7; 0.2/11.1/36.5/794.4
> CPU usage from last 10s, 1m, 15m:
    49%, 44%, 44%  (system)
    49%, 44%, 44%  (process)
> Memory usage:
    1.9 GB / 14.6 GB   (12%)
    [┃┃┃┃┃┃┃╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻╻]
> Disk usage:
    45.4 TB / 58.3 TB   (77%)
    [┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃┃╻╻╻╻╻╻╻╻╻╻┻╻┻╻┻]
```

### 与原方案假设的差异

| 字段 | 原假设 | 实际 | 影响 |
|------|--------|------|------|
| TPS | 3 个值（1m/5m/15m） | **5 个值**（5s/10s/1m/5m/15m） | 多了短时窗口，更好——能捕捉突发卡顿 |
| Tick durations | MSPT 3 个均值 | **2 组 × 4 个百分位值**（min/med/95th/max） | 数据比假设丰富得多，百分位比均值更有价值 |
| CPU | 2 个值（system/process） | **2 行 × 3 个时间窗口**（10s/1m/15m） | 多了时间维度 |
| Memory | MB 单位 | **GB 单位** | 正则要兼容两种单位 |
| Disk | GB 单位 | **TB 单位** | 正则要兼容 GB/TB |
| 进度条 | 无 | **Unicode 进度条** `[┃┃╻╻...]` | 解析时要跳过或过滤 |

### 数据结构定义

```
TPS: 5 个值
  [0] 5s    [1] 10s    [2] 1m    [3] 5m    [4] 15m

Tick durations: 2 组，每组 4 个百分位
  组1 (10s): min / med / 95th / max
  组2 (1m):  min / med / 95th / max

CPU: 2 行 × 3 个时间窗口
  system:  10s / 1m / 15m
  process: 10s / 1m / 15m

Memory: used / total / percent (单位可能是 GB 或 MB)

Disk: used / total / percent (单位可能是 GB 或 TB)
```

---

## 修正后的正则解析方案

### TPS

```python
# 匹配: "> TPS from last 5s, 10s, 1m, 5m, 15m:\n    20.0, 20.0, 19.68, 19.93, 19.98"
tps_pattern = re.compile(
    r'TPS from last.*?:\s*\n\s*'
    r'([\d.]+),\s*([\d.]+),\s*([\d.]+),\s*([\d.]+),\s*([\d.]+)'
)
# group(1)-(5) = tps_5s, tps_10s, tps_1m, tps_5m, tps_15m
```

### Tick durations（最重要的指标）

```python
# 匹配: "> Tick durations (min/med/95%ile/max ms) from last 10s, 1m:\n    9.4/14.0/25.6/92.7; 0.2/11.1/36.5/794.4"
tick_pattern = re.compile(
    r'Tick durations.*?:\s*\n\s*'
    r'([\d.]+)/([\d.]+)/([\d.]+)/([\d.]+);\s*'  # 10s 组: min/med/95th/max
    r'([\d.]+)/([\d.]+)/([\d.]+)/([\d.]+)'       # 1m 组: min/med/95th/max
)
# group 1-4 = 10s: min, med, 95th, max
# group 5-8 = 1m:  min, med, 95th, max
```

**关键指标：`max` 值。** 正常 <50ms。如果 max > 100ms 说明有卡顿尖峰，即使 TPS 看起来正常。这次输出的 794.4ms 就是个典型例子——TPS 均值 19.68 看着没问题，但有一次 tick 卡了将近 800ms。

### CPU

```python
# 匹配两行:
#   "    49%, 44%, 44%  (system)"
#   "    49%, 44%, 44%  (process)"
cpu_system_pattern = re.compile(
    r'([\d.]+)%,\s*([\d.]+)%,\s*([\d.]+)%\s*\(system\)'
)
cpu_process_pattern = re.compile(
    r'([\d.]+)%,\s*([\d.]+)%,\s*([\d.]+)%\s*\(process\)'
)
# group 1-3 = 10s, 1m, 15m
```

### Memory（兼容 GB/MB）

```python
# 匹配: "    1.9 GB / 14.6 GB   (12%)" 或 "    1024 MB / 4096 MB   (25%)"
mem_pattern = re.compile(
    r'([\d.]+)\s*(GB|MB)\s*/\s*([\d.]+)\s*(GB|MB)\s*\(([\d.]+)%\)'
)
# 统一转换为 MB 存储
```

### Disk（兼容 TB/GB）

```python
# 匹配: "    45.4 TB / 58.3 TB   (77%)" 或 "    12.3 GB / 100.0 GB   (12.3%)"
disk_pattern = re.compile(
    r'([\d.]+)\s*(TB|GB|MB)\s*/\s*([\d.]+)\s*(TB|GB|MB)\s*\(([\d.]+)%\)'
)
# 统一转换为 GB 存储
```

### 过滤进度条

```python
# 进度条行特征: 以 [ 开头，包含 ┃ 或 ╻ 字符
def is_progress_bar(line: str) -> bool:
    return line.strip().startswith('[') and ('┃' in line or '╻' in line)
```

---

## 解析后的数据结构

```python
@dataclass
class SparkHealth:
    timestamp: str           # 采集时间 ISO 格式
    spark_version: str       # "v1.10.152"

    # TPS (5个时间窗口)
    tps_5s: float
    tps_10s: float
    tps_1m: float
    tps_5m: float
    tps_15m: float

    # Tick durations - 10s 窗口
    tick_10s_min: float      # 最小 tick 耗时 ms
    tick_10s_med: float      # 中位数
    tick_10s_p95: float      # 95 百分位
    tick_10s_max: float      # 最大值 ← 关键异常检测指标

    # Tick durations - 1m 窗口
    tick_1m_min: float
    tick_1m_med: float
    tick_1m_p95: float
    tick_1m_max: float       # ← 关键异常检测指标

    # CPU (system + process, 各3个时间窗口)
    cpu_sys_10s: float
    cpu_sys_1m: float
    cpu_sys_15m: float
    cpu_proc_10s: float
    cpu_proc_1m: float
    cpu_proc_15m: float

    # Memory
    mem_used_mb: int         # 统一转 MB
    mem_total_mb: int
    mem_percent: float

    # Disk
    disk_used_gb: float      # 统一转 GB
    disk_total_gb: float
    disk_percent: float
```

---

## 异常检测规则（基于实际数据）

基于这次实际输出，异常检测不能只看 TPS，必须结合 tick durations：

| 指标 | 正常 | 警告 | 严重 |
|------|------|------|------|
| TPS 1m | >18 | 15-18 | <15 |
| TPS 5s | >18 | 15-18 | <15 |
| tick_1m_max | <50ms | 50-200ms | >200ms |
| tick_1m_p95 | <40ms | 40-50ms | >50ms |
| tick_10s_max | <50ms | 50-100ms | >100ms |
| CPU process 1m | <60% | 60-80% | >80% |
| Memory | <70% | 70-85% | >85% |
| Disk | <80% | 80-90% | >90% |

**特别注意：TPS 正常 + tick_max 异常 = 隐藏的卡顿问题。** 这正是你这次输出展示的情况——TPS 19.68 看着没问题，但 tick_1m_max 是 794.4ms，玩家一定感觉到了卡顿。这种"均值掩盖尖峰"的发现，就是产品的核心价值。

---

## RCON 输出注意事项

以上输出来自服务器控制台日志。通过 RCON 执行 `spark health` 时，返回格式可能略有差异：

1. **可能缺少 `[timestamp INFO]:` 前缀** — RCON 返回的是纯文本，不带日志前缀
2. **可能有颜色代码** — 如果通过游戏内命令执行，文本可能包含 Minecraft 颜色代码（`§a`, `§7` 等），需要用 `re.sub(r'§[0-9a-fk-or]', '', text)` 清除
3. **建议验证** — 在 Agent 开发时，先通过 RCON 手动跑一次 `spark health`，把 RCON 返回的原始文本跟控制台输出对比，确认格式差异

验证方法：
```bash
# 用 mcrcon 命令行工具测试（如果装了的话）
mcrcon -H 127.0.0.1 -P 25575 -p "your_password" "spark health"
# 或者用 Python mcrcon 库跑一次，打印 raw response
```

# MC Server Analyzer

MC 服务器智能分析助手 -- 通过 AI 分析服务器性能指标和玩家行为，生成可执行的运营洞察日报。

SaaS 后端（FastAPI + APScheduler + SQLite）+ 轻量 Agent（RCON / Spark / 日志采集），支持 Linux / Windows / Docker / MCSManager 多部署形态。

> **本项目使用氛围编程（Vibe Coding）开发** -- 全部代码由 AI 辅助生成，人工负责需求定义、架构决策与验收测试。

## 架构

```
MC 服务器
  ├─ logs/latest.log ──────┐
  ├─ RCON (25575) ─────────┤
  └─ Spark 插件 ───────────┤
                           ▼
                    ┌─────────────┐
                    │   Agent      │  单文件 Python，可打包为二进制
                    │  (mc_agent)  │  跨平台：Linux / Windows
                    └──────┬──────┘
                           │ HTTPS POST
                           ▼
                    ┌─────────────┐
                    │  SaaS 后端   │  FastAPI + SQLite + APScheduler
                    │  (app.py)    │  DeepSeek R1 深度推理生成日报
                    └──────┬──────┘
                           │
                    日报 Web 页面 / Discord Webhook
```

## 项目结构

```
mc-server-analyzer/
├── agent/                  # 部署在 MC 服务器上
│   ├── mc_agent.py         # Agent 主程序（单文件，含详细设计注释）
│   ├── config.yml          # Agent 配置模板
│   ├── build.py            # 一键打包脚本（Windows exe + Linux ELF）
│   └── requirements.txt    # Python 依赖
├── server/                 # 部署在 SaaS 后端服务器上
│   ├── app.py              # SaaS 后端（FastAPI + SQLite + 定时日报）
│   ├── config.yml          # 后端配置
│   ├── knowledge_base.yml  # 运维知识库（确定性方案）
│   └── requirements.txt    # Python 依赖
└── README.md
```

## Agent 采集能力

### Spark Health 五层降级策略

| 路径 | 触发方式 | 输出读取 | 适用场景 |
|------|----------|----------|----------|
| 1 | 控制台 `--upload` | Spark Raw JSON | 最稳定，拿到完整结构化指标 |
| 2 | 控制台命令 | 日志文本解析 | 控制台可用但 upload 失败 |
| 3 | RCON 触发 | 日志文本解析 | Windows 跨会话 / Linux procfs 不可写 |
| 4 | RCON 直接返回 | RCON 响应 | 仅原版命令有效（spark 无返回） |
| 5 | RCON `/tps` | RCON 响应 | 最后兜底，仅 TPS |

### 部署模式

| 模式 | 适用场景 | 命令发送 | 日志读取 |
|------|----------|----------|----------|
| 直连模式 | Agent 与 MC 同机运行 | /proc/fd（Linux）或 Win32 控制台注入（Windows） | 本地文件 |
| MCSManager 模式 | 面板托管，Agent 跑在别处 | 面板 API | 面板 outputlog API |

### 支持的服务端核心

Paper, Spigot, Purpur, Fabric, Forge, NeoForge, Leaf, Leaves, Lophine, Vanilla

## 部署步骤

### 第一步：部署 SaaS 后端

```bash
# 1. 上传 server/ 目录到服务器
scp -r server/ root@your-server:~/msa/

# 2. 安装依赖
cd ~/msa/server
pip3 install -r requirements.txt

# 3. 编辑配置（填入 DeepSeek API key）
nano config.yml

# 4. 启动
python3 app.py --config config.yml

# 5. 验证
curl http://localhost:8000/api/v1/health

# 6. 注册服务器（获得 server_id 和 api_key）
curl -X POST http://localhost:8000/api/v1/admin/register \
  -H "Content-Type: application/json" \
  -d '{"name":"我的服务器","discord_webhook":""}'
```

API 文档：启动后访问 `http://your-server:8000/docs`

### 第二步：在 MC 服务器上部署 Agent

#### 方式 A：二进制部署（推荐）

```bash
# 1. 在开发机上一键打包（Windows 上运行，同时生成 exe 和 Linux ELF）
cd agent/
python build.py              # 打包两个平台
python build.py --platform win   # 仅 Windows
python build.py --platform linux # 仅 Linux

# 2. 把二进制和 config.yml 传到 MC 服务器
scp dist/mc-agent user@mc-server:~/
scp agent/config.yml user@mc-server:~/

# 3. 编辑配置
nano config.yml
# 填入 rcon_password, saas_url, server_id, api_key

# 4. 运行
./mc-agent --config config.yml
```

#### 方式 B：Python 源码部署

```bash
# 1. 确保 MC 服务器已开启 RCON
#    server.properties:
#    enable-rcon=true
#    rcon.port=25575
#    rcon.password=你的密码

# 2. 安装 Spark 插件
#    下载: https://spark.lucko.me/
#    放到 plugins/ 目录，重启服务器

# 3. 上传 agent/ 目录
scp -r agent/ user@mc-server:~/mc-agent/

# 4. 安装依赖
cd ~/mc-agent
pip3 install -r requirements.txt

# 5. 编辑配置
nano config.yml

# 6. 运行
python3 mc_agent.py --config config.yml
```

### 第三步：验证数据流

```bash
# 在 SaaS 后端检查是否收到数据
sqlite3 mc_analyzer.db "SELECT COUNT(*) FROM metrics;"
sqlite3 mc_analyzer.db "SELECT COUNT(*) FROM chat_messages;"
sqlite3 mc_analyzer.db "SELECT * FROM metrics ORDER BY id DESC LIMIT 1;"

# 手动触发日报
curl -X POST "http://your-server:8000/api/v1/reports/{server_id}/generate?api_key={api_key}"

# 查看最新日报
curl "http://your-server:8000/reports/{server_id}/latest?api_key={api_key}"
```

## 配置说明

### Agent 配置（config.yml）

| 配置项 | 说明 | 默认值 |
|--------|------|--------|
| `rcon_host` | MC 服务器地址 | 127.0.0.1 |
| `rcon_port` | RCON 端口 | 25575 |
| `rcon_password` | RCON 密码 | - |
| `log_file` | 日志文件路径 | logs/latest.log |
| `saas_url` | SaaS 后端地址 | - |
| `server_id` | 注册后获得 | - |
| `api_key` | 注册后获得 | - |
| `mcsm_url` | MCSManager 面板地址（留空走直连） | - |
| `mcsm_apikey` | MCSManager API Key | - |
| `windows.console_inject` | Windows 控制台注入开关 | true |
| `windows.jar_patterns` | 自定义 JAR 匹配模式 | [] |

管理员列表自动从 `ops.json` 探测，也可在 config.yml 显式配置 `admin_players`。

### 平台注意事项

**Linux 直连模式**：Agent 通过 `/proc/{pid}/fd/0` 向 MC 控制台注入命令，需 root 或同用户运行。

**Windows 直连模式**：Agent 通过 Win32 `AttachConsole` + `WriteConsoleInputW` 注入命令，要求 MC 和 Agent 在同一用户会话。Windows Server 跨会话场景（如 RDP 多会话、MC 作为服务运行）会自动降级为 RCON+日志路径采集。

**MCSManager 模式**：填写 `mcsm_url` + `mcsm_apikey` 即可，Agent 自动发现实例、自动提取 RCON 配置。支持 MCSManager 管理的 Docker 实例。

## 日常运维

### systemd 服务（Linux）

```ini
# /etc/systemd/system/msa-server.service
[Unit]
Description=MC Server Analyzer SaaS
After=network.target

[Service]
Type=simple
WorkingDirectory=/root/msa_server
ExecStart=/usr/bin/python3 app.py --config config.yml
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
```

```ini
# /etc/systemd/system/mc-agent.service
[Unit]
Description=MC Server Analyzer Agent
After=network.target

[Service]
Type=simple
WorkingDirectory=/home/mc/mc-agent
ExecStart=/usr/bin/python3 mc_agent.py --config config.yml
Restart=on-failure
RestartSec=5
User=mc

[Install]
WantedBy=multi-user.target
```

```bash
systemctl enable msa-server mc-agent
systemctl start msa-server mc-agent
journalctl -u mc-agent -f    # 查看 Agent 日志
```

### 常见问题

**Agent 报 "RCON 连接失败"**
- 检查 `server.properties` 中 `enable-rcon=true`
- 检查 `rcon.port` 和 `rcon.password` 与 config.yml 一致
- 检查防火墙放行 RCON 端口

**Agent 报 "控制台命令发送器不可用"（Windows）**
- MC 以 `java -jar` 启动（不是 `javaw`），保留控制台窗口
- Agent 与 MC 在同一 Windows 用户会话运行
- Windows Server 跨会话场景：确保 RCON 和日志文件路径配置正确，Agent 会自动降级为 RCON+日志采集

**Agent 报 "所有 spark healthreport 采集方案均失败"**
- 确认 Spark 插件已安装（`spark healthreport` 需 v1.10.152+）
- 确认 `log_file` 路径指向 MC 服务器的 `logs/latest.log`
- 通过 RCON 手动测试：`mcrcon -H 127.0.0.1 -P 25575 -p 密码 "spark healthreport"`

**日报未生成**
- 检查 SaaS 后端 `config.yml` 中 `deepseek_api_key` 已填入
- 定时任务默认每天 06:00 生成前一天日报
- 查看后端日志：`journalctl -u msa-server -f`

## 开发调试

```bash
# 测试 RCON 连接
python3 -c "
from mc_agent import RCONClient
rcon = RCONClient('127.0.0.1', 25575, '密码')
rcon.connect()
print(rcon.command('tps'))
rcon.disconnect()
"

# 测试 Spark 采集
python3 -c "
from mc_agent import RCONClient, SparkCollector
rcon = RCONClient('127.0.0.1', 25575, '密码')
rcon.connect()
s = SparkCollector(rcon=rcon, log_file='logs/latest.log')
import json
print(json.dumps(s.collect(), indent=2, ensure_ascii=False))
rcon.disconnect()
"

# 测试日志解析
python3 -c "
from mc_agent import LogParser
p = LogParser()
print(p.parse('[13:25:00 INFO]: <Steve> hello world'))
print(p.parse('[13:25:01 INFO]: Steve joined the game'))
"
```

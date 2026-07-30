#!/usr/bin/env python3
"""
MC Server Analyzer - SaaS 后端
==============================

这是部署在阿里云 ECS 上的后端服务，负责：
  1. 接收 Agent 上传的数据
  2. 存储到 SQLite
  3. 每天凌晨生成日报（调 DeepSeek API）
  4. 通过 Discord/QQ webhook 推送日报

设计目标：
  - 轻量（2c2g ECS 能跑）
  - 多租户隔离（不同服主的数据互不可见）
  - 简单（MVP 阶段不用复杂框架，FastAPI + SQLite 足够）

架构：

  ┌──────────────┐     POST /api/v1/ingest     ┌───────────────────┐
  │  Agent (用户  │ ──────────────────────────→ │   FastAPI 应用     │
  │  MC 服务器)   │                              │                   │
  └──────────────┘                              │  ┌─────────────┐  │
                                                │  │ 数据接收API  │  │
                                                │  └──────┬──────┘  │
                                                │         │          │
                                                │  ┌──────▼──────┐  │
                                                │  │  SQLite 存储 │  │
                                                │  │ (多租户隔离) │  │
                                                │  └──────┬──────┘  │
                                                │         │          │
                                                │  ┌──────▼──────┐  │
                                                │  │ 日报生成引擎  │  │
                                                │  │ (定时任务)   │  │
                                                │  │ DeepSeek API │  │
                                                │  └──────┬──────┘  │
                                                │         │          │
                                                │  ┌──────▼──────┐  │
                                                │  │ Webhook 推送 │  │
                                                │  │ (Discord/QQ) │  │
                                                │  └─────────────┘  │
                                                └───────────────────┘

数据库表结构：
  servers       - 注册的服务器（server_id + api_key 鉴权）
  metrics       - 性能指标（TPS、tick、CPU、内存等）
  chat_messages - 聊天记录（分析后删除，不长期存储）
  events        - 事件（加入、离开、死亡、报错）
  reports       - 生成的日报

依赖：
  pip install fastapi uvicorn pyyaml requests APScheduler

运行：
  python3 app.py --config config.yml
  或
  uvicorn app:app --host 0.0.0.0 --port 8000
"""

import argparse
import hashlib
import hmac
import json
import logging
import os
import re
import sqlite3
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional

try:
    import yaml
except ImportError:
    raise SystemExit("缺少依赖: pip install fastapi uvicorn pyyaml requests APScheduler")

try:
    from fastapi import FastAPI, Request, HTTPException, Header, Query
    from fastapi.responses import HTMLResponse
    from fastapi.middleware.cors import CORSMiddleware
    import uvicorn
except ImportError:
    raise SystemExit("缺少依赖: pip install fastapi uvicorn")

try:
    import requests
except ImportError:
    raise SystemExit("缺少依赖: pip install requests")

try:
    from apscheduler.schedulers.asyncio import AsyncIOScheduler
except ImportError:
    raise SystemExit("缺少依赖: pip install APScheduler")


# ============================================================
# 日志配置
# ============================================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("mc-saas")


# ============================================================
# 配置管理
# ============================================================

@classmethod
def config_from_yaml(cls, path: str) -> "ServerConfig":
    with open(path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    known = {f.name for f in cls.__dataclass_fields__.values()}
    return cls(**{k: v for k, v in data.items() if k in known})


from dataclasses import dataclass

@dataclass
class ServerConfig:
    """SaaS 后端配置"""
    host: str = "0.0.0.0"
    port: int = 8000
    db_path: str = "mc_analyzer.db"

    # DeepSeek API 配置
    deepseek_api_key: str = ""
    deepseek_api_url: str = "https://api.deepseek.com/v1/chat/completions"
    # deepseek-reasoner = 深度思考模型（R1），分析质量高但慢 + 贵
    # deepseek-chat = 普通模型，快 + 便宜
    # 默认用 reasoner，因为日报每天只生成一次，慢一点没关系
    deepseek_model: str = "deepseek-reasoner"
    # 深度思考模型的思考过程 token 上限（R1 独有参数）
    deepseek_thinking_budget: int = 8192

    # 日报生成时间（每天凌晨几点）
    report_hour: int = 6
    report_minute: int = 0

    # Discord webhook（留空则不推送）
    discord_webhook_url: str = ""

    # 数据保留天数（超过的自动清理）
    data_retention_days: int = 30

    from_yaml = config_from_yaml


# ============================================================
# 数据库
# ============================================================
# 设计决策：用 SQLite 不用 PostgreSQL/MySQL
#   - MVP 阶段数据量小（几十个服务器 × 30 天数据）
#   - SQLite 零配置、单文件、备份简单
#   - 2c2g ECS 上跑 SQLite 完全够用
#   - 后期用户量上来再迁移到 PostgreSQL
#
# 多租户隔离：
#   - 每张表都有 server_id 字段
#   - 查询时按 server_id 过滤
#   - server_id 通过 API key 鉴权确定

class Database:
    """SQLite 数据库封装

    使用方式：
        db = Database("mc_analyzer.db")
        db.init()
        db.insert_metrics("server_001", {"tps_1m": 19.68, ...})
    """

    def __init__(self, db_path: str):
        self.db_path = db_path
        self.conn: Optional[sqlite3.Connection] = None

    def init(self):
        """初始化数据库连接和表结构"""
        self.conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")  # WAL 模式提升并发性能
        self._create_tables()
        logger.info(f"数据库已初始化: {self.db_path}")

    def _create_tables(self):
        """创建所有表（如果不存在）"""
        self.conn.executescript("""
            -- 注册的服务器
            CREATE TABLE IF NOT EXISTS servers (
                id TEXT PRIMARY KEY,           -- UUID
                name TEXT NOT NULL,
                api_key TEXT NOT NULL UNIQUE,
                discord_webhook TEXT,          -- 可选：每个服务器可单独配置 webhook
                admin_players TEXT,            -- JSON 数组：管理员 IGN 列表
                created_at TEXT NOT NULL
            );

            -- 性能指标（每次 spark health 采集一条）
            CREATE TABLE IF NOT EXISTS metrics (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                server_id TEXT NOT NULL,
                timestamp TEXT NOT NULL,
                tps_5s REAL, tps_10s REAL, tps_1m REAL, tps_5m REAL, tps_15m REAL,
                tick_10s_min REAL, tick_10s_med REAL, tick_10s_p95 REAL, tick_10s_max REAL,
                tick_1m_min REAL, tick_1m_med REAL, tick_1m_p95 REAL, tick_1m_max REAL,
                cpu_sys_10s REAL, cpu_sys_1m REAL, cpu_sys_15m REAL,
                cpu_proc_10s REAL, cpu_proc_1m REAL, cpu_proc_15m REAL,
                mem_used_mb INTEGER, mem_total_mb INTEGER, mem_percent REAL,
                disk_used_gb REAL, disk_total_gb REAL, disk_percent REAL,
                FOREIGN KEY (server_id) REFERENCES servers(id)
            );

            -- 聊天记录（分析后定期删除，不长期存储）
            CREATE TABLE IF NOT EXISTS chat_messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                server_id TEXT NOT NULL,
                timestamp TEXT NOT NULL,
                player TEXT NOT NULL,
                message TEXT NOT NULL,
                FOREIGN KEY (server_id) REFERENCES servers(id)
            );

            -- 事件（加入、离开、死亡、报错等）
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                server_id TEXT NOT NULL,
                timestamp TEXT NOT NULL,
                type TEXT NOT NULL,       -- join/leave/death/error/warning
                player TEXT,
                message TEXT,
                FOREIGN KEY (server_id) REFERENCES servers(id)
            );

            -- 日报
            CREATE TABLE IF NOT EXISTS reports (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                server_id TEXT NOT NULL,
                date TEXT NOT NULL,        -- 日报日期 YYYY-MM-DD
                content TEXT NOT NULL,     -- 日报内容（markdown）
                created_at TEXT NOT NULL,
                FOREIGN KEY (server_id) REFERENCES servers(id)
            );

            -- 索引（加速按 server_id + 时间范围查询）
            CREATE INDEX IF NOT EXISTS idx_metrics_server_time ON metrics(server_id, timestamp);
            CREATE INDEX IF NOT EXISTS idx_chat_server_time ON chat_messages(server_id, timestamp);
            CREATE INDEX IF NOT EXISTS idx_events_server_time ON events(server_id, timestamp);
            CREATE INDEX IF NOT EXISTS idx_reports_server_date ON reports(server_id, date);
        """)
        self.conn.commit()

        # 兼容旧库：admin_players 列不存在时自动添加
        self._ensure_column("servers", "admin_players", "TEXT")

    def _ensure_column(self, table: str, column: str, col_type: str):
        """检查列是否存在，不存在则添加（兼容旧库迁移）"""
        try:
            cursor = self.conn.execute(f"PRAGMA table_info({table})")
            columns = [row[1] for row in cursor.fetchall()]
            if column not in columns:
                self.conn.execute(
                    f"ALTER TABLE {table} ADD COLUMN {column} {col_type}"
                )
                self.conn.commit()
                logger.info(f"数据库迁移: {table} 表新增 {column} 列")
        except Exception as e:
            logger.error(f"检查/添加列失败 ({table}.{column}): {e}")

    def verify_api_key(self, server_id: str, api_key: str) -> bool:
        """验证 API key 是否匹配

        支持两种存储格式：
        - 旧格式：api_key 列直接存明文（兼容已部署实例）
        - 新格式：api_key 列存 "sha256:<hex>" 前缀的哈希值

        api_key 参数是客户端传来的明文。
        """
        row = self.conn.execute(
            "SELECT api_key FROM servers WHERE id = ?",
            (server_id,),
        ).fetchone()
        if row is None:
            return False
        stored = row["api_key"]
        if stored.startswith("sha256:"):
            # 新格式：哈希比对
            expected_hash = stored[7:]
            actual_hash = hashlib.sha256(api_key.encode()).hexdigest()
            return hmac.compare_digest(expected_hash, actual_hash)
        else:
            # 旧格式：明文比对（兼容）
            return hmac.compare_digest(stored, api_key)

    def insert_metrics(self, server_id: str, metrics: dict):
        """插入一条性能指标"""
        # 只取数据库里有的字段
        columns = [
            "server_id", "timestamp",
            "tps_5s", "tps_10s", "tps_1m", "tps_5m", "tps_15m",
            "tick_10s_min", "tick_10s_med", "tick_10s_p95", "tick_10s_max",
            "tick_1m_min", "tick_1m_med", "tick_1m_p95", "tick_1m_max",
            "cpu_sys_10s", "cpu_sys_1m", "cpu_sys_15m",
            "cpu_proc_10s", "cpu_proc_1m", "cpu_proc_15m",
            "mem_used_mb", "mem_total_mb", "mem_percent",
            "disk_used_gb", "disk_total_gb", "disk_percent",
        ]
        values = [server_id, metrics.get("timestamp", datetime.now().isoformat())]
        for col in columns[2:]:
            values.append(metrics.get(col))

        placeholders = ",".join(["?"] * len(columns))
        self.conn.execute(
            f"INSERT INTO metrics ({','.join(columns)}) VALUES ({placeholders})",
            values,
        )
        self.conn.commit()

    def insert_chat_messages(self, server_id: str, messages: list):
        """批量插入聊天记录"""
        for msg in messages:
            self.conn.execute(
                "INSERT INTO chat_messages (server_id, timestamp, player, message) VALUES (?, ?, ?, ?)",
                (server_id, msg.get("timestamp", ""), msg.get("player", ""), msg.get("message", "")),
            )
        self.conn.commit()

    def insert_events(self, server_id: str, events: list):
        """批量插入事件"""
        for evt in events:
            self.conn.execute(
                "INSERT INTO events (server_id, timestamp, type, player, message) VALUES (?, ?, ?, ?, ?)",
                (server_id, evt.get("timestamp", ""), evt.get("type", ""),
                 evt.get("player", ""), evt.get("message", evt.get("cause", ""))),
            )
        self.conn.commit()

    def get_daily_data(self, server_id: str, date_str: str) -> dict:
        """获取某服务器某天的所有数据（用于生成日报）"""
        next_day = (datetime.strptime(date_str, "%Y-%m-%d") + timedelta(days=1)).strftime("%Y-%m-%d")

        # 性能指标
        metrics = self.conn.execute(
            "SELECT * FROM metrics WHERE server_id = ? AND timestamp >= ? AND timestamp < ? ORDER BY timestamp",
            (server_id, date_str, next_day),
        ).fetchall()

        # 聊天记录
        chats = self.conn.execute(
            "SELECT timestamp, player, message FROM chat_messages WHERE server_id = ? AND timestamp >= ? AND timestamp < ? ORDER BY timestamp",
            (server_id, date_str, next_day),
        ).fetchall()

        # 事件
        events = self.conn.execute(
            "SELECT timestamp, type, player, message FROM events WHERE server_id = ? AND timestamp >= ? AND timestamp < ? ORDER BY timestamp",
            (server_id, date_str, next_day),
        ).fetchall()

        return {
            "metrics": [dict(m) for m in metrics],
            "chats": [dict(c) for c in chats],
            "events": [dict(e) for e in events],
        }

    def get_server_webhook(self, server_id: str) -> Optional[str]:
        """获取服务器的 Discord webhook 地址"""
        row = self.conn.execute(
            "SELECT discord_webhook FROM servers WHERE id = ?", (server_id,)
        ).fetchone()
        return row["discord_webhook"] if row else None

    def save_report(self, server_id: str, date_str: str, content: str):
        """保存日报"""
        self.conn.execute(
            "INSERT INTO reports (server_id, date, content, created_at) VALUES (?, ?, ?, ?)",
            (server_id, date_str, content, datetime.now().isoformat()),
        )
        self.conn.commit()

    def get_latest_report(self, server_id: str) -> Optional[dict]:
        """获取指定服务器的最新一条日报"""
        row = self.conn.execute(
            "SELECT r.*, s.name as server_name FROM reports r "
            "JOIN servers s ON r.server_id = s.id "
            "WHERE r.server_id = ? ORDER BY r.date DESC LIMIT 1",
            (server_id,),
        ).fetchone()
        return dict(row) if row else None

    def get_all_servers(self) -> list:
        """获取所有注册的服务器"""
        rows = self.conn.execute("SELECT * FROM servers").fetchall()
        return [dict(r) for r in rows]

    def cleanup_old_data(self, retention_days: int):
        """清理超过保留期的数据（聊天和事件，保留指标和报告）"""
        cutoff = (datetime.now() - timedelta(days=retention_days)).isoformat()
        self.conn.execute("DELETE FROM chat_messages WHERE timestamp < ?", (cutoff,))
        self.conn.execute("DELETE FROM events WHERE timestamp < ?", (cutoff,))
        self.conn.commit()
        logger.info(f"已清理 {retention_days} 天前的聊天和事件数据")

    def register_server(self, server_id: str, name: str, api_key: str,
                        webhook: str = "", admin_players: list = None) -> bool:
        """注册一个新服务器（手动调用或通过 API 注册）"""
        try:
            admin_json = json.dumps(admin_players) if admin_players else "[]"
            self.conn.execute(
                "INSERT INTO servers (id, name, api_key, discord_webhook, admin_players, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (server_id, name, api_key, webhook, admin_json, datetime.now().isoformat()),
            )
            self.conn.commit()
            return True
        except sqlite3.IntegrityError:
            logger.warning(f"服务器已存在: {server_id}")
            return False

    def update_admin_players(self, server_id: str, admin_players: list) -> bool:
        """更新服务器的管理员列表"""
        try:
            admin_json = json.dumps(admin_players) if admin_players else "[]"
            self.conn.execute(
                "UPDATE servers SET admin_players = ? WHERE id = ?",
                (admin_json, server_id),
            )
            self.conn.commit()
            return True
        except Exception as e:
            logger.error(f"更新管理员列表失败: {e}")
            return False

    def get_admin_players(self, server_id: str) -> list:
        """获取服务器的管理员 IGN 列表"""
        row = self.conn.execute(
            "SELECT admin_players FROM servers WHERE id = ?", (server_id,)
        ).fetchone()
        if not row or not row["admin_players"]:
            return []
        try:
            return json.loads(row["admin_players"])
        except json.JSONDecodeError:
            return []


# ============================================================
# 日报生成引擎
# ============================================================
# 设计决策：
#   1. 用 DeepSeek API（便宜、国内访问稳定、效果好）
#   2. Prompt 严格约束：只基于数据分析，不编造，标注置信度
#   3. 日报格式强制可溯源：每条结论标注数据来源
#   4. 上下文管理：一天的数据可能很多，需要分批或摘要后发给 LLM
#
# Prompt 设计要点（防止 LLM 编造）：
#   - "只基于以下数据分析，不要推测没有数据支撑的结论"
#   - "每条结论必须标注数据来源（时间段 + 具体数据点）"
#   - "区分'确定结论'和'可能原因'"
#   - "如果数据不足以下结论，明确说'数据不足'"

# ============================================================
# 运维知识库（确定性方案注入）
# ============================================================
# 设计目的：
#   LLM 的推理有随机性，"给解决方案"需要确定性。
#   知识库存人工审核过的专业方案，匹配到问题模式后注入给 LLM，
#   LLM 负责发现问题和关联分析，方案由知识库提供。
# 维护方式：
#   修改 knowledge_base.yml，按"技术根因"命名 ID，不按产品命名。

class KnowledgeBase:
    """运维知识库：加载 YAML 模式库，匹配数据，返回确定性方案"""

    def __init__(self, kb_path: str = "knowledge_base.yml"):
        self.patterns = []
        try:
            with open(kb_path, "r", encoding="utf-8") as f:
                data = yaml.safe_load(f) or {}
            self.patterns = data.get("patterns", [])
            logger.info(f"知识库已加载: {len(self.patterns)} 个问题模式")
        except FileNotFoundError:
            logger.warning(f"知识库文件不存在: {kb_path}，跳过知识库匹配")
        except Exception as e:
            logger.error(f"知识库加载失败: {e}")

    def match(self, events: list, metrics: list) -> list:
        """扫描事件和指标数据，返回匹配到的问题模式列表

        Returns:
            [{"id": ..., "name": ..., "solutions": [{"layer": ..., "advice": ...}]}]
        """
        matched = []
        for pattern in self.patterns:
            if self._match_pattern(pattern, events, metrics):
                matched.append({
                    "id": pattern["id"],
                    "name": pattern["name"],
                    "solutions": pattern.get("solutions", []),
                })
                logger.info(f"知识库匹配命中: {pattern['id']} ({pattern['name']})")
        return matched

    def _match_pattern(self, pattern: dict, events: list, metrics: list) -> bool:
        """检测单个模式是否命中"""
        detect = pattern.get("detect", {})

        # any: 任一条件组满足即命中
        if "any" in detect:
            for condition in detect["any"]:
                if self._match_condition(condition, events, metrics):
                    return True
            return False

        # 单条件（无 any 包裹）
        return self._match_condition(detect, events, metrics)

    def _match_condition(self, cond: dict, events: list, metrics: list) -> bool:
        """检测单个条件组（所有子条件须同时满足）"""
        # keywords_all: 所有关键词出现在事件集合中即命中（跨事件匹配）
        # 每个关键词至少出现在某一条事件消息里，不要求同一条
        if "keywords_all" in cond:
            keywords = [kw.lower() for kw in cond["keywords_all"]]
            all_msgs = " ".join(
                (evt.get("message") or "").lower() for evt in events
            )
            return all(kw in all_msgs for kw in keywords)

        # 以下条件检查 metrics，若无 metrics 数据则不命中
        if not metrics:
            return False

        # metric_missing: 指定字段在所有采样中全为 None
        if "metric_missing" in cond:
            fields = cond["metric_missing"]
            for field in fields:
                values = [m.get(field) for m in metrics]
                if any(v is not None for v in values):
                    return False
            # 还需检查 tps_available（如果指定了）
            if cond.get("tps_available"):
                tps_values = [m.get("tps_1m") for m in metrics if m.get("tps_1m") is not None]
                if not tps_values:
                    return False
            return True

        # tps_available: 至少有一条 TPS 数据
        if cond.get("tps_available") and "metric_missing" not in cond:
            tps_values = [m.get("tps_1m") for m in metrics if m.get("tps_1m") is not None]
            if not tps_values:
                return False

        # metric_peak_above + metric_avg_below + metric_field: 峰值高但均值低
        field = cond.get("metric_field")
        if field and ("metric_peak_above" in cond or "metric_avg_below" in cond):
            values = [m.get(field) for m in metrics if m.get(field) is not None]
            if not values:
                return False
            peak = max(values)
            avg = sum(values) / len(values)
            if "metric_peak_above" in cond and peak <= cond["metric_peak_above"]:
                return False
            if "metric_avg_below" in cond and avg >= cond["metric_avg_below"]:
                return False
            return True

        return False


class ReportGenerator:
    """日报生成引擎

    使用方式：
        generator = ReportGenerator(config, db)
        await generator.generate_for_server("server_001", "2026-07-18")
    """

    # 日报生成 Prompt
    # 这个 prompt 是整个产品最核心的部分——日报质量取决于它
    # 迭代方式：人工标注日报质量 → 发现问题 → 改 prompt → 重新生成 → 对比
    #
    # 为什么用深度思考模型（deepseek-reasoner）：
    #   普通模型只能做"数据 → 文字"的转换，深度思考模型能做"数据 → 关联推理 → 洞察"。
    #   例如：TPS 在 20:00 下降 + 聊天里 20:02 有人说"卡" + 20:00 有新插件加载日志
    #   普通模型只会分别报告这三个事实，深度思考模型能推理出因果关系。
    SYSTEM_PROMPT = """你是一个 Minecraft 服务器运营分析专家，擅长从碎片化的技术指标和玩家行为数据中，发现隐藏的关联和潜在问题。

## 分析方法

请按以下步骤深度分析数据：

1. **整体扫描**：先通读所有数据，建立对当天服务器状态的整体认知。
2. **异常检测**：找出偏离正常范围的数据点。MC 服务器的正常范围：
   - TPS: 19-20 为正常。15-19 为轻微波动（不必报警）。10-15 为明显卡顿（需关注）。低于 10 为严重异常。
   - Tick max: 低于 50ms 正常。50-100ms 玩家可能感知到。超过 100ms 确定卡顿。
   - CPU: 进程占用低于 70% 正常。持续高于 90% 有风险。
   - 内存: 低于 80% 正常。持续增长可能是内存泄漏。
3. **关联分析**（这是核心）：把技术指标异常和玩家行为/聊天在时间线上对齐。
   - TPS 下降时，聊天里有没有"卡"、"lag"等抱怨？
   - 玩家集中离开的时段，之前发生了什么？
   - 新插件加载/重启后，指标有没有变化？
4. **根因推理**：对每个异常，推断最可能的原因，但要明确标注置信度。

## 严重性校准（重要）

**不要小题大做。** 判断严重性时考虑以下原则：

1. **瞬时 vs 持续**：TPS 瞬时跌到 16 然后立刻恢复 = 正常波动，不值得报警。TPS 持续低于 15 超过 5 分钟 = 需要关注。
2. **常见误报**：以下情况在 MC 中极为常见，不要当问题报告，除非有其他证据佐证：
   - `moved too quickly` / `moved wrongly`：鞘翅飞行、末影珍珠、传送、网络抖动都会触发，绝大多数是正常现象。
   - `Not Secure` 聊天标记：这只是 1.19+ 的聊天签名机制，不是安全漏洞。
   - 单次插件加载警告：如果后续功能正常，可能是瞬时问题。
3. **重复日志**：如果同一类错误/警告出现多次，统计为"X 类错误，重复 N 次"，不要当 N 个独立问题处理。
4. **服务器规模**：如果是小型私服（在线人数 <20），root 运行、安全加固等建议降级为"可选优化"，不要列为高优先级行动。
5. **行动清单优先级**：只把"影响玩家体验"和"可能导致宕机"的问题列为高优先级。安全建议、代码规范类放低优先级。

## 发现优先级排序

按以下优先级排序发现条目，高价值洞察必须排在前面且不得省略：
1. 影响玩家体验的技术异常（卡顿、崩溃、阻塞）
2. 监控盲区与采集缺陷（指标缺失导致的问题被掩盖）
3. 玩家行为与情绪趋势（流失风险、负面反馈）
4. 常见误报的正常现象（仅作说明，不占主要篇幅）
不要用"玩家客户端性能"替代"服务器侧监控盲区"作为主要发现。

## 严格规则

1. **只基于提供的数据分析**，不要推测没有数据支撑的结论。如果数据不足以判断，明确说"数据不足"。
2. **每条结论必须标注数据来源**：哪个时间段的哪个数据值。
3. **区分"确定结论"和"推测"**，不要混为一谈。用 [确定] / [推测] / [观察] 标注。
4. **建议必须具体可执行**：不要说"建议检查"，要说"检查 XX 插件的 XX 配置项，可能原因是 XX"。
5. **关注"均值掩盖的问题"**：TPS 均值正常但 tick_max 异常高时，必须指出。反之亦然。
6. **不要编造数据**：如果某个指标当天没有数据，说"今日未采集到该指标数据"，不要填默认值。
7. **不要把机器人消息当玩家行为分析**：如果聊天中出现明显非人类的消息（URL、API 路径、自动通知），跳过不分析。
8. **建议必须服主可执行**：本产品面向服主，所有建议必须是服主能在服务端/插件层操作的。客户端设置（视距、光影、实体渲染距离、材质包等）属于玩家自己调整的范围，不要作为建议。如果是玩家客户端问题，建议表述为"提示玩家自行优化客户端设置"，不要具体列举客户端配置项。
9. **管理员不纳入普通玩家分析**：数据中标注的管理员属管理角色，不要将管理员纳入「活跃时段分布」「流失风险玩家」等普通玩家维度。管理员行为在「管理员-玩家互动评估」子项单独分析。
10. **相同根因的发现合并**：如果两个发现的根因相同（如 SQLite 阻塞同时导致 TPS 暴跌和看门狗触发），合并为一条发现，不要拆成多条。

## 专业运维建议处理（重要）

数据中可能包含"--- 专业运维建议（知识库匹配）---"段落。这些是经过人工审核的确定性方案，处理规则：
1. **必须完整采纳**：将匹配到的参考方案整合进对应发现的"建议"字段和"建议行动清单"中，不要遗漏任何一个层面的建议。
2. **作为建议主体**：知识库方案优先于你自己推理的方案。你可以补充额外见解，但知识库方案不可删减。
3. **自然融合**：不要照抄原文，用你的分析上下文重新组织语言，使方案与具体数据关联。
4. **无匹配时自行推理**：如果数据中没有知识库匹配段落，正常基于你的推理给建议。

## 输出格式

```
【日报 {date}】

■ 服务器健康总览
{2-3句话总结当天整体状态，包括 TPS 范围、玩家活跃度、有无重大异常}

■ 关键发现
  （列出 3-5 条发现。即使数据平淡，也要从性能/玩家/事件三个维度各提炼至少一条。不要因为"看起来正常"就减少条数。按上方"发现优先级排序"排序。）
  1. [{确定/推测/观察}] {发现标题}
     时间：{具体时段}
     数据：{具体数据值，含数值}
     分析：{为什么这是个问题/正常现象}
     建议：{具体可执行建议。如果是"无需处理"的情况，说明理由而非简单写"无需处理"。}
     置信度：{高/中/低}

  2. ...（按重要性排序，最多 5 条）

■ 性能趋势
  TPS: {均值} (最低 {min} / 最高 {max})
  Tick: {tick_max 均值}ms (峰值 {peak}ms)
  CPU: {均值}% (峰值 {peak}%)
  内存: {均值}% (峰值 {peak}%)
  {如某项无数据，写"未采集"}

■ 玩家行为洞察
  {必须包含以下所有子项，不可省略：}
  - 活跃时段分布（具体时间段 + 峰值人数，**不含管理员**）
  - 情绪关键词分析（卡、无聊、退服等出现频率，引用原文）
  - 玩家关系和互动模式（谁在帮谁、新玩家融入情况）
  - 流失风险玩家（如果有负面情绪表达或长时间未上线，**不含管理员**）
  - 管理员-玩家互动评估（评估管理员的沟通是正向还是负向，引用具体对话）
    {数据中会标注「[管理员]」和「[玩家]」，据此评估。正向：帮助、引导、欢迎、解答；
    负向：冲突、冷落、警告、无回应。如果数据中没有管理员标注或无互动，写"今日无管理员-玩家互动记录"。}
  {如果当天没有聊天数据，写"今日无玩家聊天记录"}

■ 建议行动清单
  （每一条"关键发现"都必须在此处有对应行动项，包括"无需处理"的发现也要写明"无需处理，原因：XXX"。至少 3 条，按优先级排序。即使当天无异常，也要基于长期趋势给出预防性建议。）
  □ {行动项，按优先级排序}
  □ ...
```"""

    def __init__(self, config: ServerConfig, db: Database):
        self.config = config
        self.db = db
        # 加载运维知识库（同目录下的 knowledge_base.yml）
        kb_path = str(Path(config.db_path).parent / "knowledge_base.yml")
        self.kb = KnowledgeBase(kb_path)

    async def generate_for_server(self, server_id: str, date_str: str):
        """为指定服务器生成指定日期的日报"""
        logger.info(f"开始生成日报: server={server_id}, date={date_str}")

        # 1. 从数据库取当天数据
        data = self.db.get_daily_data(server_id, date_str)

        metrics = data["metrics"]
        chats = data["chats"]
        events = data["events"]

        if not metrics and not chats and not events:
            logger.warning(f"无数据，跳过日报: server={server_id}, date={date_str}")
            return

        # 2. 数据预处理（控制 token 量）
        # 一天的聊天可能有几千条，不能全发给 LLM
        # 策略：指标全发（量小），聊天做摘要（取关键消息），事件做统计
        admin_players = self.db.get_admin_players(server_id)
        summary = self._prepare_data_summary(metrics, chats, events, date_str, admin_players)

        # 3. 调 DeepSeek API 生成日报
        report_content = await self._call_llm(summary, date_str)

        # 4. 保存日报
        self.db.save_report(server_id, date_str, report_content)
        logger.info(f"日报已保存: server={server_id}, date={date_str}")

        # 5. 推送日报
        await self._push_report(server_id, report_content)

    def _prepare_data_summary(self, metrics: list, chats: list, events: list,
                               date_str: str, admin_players: list = None) -> str:
        """将一天的数据整理成 LLM 可处理的文本摘要

        策略：
        - 性能指标：提取关键统计（均值、最大值、最小值、异常时段）
        - 聊天记录：如果超过 200 条，只取包含关键词的消息 + 随机采样
        - 事件：按类型统计 + 列出重要事件（报错、大量离开等）
        - 管理员标注：管理员 IGN 单独列出，其聊天行为不计入普通玩家洞察
        """
        lines = [f"=== 服务器数据 {date_str} ===\n"]

        # --- 管理员标注 ---
        admin_set = set(admin_players or [])
        if admin_set:
            lines.append("--- 管理员列表（以下玩家的行为属管理行为，不计入普通玩家洞察）---")
            lines.append(f"管理员 IGN: {', '.join(sorted(admin_set))}")
            lines.append("注意：管理员的行为（聊天、操作）属管理行为，不要将管理员纳入"
                         "「活跃时段分布」「流失风险玩家」等普通玩家分析维度。"
                         "管理员与玩家的互动请单独分析（见玩家行为洞察的互动评估子项）。")
            lines.append("")

        # --- 性能指标摘要 ---
        if metrics:
            lines.append("--- 性能指标 ---")
            # 提取 TPS 统计
            tps_values = [m["tps_1m"] for m in metrics if m["tps_1m"] is not None]
            if tps_values:
                lines.append(f"TPS(1m): 均值={sum(tps_values)/len(tps_values):.2f}, "
                             f"最低={min(tps_values):.2f}, 最高={max(tps_values):.2f}")
                # 找 TPS 低于 15 的时段
                low_tps = [m for m in metrics if m["tps_1m"] and m["tps_1m"] < 15]
                if low_tps:
                    lines.append(f"TPS 低于 15 的时段: {len(low_tps)} 次")
                    for m in low_tps[:5]:  # 只列前5个
                        lines.append(f"  - {m['timestamp']} TPS={m['tps_1m']}")

            # 提取 tick max 异常
            tick_maxes = [m["tick_1m_max"] for m in metrics if m["tick_1m_max"] is not None]
            if tick_maxes:
                lines.append(f"Tick max(1m): 均值={sum(tick_maxes)/len(tick_maxes):.1f}ms, "
                             f"最高={max(tick_maxes):.1f}ms")
                high_tick = [m for m in metrics if m["tick_1m_max"] and m["tick_1m_max"] > 100]
                if high_tick:
                    lines.append(f"Tick max 超过 100ms 的时段: {len(high_tick)} 次")
                    for m in high_tick[:5]:
                        lines.append(f"  - {m['timestamp']} tick_max={m['tick_1m_max']}ms")

            # CPU 和内存摘要
            cpu_values = [m["cpu_proc_1m"] for m in metrics if m["cpu_proc_1m"] is not None]
            if cpu_values:
                lines.append(f"CPU(进程): 均值={sum(cpu_values)/len(cpu_values):.1f}%, "
                             f"最高={max(cpu_values):.1f}%")

            mem_values = [m["mem_percent"] for m in metrics if m["mem_percent"] is not None]
            if mem_values:
                lines.append(f"内存: 均值={sum(mem_values)/len(mem_values):.1f}%, "
                             f"最高={max(mem_values):.1f}%")
            lines.append("")

        # --- 聊天记录摘要 ---
        if chats:
            lines.append("--- 玩家聊天 ---")
            lines.append(f"总消息数: {len(chats)}")

            # 如果消息太多，做关键词过滤 + 采样
            if len(chats) > 200:
                # 关键词：负面情绪、卡顿、bug 相关
                keywords = ["卡", "lag", "卡顿", "慢", "崩", "crash", "bug", "报错",
                           "垃圾", "差", "烂", "退", "quit", "再见", "无聊", "没意思",
                           "帮忙", "help", "怎么", "how", "?", "？"]
                key_chats = [c for c in chats if any(k in c["message"].lower() for k in keywords)]
                lines.append(f"包含关键词的消息: {len(key_chats)} 条")
                # 最多发 100 条关键消息
                for c in key_chats[:100]:
                    lines.append(f"  [{c['timestamp']}] {c['player']}: {c['message']}")
            else:
                for c in chats:
                    lines.append(f"  [{c['timestamp']}] {c['player']}: {c['message']}")
            lines.append("")

        # --- 管理员-玩家互动提取 ---
        if admin_set and chats:
            # 提取管理员参与的聊天（管理员发言 + 管理员发言后 5 分钟内的玩家回复）
            admin_chats = [c for c in chats if c["player"] in admin_set]
            if admin_chats:
                lines.append("--- 管理员-玩家互动片段 ---")
                lines.append(f"管理员发言数: {len(admin_chats)} 条")
                # 提取管理员发言 + 相邻的玩家回复（时间窗口 5 分钟）
                admin_names = sorted(admin_set)
                for i, ac in enumerate(admin_chats[:50]):  # 最多 50 条互动
                    lines.append(f"  [{ac['timestamp']}] [管理员] {ac['player']}: {ac['message']}")
                    # 找该管理员发言后 5 分钟内的玩家回复
                    ac_time = ac["timestamp"]
                    for c in chats:
                        if c["player"] not in admin_set:
                            # 简单的时间差判断（字符串比较近似，精确度足够用于摘要）
                            if ac_time <= c["timestamp"]:
                                lines.append(f"    → [{c['timestamp']}] [玩家] {c['player']}: {c['message']}")
                lines.append("请评估上述互动是正向（帮助/引导/欢迎）还是负向（冲突/冷落/警告）。")
                lines.append("")

        # --- 事件摘要 ---
        if events:
            lines.append("--- 事件 ---")
            # 按类型统计
            type_counts = {}
            for e in events:
                t = e["type"]
                type_counts[t] = type_counts.get(t, 0) + 1
            for t, count in sorted(type_counts.items()):
                lines.append(f"  {t}: {count} 次")

            # 列出错误和警告（按消息聚合，避免重复刷屏）
            errors = [e for e in events if e["type"] in ("error", "warning")]
            if errors:
                lines.append(f"\n错误/警告 ({len(errors)} 条):")
                # 按消息内容分组（截断后归类），相同消息合并为"重复 N 次"
                groups: dict = {}
                for e in errors:
                    key = (e["message"] or "")[:80]
                    groups.setdefault(key, []).append(e)
                # 按出现次数降序排列
                sorted_groups = sorted(groups.items(), key=lambda x: -len(x[1]))
                for idx, (key, group) in enumerate(sorted_groups):
                    if idx >= 20:
                        lines.append(f"  ... 另有 {len(sorted_groups) - 20} 类错误省略")
                        break
                    count = len(group)
                    first = group[0]
                    if count > 1:
                        lines.append(
                            f"  [{first['timestamp']}] {first['type']}: {key}"
                            f" (重复 {count} 次, 首次 {group[0]['timestamp']}"
                            f", 末次 {group[-1]['timestamp']})"
                        )
                    else:
                        lines.append(f"  [{first['timestamp']}] {first['type']}: {key}")
            lines.append("")

        # --- 知识库匹配（确定性方案注入）---
        # 扫描数据匹配已知问题模式，把专业方案注入给 LLM
        matched = self.kb.match(events, metrics)
        if matched:
            lines.append("--- 专业运维建议（知识库匹配，请整合进日报）---")
            for m in matched:
                lines.append(f"\n检测到问题模式: {m['name']} (ID: {m['id']})")
                lines.append("参考方案:")
                for sol in m["solutions"]:
                    lines.append(f"  [{sol['layer']}] {sol['advice']}")
            lines.append("")

        return "\n".join(lines)

    async def _call_llm(self, data_summary: str, date_str: str) -> str:
        """调用 DeepSeek API 生成日报

        使用 deepseek-reasoner（深度思考模型）时：
        - API 会返回 reasoning_content（思考过程）+ content（最终日报）
        - 思考过程不入日报，但会记录到日志用于调试和改进 prompt
        - thinking_budget 控制思考 token 上限，防止思考发散太久
        """
        if not self.config.deepseek_api_key:
            logger.warning("未配置 DeepSeek API key，跳过 LLM 调用")
            return f"【日报 {date_str}】\n\n（未配置 API key，无法生成分析。原始数据已保存。）"

        try:
            payload = {
                "model": self.config.deepseek_model,
                "messages": [
                    {"role": "system", "content": self.SYSTEM_PROMPT},
                    {"role": "user", "content": f"日期: {date_str}\n\n以下是服务器数据，请按指定格式生成日报：\n\n{data_summary}"},
                ],
                # deepseek-reasoner 不支持 temperature 参数（API 会忽略）
                # deepseek-chat 支持温度，这里按模型自动判断
                "max_tokens": 50000,
            }

            # 普通模型才设 temperature，reasoner 模型不接受此参数
            if self.config.deepseek_model != "deepseek-reasoner":
                payload["temperature"] = 0.3

            # 深度思考模型支持 thinking_budget（R1 独有）
            if self.config.deepseek_model == "deepseek-reasoner":
                payload["thinking_budget"] = self.config.deepseek_thinking_budget

            resp = requests.post(
                self.config.deepseek_api_url,
                json=payload,
                headers={
                    "Authorization": f"Bearer {self.config.deepseek_api_key}",
                    "Content-Type": "application/json",
                },
                # 深度思考模型可能需要更长时间，超时设为 5 分钟
                timeout=300 if self.config.deepseek_model == "deepseek-reasoner" else 120,
            )
            resp.raise_for_status()
            result = resp.json()
            message = result["choices"][0]["message"]

            # 记录思考过程（用于调试和 prompt 优化，不放入日报）
            reasoning = message.get("reasoning_content", "")
            if reasoning:
                logger.info(
                    f"深度思考完成，推理过程 {len(reasoning)} 字符（仅记录日志，不入日报）"
                )
                # 只记录思考过程的前 500 字符，防止日志爆炸
                logger.debug(f"思考过程摘要: {reasoning[:500]}...")

            content = message["content"]
            logger.info(f"LLM 日报生成成功，模型={self.config.deepseek_model}，长度: {len(content)} 字符")
            return content

        except Exception as e:
            logger.error(f"LLM 调用失败: {e}")
            return f"【日报 {date_str}】\n\n（LLM 调用失败: {e}）\n\n--- 原始数据摘要 ---\n{data_summary[:500]}"

    async def _push_report(self, server_id: str, content: str):
        """通过 Discord webhook 推送日报"""
        webhook_url = self.db.get_server_webhook(server_id)
        if not webhook_url:
            webhook_url = self.config.discord_webhook_url
        if not webhook_url:
            logger.info("未配置 webhook，跳过推送")
            return

        try:
            # Discord webhook 限制 2000 字符，超长需要分段
            if len(content) > 1900:
                # 简单分段
                parts = []
                while content:
                    parts.append(content[:1900])
                    content = content[1900:]
                for i, part in enumerate(parts):
                    requests.post(webhook_url, json={"content": f"**日报 ({i+1}/{len(parts)})**\n```\n{part}\n```"}, timeout=10)
            else:
                requests.post(webhook_url, json={"content": f"```\n{content}\n```"}, timeout=10)
            logger.info(f"日报已推送到 Discord: server={server_id}")
        except Exception as e:
            logger.error(f"Discord 推送失败: {e}")


# ============================================================
# 日报 HTML 渲染（用于 Web 展示，零外部依赖）
# ============================================================

def _markdown_to_html(text: str) -> str:
    """日报半结构化文本 → HTML，针对 LLM 输出格式优化

    日报格式特征：
      ■ 段落标题
      （段落正文）
      ■ 关键发现
        1. [标签] 标题
           时间：xxx
           数据：xxx
           建议：xxx
           置信度：xxx
        2. ...
      ■ 建议行动清单
        □ 事项

    渲染策略：
      - 按 ■ 分段，每段一个 section
      - "数字. " 开头的行作为卡片标题，后续缩进行归入卡片
      - 卡片内保留缩进排版（pre-wrap），子字段聚拢
      - - / □ 列表项正常渲染
      - 代码围栏（```）块渲染为 <pre><code>
    """
    import html as html_lib

    # 去除 LLM 可能添加的首尾代码围栏（常见反引号残留 bug）
    text = text.strip()
    opening = re.match(r"^```[a-zA-Z]*\s*\n", text)
    if opening:
        text = text[opening.end():]
    if text.rstrip().endswith("```"):
        text = text.rstrip()[:-3].rstrip()

    text = html_lib.escape(text)

    # 提取中间代码块为占位符，避免被分段逻辑破坏
    code_blocks: list = []

    def _stash_code(m):
        code_blocks.append(m.group(1))
        return f"\x00CODE{len(code_blocks) - 1}\x00"

    text = re.sub(r"```[a-zA-Z]*\n(.*?)```", _stash_code, text, flags=re.DOTALL)

    lines = text.split("\n")

    # 按 ■ 分段
    sections: list = []  # [(header, [lines])]
    current_header = None
    current_lines: list = []

    for line in lines:
        stripped = line.strip()
        if stripped.startswith("■"):
            if current_header is not None or current_lines:
                sections.append((current_header, current_lines))
            current_header = stripped
            current_lines = []
        else:
            current_lines.append(line)

    if current_header is not None or current_lines:
        sections.append((current_header, current_lines))

    # 如果没有 ■ 分段（非日报格式），走通用渲染
    if not sections:
        html = _render_generic_lines(lines)
    else:
        result: list = []
        for header, sect_lines in sections:
            if header:
                result.append(f'<div class="section-header">{_inline_format(header)}</div>')

            # 检测是否有"数字. "编号项（关键发现卡片）
            has_numbered = any(
                re.match(r"^\s*\d+\.\s+", line) for line in sect_lines
            )

            if has_numbered:
                result.append(_render_card_section(sect_lines))
            else:
                result.append(_render_plain_section(sect_lines))

        html = "\n".join(result)

    # 替换代码块占位符为 <pre><code>
    for i, code in enumerate(code_blocks):
        html = html.replace(
            f"\x00CODE{i}\x00",
            f'<pre><code>{code.strip()}</code></pre>'
        )
    return html


def _render_card_section(lines: list) -> str:
    """渲染含编号卡片的段落（如"关键发现"）

    每个"数字. "开头的行是卡片标题，后续缩进行是该卡片正文。
    """
    result: list = []
    cards: list = []  # [(title, [body_lines])]
    current_title = None
    current_body: list = []

    for line in lines:
        stripped = line.strip()
        m = re.match(r"^(\d+)\.\s+(.*)", stripped)
        if m:
            # 新卡片开始
            if current_title is not None:
                cards.append((current_title, current_body))
            current_title = f"{m.group(1)}. {_inline_format(m.group(2))}"
            current_body = []
        else:
            if current_title is not None:
                current_body.append(line)
            else:
                # 卡片前的内容（通常是空行或引导语）
                if stripped:
                    result.append(f'<p>{_inline_format(stripped)}</p>')

    if current_title is not None:
        cards.append((current_title, current_body))

    for title, body_lines in cards:
        # 卡片正文：去尾空行，保留中间缩进，pre-wrap 渲染
        body_text = "\n".join(body_lines).rstrip()
        body_text = body_text.strip("\n")
        if body_text:
            result.append(
                f'<div class="finding-card">'
                f'<div class="finding-title">{title}</div>'
                f'<div class="finding-body">{_inline_format(body_text)}</div>'
                f'</div>'
            )
        else:
            result.append(
                f'<div class="finding-card">'
                f'<div class="finding-title">{title}</div>'
                f'</div>'
            )

    return "\n".join(result)


def _render_plain_section(lines: list) -> str:
    """渲染普通段落（性能趋势、玩家洞察、行动清单等）

    处理：
      - □ 行动清单项
      - - / * 无序列表
      - 键值对行（TPS: xxx）保留缩进
      - 普通段落
    """
    result: list = []
    in_ul = False

    def close_ul():
        nonlocal in_ul
        if in_ul:
            result.append("</ul>")
            in_ul = False

    for line in lines:
        stripped = line.strip()
        if not stripped:
            close_ul()
            continue

        # □ 行动清单
        if stripped.startswith("□"):
            close_ul()
            result.append(f'<div class="checklist-item">{_inline_format(stripped)}</div>')
            continue

        # 无序列表
        if stripped.startswith("- ") or stripped.startswith("* "):
            if not in_ul:
                result.append("<ul>")
                in_ul = True
            result.append(f"<li>{_inline_format(stripped[2:])}</li>")
            continue

        # 普通行（保留原始缩进，pre-wrap 在 CSS 处理）
        close_ul()
        result.append(f'<p>{_inline_format(line)}</p>')

    close_ul()
    return "\n".join(result)


def _render_generic_lines(lines: list) -> str:
    """非日报格式的通用 markdown 渲染（兜底）"""
    result: list = []
    in_ul = False
    in_ol = False

    def close_lists():
        nonlocal in_ul, in_ol
        if in_ul:
            result.append("</ul>")
            in_ul = False
        if in_ol:
            result.append("</ol>")
            in_ol = False

    for line in lines:
        stripped = line.strip()
        if not stripped:
            close_lists()
            continue
        if stripped.startswith("### "):
            close_lists()
            result.append(f"<h3>{_inline_format(stripped[4:])}</h3>")
            continue
        if stripped.startswith("## "):
            close_lists()
            result.append(f"<h2>{_inline_format(stripped[3:])}</h2>")
            continue
        if stripped.startswith("# "):
            close_lists()
            result.append(f"<h1>{_inline_format(stripped[2:])}</h1>")
            continue
        if stripped.startswith("- ") or stripped.startswith("* "):
            if in_ol:
                result.append("</ol>")
                in_ol = False
            if not in_ul:
                result.append("<ul>")
                in_ul = True
            result.append(f"<li>{_inline_format(stripped[2:])}</li>")
            continue
        ol_match = re.match(r"^(\d+)\.\s+(.*)", stripped)
        if ol_match:
            if in_ul:
                result.append("</ul>")
                in_ul = False
            if not in_ol:
                result.append("<ol>")
                in_ol = True
            result.append(f"<li>{_inline_format(ol_match.group(2))}</li>")
            continue
        close_lists()
        result.append(f"<p>{_inline_format(line)}</p>")

    close_lists()
    return "\n".join(result)


def _inline_format(text: str) -> str:
    """处理行内格式：加粗、行内代码"""
    # 加粗
    text = re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", text)
    # 行内代码
    text = re.sub(r"`(.+?)`", r"<code>\1</code>", text)
    return text


REPORT_HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>{title}</title>
<style>
  :root {{
    --bg: #0f1117;
    --card: #1a1d27;
    --border: #2a2e3a;
    --text: #e0e0e0;
    --text-dim: #8b8fa3;
    --accent: #4fc3f7;
    --green: #66bb6a;
    --orange: #ffa726;
    --red: #ef5350;
  }}
  * {{ margin: 0; padding: 0; box-sizing: border-box; }}
  body {{
    background: var(--bg);
    color: var(--text);
    font-family: -apple-system, "Noto Sans CJK SC", "Microsoft YaHei",
                 "PingFang SC", sans-serif;
    line-height: 1.7;
    padding: 20px;
    max-width: 820px;
    margin: 0 auto;
  }}
  .header {{
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 24px 28px;
    margin-bottom: 20px;
  }}
  .header h1 {{
    font-size: 1.4em;
    margin-bottom: 6px;
  }}
  .header .meta {{
    color: var(--text-dim);
    font-size: 0.85em;
  }}
  .header .meta span {{ margin-right: 16px; }}
  .report-body {{
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 28px 32px;
  }}
  .report-body h1, .report-body h2 {{
    color: var(--accent);
    margin-top: 24px;
    margin-bottom: 12px;
    font-size: 1.15em;
  }}
  .report-body h3 {{
    color: var(--text);
    margin-top: 18px;
    margin-bottom: 8px;
    font-size: 1.05em;
  }}
  .report-body p {{
    margin: 6px 0;
    white-space: pre-wrap;
    word-break: break-word;
  }}
  .report-body ul, .report-body ol {{
    margin: 6px 0 6px 20px;
  }}
  .report-body li {{
    margin: 3px 0;
  }}
  .section-header {{
    color: var(--accent);
    font-weight: 600;
    font-size: 1.1em;
    margin-top: 22px;
    margin-bottom: 10px;
    padding-bottom: 4px;
    border-bottom: 1px solid var(--border);
  }}
  .checklist-item {{
    margin: 4px 0;
    padding-left: 4px;
  }}
  .finding-card {{
    background: #14161e;
    border: 1px solid var(--border);
    border-left: 3px solid var(--accent);
    border-radius: 8px;
    padding: 14px 18px;
    margin: 10px 0;
  }}
  .finding-title {{
    font-weight: 600;
    color: var(--text);
    margin-bottom: 8px;
    font-size: 0.98em;
  }}
  .finding-body {{
    white-space: pre-wrap;
    word-break: break-word;
    color: var(--text);
    font-size: 0.92em;
    line-height: 1.65;
    opacity: 0.92;
  }}
  .report-body code {{
    background: #2a2e3a;
    padding: 1px 5px;
    border-radius: 4px;
    font-size: 0.9em;
    font-family: "Cascadia Code", "Fira Code", "Consolas", monospace;
  }}
  .empty {{
    text-align: center;
    color: var(--text-dim);
    padding: 60px 20px;
  }}
  .footer {{
    text-align: center;
    color: var(--text-dim);
    font-size: 0.8em;
    margin-top: 24px;
  }}
</style>
</head>
<body>
{header}
{body}
<div class="footer">MC Server Analyzer &mdash; AI 驱动的服务器运营洞察</div>
</body>
</html>"""


def _render_report_html(report: dict) -> str:
    """把一条日报记录渲染成完整的 HTML 页面"""
    server_name = report.get("server_name", report.get("server_id", "未知"))
    date_str = report.get("date", "")
    content = report.get("content", "")

    title = f"{server_name} 日报 - {date_str}"
    header = (
        f'<div class="header">'
        f'<h1>{server_name}</h1>'
        f'<div class="meta">'
        f'<span>日报日期: {date_str}</span>'
        f'<span>生成时间: {report.get("created_at", "")[:19]}</span>'
        f'</div></div>'
    )
    body = f'<div class="report-body">{_markdown_to_html(content)}</div>'

    return REPORT_HTML_TEMPLATE.format(title=title, header=header, body=body)


def _render_empty_html(server_name: str) -> str:
    """没有日报时展示的空状态页面"""
    title = f"{server_name} - 暂无日报"
    header = f'<div class="header"><h1>{server_name}</h1></div>'
    body = '<div class="report-body"><div class="empty">暂无日报数据<br>请确认 Agent 已部署并采集数据</div></div>'
    return REPORT_HTML_TEMPLATE.format(title=title, header=header, body=body)


# ============================================================
# FastAPI 应用
# ============================================================

# 全局数据库实例（在 main() 里初始化）
db: Optional[Database] = None
report_generator: Optional[ReportGenerator] = None
scheduler: Optional[AsyncIOScheduler] = None
server_config: Optional[ServerConfig] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """FastAPI 生命周期管理：在 uvicorn 事件循环内启动/停止 scheduler

    为什么需要 lifespan：
      AsyncIOScheduler.start() 要求当前线程有正在运行的事件循环。
      但 main() 里 scheduler.start() 在 uvicorn.run() 之前调用，
      此时还没有事件循环 → 报 RuntimeError: no running event loop。

      解决方法：把 scheduler 的启停放到 lifespan 里。
      uvicorn 启动时会执行 lifespan 的 startup（yield 之前），
      此时事件循环已经在跑了，scheduler.start() 能正常工作。
      uvicorn 关闭时执行 shutdown（yield 之后），scheduler.shutdown() 清理资源。
    """
    global scheduler
    if scheduler:
        scheduler.start()
        logger.info(
            f"定时任务已启动: 日报生成于每天 "
            f"{server_config.report_hour:02d}:{server_config.report_minute:02d}"
        )
    yield
    if scheduler:
        scheduler.shutdown(wait=False)
        logger.info("定时任务已停止")


app = FastAPI(title="MC Server Analyzer API", version="0.1.0", lifespan=lifespan)

# 允许跨域（前端可能跑在不同端口）
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/api/v1/health")
async def health_check():
    """健康检查端点"""
    return {"status": "ok", "time": datetime.now().isoformat()}


@app.post("/api/v1/ingest")
async def ingest_data(request: Request):
    """接收 Agent 上传的数据

    鉴权方式（按优先级）：
      1. X-API-Key header（推荐）
      2. body 里的 api_key 字段（兼容旧 Agent）

    请求体格式：
    {
        "server_id": "xxx",
        "api_key": "xxx",        # 可选，推荐用 header
        "timestamp": "2026-07-18T13:30:00",
        "data": {
            "chat_messages": [...],
            "events": [...],
            "metrics": [...],
            "errors": [...]
        }
    }
    """
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON")

    server_id = body.get("server_id")
    # 优先从 header 取，兼容旧 Agent 从 body 取
    api_key = request.headers.get("X-API-Key") or body.get("api_key")
    data = body.get("data", {})

    # Agent 可附带管理员列表，更新到数据库（每次上传都同步，保持最新）
    admin_players = body.get("admin_players")
    if admin_players is not None:
        db.update_admin_players(server_id, admin_players)

    # 鉴权
    if not server_id or not api_key:
        raise HTTPException(status_code=401, detail="Missing server_id or api_key")

    if not db.verify_api_key(server_id, api_key):
        raise HTTPException(status_code=403, detail="Invalid server_id or api_key")

    # 存储数据
    try:
        # 性能指标
        metrics = data.get("metrics", [])
        for m in metrics:
            db.insert_metrics(server_id, m)

        # 聊天记录
        chats = data.get("chat_messages", [])
        if chats:
            db.insert_chat_messages(server_id, chats)

        # 事件
        events = data.get("events", [])
        if events:
            db.insert_events(server_id, events)

        # 错误/警告（作为事件存储）
        errors = data.get("errors", [])
        if errors:
            db.insert_events(server_id, errors)

        return {
            "status": "ok",
            "received": {
                "metrics": len(metrics),
                "chats": len(chats),
                "events": len(events),
                "errors": len(errors),
            },
        }

    except Exception as e:
        logger.error(f"数据存储失败: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/v1/reports/{server_id}")
async def get_reports(
    server_id: str,
    request: Request,
    limit: int = 7,
    api_key: str = Query("", description="API Key（鉴权用，X-API-Key header 也可）"),
    x_api_key: str = Header("", alias="X-API-Key"),
):
    """获取指定服务器的日报列表

    鉴权：X-API-Key header（推荐）或 ?api_key=xxx（兼容）
    """
    key = x_api_key or api_key
    if not db.verify_api_key(server_id, key):
        raise HTTPException(status_code=403, detail="Invalid api_key（请通过 X-API-Key header 或 ?api_key= 参数传入）")

    rows = db.conn.execute(
        "SELECT * FROM reports WHERE server_id = ? ORDER BY date DESC LIMIT ?",
        (server_id, limit),
    ).fetchall()
    return {"reports": [dict(r) for r in rows]}


@app.post("/api/v1/reports/{server_id}/generate")
async def generate_report(
    server_id: str,
    request: Request,
    date: str = "",
    api_key: str = Query("", description="API Key（鉴权用，X-API-Key header 也可）"),
    x_api_key: str = Header("", alias="X-API-Key"),
):
    """手动触发日报生成（测试用，不用等定时任务）

    用法：
      POST /api/v1/reports/{server_id}/generate?date=2026-07-18
      Header: X-API-Key: xxx
      不传 date 则默认生成今天的日报

    返回：
      { "status": "ok", "date": "2026-07-18" }
      日报内容通过 /api/v1/reports/{server_id} 查看
    """
    key = x_api_key or api_key
    if not db.verify_api_key(server_id, key):
        raise HTTPException(status_code=403, detail="Invalid api_key（请通过 X-API-Key header 或 ?api_key= 参数传入）")

    if not date:
        date = datetime.now().strftime("%Y-%m-%d")

    try:
        await report_generator.generate_for_server(server_id, date)
        return {"status": "ok", "date": date, "message": "日报已生成，通过 GET /reports/{server_id} 查看"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"日报生成失败: {e}")


@app.get("/reports/{server_id}/latest", response_class=HTMLResponse)
async def view_latest_report(
    server_id: str,
    request: Request,
    api_key: str = Query("", description="API Key（鉴权用，X-API-Key header 也可）"),
    x_api_key: str = Header("", alias="X-API-Key"),
):
    """Web 展示页：渲染最新日报为 HTML，浏览器直接打开可看

    用途：服主打开链接查看日报，或私发链接给他人演示。
    无需登录，通过 api_key 鉴权（query param 或 header）。

    用法：
      浏览器访问: http://your-saas:8000/reports/{server_id}/latest?api_key=xxx
    """
    key = x_api_key or api_key
    if not db.verify_api_key(server_id, key):
        raise HTTPException(status_code=403, detail="Invalid server_id or api_key")

    report = db.get_latest_report(server_id)
    if not report:
        server_name = server_id
        row = db.conn.execute(
            "SELECT name FROM servers WHERE id = ?", (server_id,)
        ).fetchone()
        if row:
            server_name = row["name"]
        return HTMLResponse(content=_render_empty_html(server_name))

    return HTMLResponse(content=_render_report_html(report))


@app.post("/api/v1/admin/register")
async def register_server(request: Request):
    """注册新服务器（管理接口，后续加鉴权）

    请求体：
    {
        "name": "我的生存服",
        "discord_webhook": "https://discord.com/api/webhooks/xxx"  # 可选
    }
    返回：
    {
        "server_id": "xxx",
        "api_key": "xxx"
    }
    """
    import uuid, secrets
    body = await request.json()
    server_id = str(uuid.uuid4())[:12]
    api_key = secrets.token_urlsafe(32)  # 43 字符的 URL 安全随机串
    api_key_hash = "sha256:" + hashlib.sha256(api_key.encode()).hexdigest()
    name = body.get("name", "unnamed")
    webhook = body.get("discord_webhook", "")
    admin_players = body.get("admin_players", [])

    if db.register_server(server_id, name, api_key_hash, webhook, admin_players):
        logger.info(f"新服务器注册: {name} ({server_id}), 管理员: {admin_players}")
        # api_key 明文只此一次返回，之后只存哈希
        return {"server_id": server_id, "api_key": api_key, "name": name}
    else:
        raise HTTPException(status_code=409, detail="Server already exists")


# ============================================================
# 定时任务
# ============================================================

async def daily_report_job():
    """每日日报生成任务"""
    if not report_generator:
        return

    yesterday = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")
    logger.info(f"开始执行日报生成任务: {yesterday}")

    servers = db.get_all_servers()
    for server in servers:
        try:
            await report_generator.generate_for_server(server["id"], yesterday)
        except Exception as e:
            logger.error(f"服务器 {server['id']} 日报生成失败: {e}")

    # 清理旧数据
    db.cleanup_old_data(server_config.data_retention_days)


async def cleanup_job():
    """每周清理任务"""
    if db and server_config:
        db.cleanup_old_data(server_config.data_retention_days)


# ============================================================
# 入口
# ============================================================

def main():
    global db, report_generator, scheduler, server_config

    parser = argparse.ArgumentParser(description="MC Server Analyzer SaaS Backend")
    parser.add_argument("--config", "-c", default="config.yml", help="配置文件路径")
    parser.add_argument("--debug", action="store_true", help="DEBUG 日志")
    args = parser.parse_args()

    if args.debug:
        logging.getLogger().setLevel(logging.DEBUG)

    # 加载配置
    server_config = ServerConfig.from_yaml(args.config)
    logger.info(f"配置已加载: host={server_config.host}:{server_config.port}")

    # 初始化数据库
    db = Database(server_config.db_path)
    db.init()

    # 初始化日报生成器
    report_generator = ReportGenerator(server_config, db)

    # 初始化定时任务（只创建和添加 job，不 start）
    # scheduler.start() 放到 lifespan 里，等 uvicorn 事件循环跑起来再启动
    scheduler = AsyncIOScheduler()
    # 每天指定时间生成日报
    scheduler.add_job(
        daily_report_job,
        "cron",
        hour=server_config.report_hour,
        minute=server_config.report_minute,
        id="daily_report",
    )
    # 每周清理旧数据
    scheduler.add_job(
        cleanup_job,
        "cron",
        day_of_week="mon",
        hour=4,
        id="cleanup",
    )

    # 启动 FastAPI（用 uvicorn）
    # uvicorn 会创建事件循环，lifespan 在事件循环内启动 scheduler
    logger.info(f"SaaS 后端启动: http://{server_config.host}:{server_config.port}")
    uvicorn.run(
        app,
        host=server_config.host,
        port=server_config.port,
        log_level="info",
    )


if __name__ == "__main__":
    main()

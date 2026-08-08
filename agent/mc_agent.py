#!/usr/bin/env python3
"""
MC Server Analyzer Agent
========================

这是部署在用户 MC 服务器上的极轻量采集程序。

设计目标（按优先级）：
  1. 绝不拖慢服务器（CPU<1%, 内存<50MB）
  2. 绝不崩溃（任何错误都要 catch，不能影响 MC 服务器）
  3. 数据不丢（上传失败时保留在缓冲区，下次重试）
  4. 部署简单（一个 Python 文件 + 一个配置文件）

架构（四个并发任务跑在同一个 asyncio 事件循环里）：

  ┌───────────────────────────────────────────────────┐
  │                Agent 主循环 (asyncio)              │
  │                                                   │
  │  Task 1: 日志采集器        Task 2: RCON 采集器     │
  │  (每 2 秒读日志新行)       (每 5 分钟跑 spark health)│
  │  → 解析聊天/事件/报错      → 解析 TPS/tick/CPU/内存  │
  │         │                        │                 │
  │         ▼                        ▼                 │
  │  ┌─────────────────────────────────────────────┐  │
  │  │           数据缓冲区 (内存队列)               │  │
  │  │ chat_messages[] / events[] / metrics[] / profiles[] │
  │  └──────────────────────┬──────────────────────┘  │
  │                         │                         │
  │  Task 3: Spark Profile      Task 4: 数据上传器      │
  │  → viewer URL / 调用树 JSON                         │
  │                (每 5 分钟 HTTPS POST)              │
  └───────────────────────────────────────────────────┘

数据流：
  MC 日志文件 → tail → 正则解析 → 结构化数据 → 缓冲 → HTTPS 上传 → SaaS 后端
  MC 控制台 → spark health --upload → Raw JSON → 结构化指标 → 缓冲 → SaaS 后端

依赖：
  - Python 3.8+（只用标准库 + pyyaml + requests）
  - 不需要 Java，不需要装 MC 插件，不修改服务端

部署：
  1. 把这个文件和 config.yml 放到服务器上
  2. pip install pyyaml requests
  3. 编辑 config.yml 填入 RCON 端口/密码、SaaS 地址/密钥
  4. python3 mc_agent.py --config config.yml
"""

import argparse
import asyncio
import json
import logging
import os
import re
import shlex
import signal
import socket
import struct
import sys
import threading
import time
from dataclasses import dataclass, field, asdict
from datetime import datetime
from pathlib import Path
from typing import Optional

try:
    import yaml
except ImportError:
    raise SystemExit("缺少依赖: pip install pyyaml requests")

try:
    import requests
except ImportError:
    raise SystemExit("缺少依赖: pip install pyyaml requests")


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("mc-agent")


# ============================================================
# 配置管理
# ============================================================
# 设计决策：配置和代码分离。所有可变参数（端口、密码、地址、频率）
# 都放 YAML 文件，代码里不硬编码。这样换服务器、改频率都不用改代码。

# 日志路径自动探测候选列表（按优先级排序）
_LOG_CANDIDATES = [
    os.environ.get("MC_LOG_FILE", ""),          # 环境变量最高优先
    "logs/latest.log",                           # Paper/Spigot 原生（相对路径）
    "/mc-server/logs/latest.log",                # Docker 常见挂载
    "/server/logs/latest.log",                   # itzg/minecraft-server 默认
    "/home/container/logs/latest.log",           # Pterodactyl 面板
    "server.log",                                # 旧版 Spigot/Vanilla
]


def _detect_log_path() -> str:
    """按优先级探测 MC 服务器日志文件路径

    遍历候选路径，返回第一个存在的路径；都不存在则返回默认值。
    """
    for path in _LOG_CANDIDATES:
        if path and Path(path).exists():
            logger.info(f"自动探测到日志文件: {path}")
            return path
    default = "logs/latest.log"
    logger.warning(
        f"未探测到 MC 日志文件，使用默认路径: {default}（请在 config.yml 中手动指定 log_file）"
    )
    return default


def _detect_ops_path() -> str:
    """探测 MC 服务端的 ops.json 路径

    优先级：
      1. 环境变量 MC_OPS_FILE
      2. 日志文件的同级父目录（logs/latest.log → ../ops.json）
      3. 常见服务端根目录候选
    """
    # 1. 环境变量
    env_path = os.environ.get("MC_OPS_FILE", "")
    if env_path and Path(env_path).exists():
        return env_path

    # 2. 从日志路径推导（日志在 <root>/logs/latest.log，ops 在 <root>/ops.json）
    log_path = _detect_log_path()
    log_parent = Path(log_path).resolve().parent  # logs/
    server_root = log_parent.parent               # server root
    ops_candidate = server_root / "ops.json"
    if ops_candidate.exists():
        return str(ops_candidate)

    # 3. 常见根目录候选
    for candidate in ["/mc-server/ops.json", "/server/ops.json",
                      "/home/container/ops.json", "ops.json"]:
        if Path(candidate).exists():
            return candidate

    return ""


def _load_admin_players_from_ops() -> list:
    """从 ops.json 读取管理员 IGN 列表

    ops.json 格式：
      [{"uuid": "...", "name": "PlayerName", "level": 4, ...}, ...]
    """
    ops_path = _detect_ops_path()
    if not ops_path:
        logger.info("未探测到 ops.json，管理员列表为空（可在 config.yml 手动配置）")
        return []

    try:
        with open(ops_path, "r", encoding="utf-8") as f:
            ops_data = json.load(f)
        if isinstance(ops_data, list):
            names = [entry.get("name", "") for entry in ops_data if entry.get("name")]
            if names:
                logger.info(f"从 ops.json 加载到 {len(names)} 名管理员: {', '.join(names)}")
            return names
    except (json.JSONDecodeError, OSError) as e:
        logger.warning(f"读取 ops.json 失败: {e}")
    return []


@dataclass
class AgentConfig:
    """Agent 配置，从 YAML 文件加载"""

    # --- RCON 配置（连 MC 服务器用）---
    rcon_host: str = "127.0.0.1"
    rcon_port: int = 25575
    rcon_password: str = ""
    console_pid: int = 0            # 0=自动识别 MC Java 进程
    docker_container: str = ""      # 空=按 Java PID 自动识别 Docker 容器

    # --- MCSManager 面板配置（可选）---
    # 当 Agent 无法直接访问 MC 进程/日志时（如 Lophine+MCSManager 托管），
    # 通过面板 API 间接发命令、拉日志、自动探测 RCON 配置。
    # 留空 mcsm_url 则不启用 MCSManager 模式，走原有的直连方案。
    mcsm_url: str = ""              # 面板地址，如 http://panel.example.com:23333
    mcsm_apikey: str = ""           # 面板 API Key（用户设置页生成）
    mcsm_daemon_id: str = ""        # 守护进程 UUID（节点 UUID）
    mcsm_instance_uuid: str = ""    # 实例 UUID
    mcsm_auto_rcon: bool = True     # 自动从实例配置提取 RCON 信息覆盖下面的值

    # --- 日志文件路径 ---
    # Paper/Spigot 默认在 logs/latest.log
    log_file: str = "logs/latest.log"

    # --- SaaS 后端配置 ---
    saas_url: str = "https://your-saas.com"
    server_id: str = ""       # 在 SaaS 注册后获得
    api_key: str = ""         # 在 SaaS 注册后获得

    # --- 管理员配置 ---
    # 管理员的 Minecraft IGN，这些玩家的行为不计入普通玩家洞察
    # 用于区分服主/管理员与普通玩家，分析管理员-玩家互动质量
    admin_players: list = None  # None=未配置，[]=空列表

    # --- 采集频率（秒）---
    log_poll_interval: int = 2       # 日志轮询间隔
    rcon_interval: int = 300         # RCON 采集间隔（5分钟）
    profile_interval: int = 1800     # Profile 采集间隔（30分钟）
    profile_duration: int = 60       # 每次 Profile 持续时间
    profile_fetch_full: bool = True  # 是否拉取完整调用树 JSON
    profile_max_size_mb: int = 50    # Profile 下载大小上限
    upload_interval: int = 300       # 上传间隔（5分钟）

    # --- 缓冲区上限（防止内存爆炸）---
    max_buffer_size: int = 10000     # 最多缓冲多少条记录

    # --- Windows 配置（可选）---
    # 仅 sys.platform == 'win32' 时生效，留空全部自动检测
    win_console_inject: bool = True   # true=尝试 AttachConsole 注入命令；false=仅用 RCON
    win_jar_patterns: list = None     # 自定义 JAR 匹配模式，None=使用内置默认列表

    @classmethod
    def from_yaml(cls, path: str) -> "AgentConfig":
        """从 YAML 文件加载配置

        使用方式：
            config = AgentConfig.from_yaml("config.yml")
        """
        with open(path, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f) or {}

        # 提取嵌套的 windows 段，展平到顶层
        win_cfg = data.pop("windows", {}) or {}
        if win_cfg:
            if "console_inject" in win_cfg and "win_console_inject" not in data:
                data["win_console_inject"] = win_cfg["console_inject"]
            if "jar_patterns" in win_cfg and "win_jar_patterns" not in data:
                data["win_jar_patterns"] = win_cfg["jar_patterns"]

        # 只取已知的字段，忽略 YAML 里多余的字段
        known_fields = {f.name for f in cls.__dataclass_fields__.values()}
        filtered = {k: v for k, v in data.items() if k in known_fields}
        config = cls(**filtered)

        # 日志路径自动探测：值为 "auto" 或空时按优先级探测
        if config.log_file in ("", "auto"):
            config.log_file = _detect_log_path()

        # 管理员列表：config.yml 显式配置优先，否则自动读 ops.json
        if not config.admin_players:
            config.admin_players = _load_admin_players_from_ops()

        return config


# ============================================================
# RCON 客户端（纯 socket 实现）
# ============================================================
# 设计决策：不用第三方 RCON 库，原因：
#   1. Agent 依赖越少越好（部署简单、不会因依赖冲突出问题）
#   2. RCON 协议很简单（TCP + 固定包头），手写比引依赖更可控
#   3. 方便做自动重连和错误处理
#
# RCON 协议说明：
#   - 基于 TCP，MC 服务端在 server.properties 里配置 enable-rcon=true
#   - 每个包格式: [长度4字节 LE][请求ID 4字节 LE][类型 4字节 LE][载荷字符串][\x00][\x00]
#   - 长度字段 = 后面所有字节的字节数（请求ID + 类型 + 载荷 + 2个\x00）
#   - 类型: 3=认证请求, 2=执行命令, 0=响应
#
# 认证流程：
#   1. 客户端发: 类型=3, 载荷=密码
#   2. 服务端回: 类型=2, 请求ID=原值(成功) 或 -1(失败)
#
# 命令执行：
#   1. 客户端发: 类型=2, 载荷=命令文本
#   2. 服务端回: 类型=0, 载荷=命令输出
#   注意：响应可能分多个包（每个包最大4096字节），需要按超时读取

class RCONClient:
    """RCON 客户端 - 纯 socket 实现

    使用方式：
        rcon = RCONClient("127.0.0.1", 25575, "password")
        rcon.connect()
        response = rcon.command("spark healthreport")
        rcon.disconnect()

    错误处理：
        - connect() 失败会抛异常，调用方需要 try/except
        - command() 失败返回空字符串，不会抛异常（Agent 不能崩）
        - 自动重连：如果 command 时连接已断，会尝试重连一次
    """

    # RCON 包类型常量
    TYPE_AUTH = 3          # 认证请求
    TYPE_AUTH_RESPONSE = 2 # 认证响应
    TYPE_EXEC = 2          # 执行命令
    TYPE_RESPONSE = 0      # 命令响应

    def __init__(self, host: str, port: int, password: str):
        self.host = host
        self.port = port
        self.password = password
        self.sock: Optional[socket.socket] = None
        self.request_id = 0
        self._command_lock = threading.Lock()

    def connect(self) -> bool:
        """连接并认证。成功返回 True，失败抛异常。"""
        try:
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.sock.settimeout(10)  # 连接和读写超时 10 秒
            self.sock.connect((self.host, self.port))
            self._auth()
            logger.info(f"RCON 已连接 {self.host}:{self.port}")
            return True
        except Exception as e:
            logger.error(f"RCON 连接失败: {e}")
            self.disconnect()
            raise

    def _auth(self):
        """发送认证包"""
        self.request_id = 0
        self._send_packet(self.TYPE_AUTH, self.password)
        resp_id, resp_type, _ = self._recv_packet()

        if resp_id == -1:
            raise ConnectionRefusedError("RCON 认证失败：密码错误")

    def command(self, cmd: str, response_timeout: float = 0.2) -> str:
        """执行命令，返回响应文本。

        如果连接断开，会自动重连一次。
        如果重连也失败，返回空字符串（Agent 不能崩）。
        """
        # Health 和 Profile 可能在不同线程同时采集，RCON 包不能交叉读写。
        with self._command_lock:
            if self.sock is None:
                try:
                    self.connect()
                except Exception:
                    return ""

            try:
                self.request_id += 1
                self._send_packet(self.TYPE_EXEC, cmd)
                return self._read_response(response_timeout)
            except (ConnectionError, socket.error, struct.error) as e:
                logger.warning(f"RCON 命令失败，尝试重连: {e}")
                self.disconnect()
                try:
                    self.connect()
                    self.request_id += 1
                    self._send_packet(self.TYPE_EXEC, cmd)
                    return self._read_response(response_timeout)
                except Exception as e2:
                    logger.error(f"RCON 重连后仍失败: {e2}")
                    return ""

    def _send_packet(self, pkt_type: int, payload: str):
        """发送一个 RCON 包"""
        payload_bytes = payload.encode("utf-8")
        # 包格式: [长度][请求ID][类型][载荷][\x00][\x00]
        # 长度 = 4(ID) + 4(类型) + len(载荷) + 1 + 1
        length = 4 + 4 + len(payload_bytes) + 2
        packet = struct.pack("<iii", length, self.request_id, pkt_type)
        packet += payload_bytes + b"\x00\x00"
        self.sock.sendall(packet)

    def _recv_packet(self) -> tuple:
        """接收一个 RCON 包，返回 (request_id, type, payload)"""
        # 先读 4 字节长度
        length_data = self._recv_exactly(4)
        length = struct.unpack("<i", length_data)[0]
        # 再读 length 字节的包体
        body = self._recv_exactly(length)
        request_id = struct.unpack("<i", body[0:4])[0]
        pkt_type = struct.unpack("<i", body[4:8])[0]
        # 载荷是 body[8:] 去掉末尾两个 \x00
        payload = body[8:-2].decode("utf-8", errors="replace")
        return request_id, pkt_type, payload

    def _recv_exactly(self, n: int) -> bytes:
        """确保读取恰好 n 个字节"""
        data = b""
        while len(data) < n:
            chunk = self.sock.recv(n - len(data))
            if not chunk:
                raise ConnectionError("RCON 连接已断开")
            data += chunk
        return data

    def _read_response(self, response_timeout: float = 0.2) -> str:
        """读取命令响应（可能多个包），用短超时检测结束"""
        # 策略：读完第一个包后，设短超时（200ms）继续读，
        # 如果超时说明响应读完了。spark health 输出约 800 字节，
        # 一个包就能装下，但保险起见处理多包情况。
        result = ""
        expected_id = self.request_id
        self.sock.settimeout(response_timeout)
        try:
            while True:
                response_id, pkt_type, payload = self._recv_packet()
                if response_id == expected_id and pkt_type == self.TYPE_RESPONSE:
                    result += payload
        except socket.timeout:
            pass  # 超时 = 响应读完了，正常
        finally:
            self.sock.settimeout(10)  # 恢复正常超时
        return result

    def disconnect(self):
        """断开连接"""
        if self.sock:
            try:
                self.sock.close()
            except Exception:
                pass
            self.sock = None


# ============================================================
# MCSManager 面板 API 客户端
# ============================================================
# 适用场景：Agent 无法直接访问 MC 进程的 /proc/{pid}/fd/0 或日志文件
#   （如朋友的服务器用 Lophine + MCSManager 面板托管，Agent 跑在别处）。
#
# MCSManager API 鉴权：URL 带 ?apikey=，头带 X-Requested-With: XMLHttpRequest
# 关键接口：
#   - GET /api/instance                         实例详情（含 RCON 配置/pid/玩家数）
#   - GET /api/protected_instance/command       发送命令（不返回输出）
#   - GET /api/protected_instance/outputlog     获取控制台输出
#   - GET /api/service/remote_services_system   节点列表（辅助发现 daemonId）
#
# 设计要点：
#   1. command API 不返回命令输出，输出要靠 outputlog 单独拉取
#   2. 实例配置里已含 RCON 信息（enableRcon/rconIp/rconPort/rconPassword），
#      优先复用 RCON（命令有返回值，能拿 spark JSON），RCON 不可用时降级走 command+outputlog
#   3. outputlog 返回全量日志文本，需做增量去重

import urllib.request
import urllib.parse
import urllib.error
import hashlib


class MCSManagerClient:
    """MCSManager 面板 API 客户端

    使用方式：
        client = MCSManagerClient(
            url="http://panel.example.com:23333",
            apikey="xxx",
            daemon_id="abc123",
            instance_uuid="def456",
        )
        detail = client.get_instance_detail()
        client.send_command("spark healthreport")
        log_text = client.get_output(size_kb=128)

    自动 RCON 探测：
        detail = client.get_instance_detail()
        rcon_cfg = client.extract_rcon_config(detail)
        # rcon_cfg = {"host": "...", "port": 25575, "password": "...", "enabled": True}
    """

    def __init__(self, url: str, apikey: str, daemon_id: str,
                 instance_uuid: str, timeout: int = 10):
        """初始化 MCSManager 客户端

        Args:
            url: 面板地址，如 http://panel.example.com:23333（不含尾部 /）
            apikey: 面板 API Key（用户设置页生成）
            daemon_id: 守护进程 UUID（节点 UUID）
            instance_uuid: 实例 UUID
            timeout: 请求超时秒数
        """
        self.base_url = url.rstrip("/")
        self.apikey = apikey
        self.daemon_id = daemon_id
        self.instance_uuid = instance_uuid
        self.timeout = timeout

    def _request(self, path: str, params: dict = None) -> dict:
        """发送 GET 请求到 MCSManager API

        Args:
            path: API 路径，如 /api/instance
            params: query 参数（会自动追加 apikey）

        Returns:
            响应 JSON 的 data 字段；失败抛异常
        """
        query = {"apikey": self.apikey}
        if params:
            query.update({k: v for k, v in params.items() if v is not None})

        url = f"{self.base_url}{path}?{urllib.parse.urlencode(query)}"

        req = urllib.request.Request(url, method="GET")
        req.add_header("X-Requested-With", "XMLHttpRequest")
        req.add_header("Content-Type", "application/json; charset=utf-8")

        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                body = resp.read().decode("utf-8", errors="replace")
                data = json.loads(body)
                if data.get("status") != 200:
                    raise RuntimeError(
                        f"MCSManager API {path} 返回非 200: "
                        f"status={data.get('status')}, data={str(data.get('data'))[:200]}"
                    )
                return data.get("data")
        except urllib.error.HTTPError as e:
            raise RuntimeError(f"MCSManager API {path} HTTP {e.code}: {e.reason}")
        except urllib.error.URLError as e:
            raise RuntimeError(f"MCSManager API {path} 连接失败: {e.reason}")

    def test_connection(self) -> bool:
        """测试面板连通性 + apikey 有效性"""
        try:
            self._request("/api/overview")
            return True
        except Exception as e:
            logger.error(f"MCSManager 连接测试失败: {e}")
            return False

    def get_instance_detail(self) -> dict:
        """获取实例详情

        返回示例：
        {
            "config": {
                "enableRcon": true,
                "rconIp": "127.0.0.1",
                "rconPort": 25575,
                "rconPassword": "xxx",
                ...
            },
            "info": {"currentPlayers": 3, "maxPlayers": 20, "version": "1.21.1"},
            "instanceUuid": "...",
            "processInfo": {"pid": 12345, "cpu": 0, "memory": 0, ...},
            "status": 3,  # 3=运行中
        }
        """
        return self._request("/api/instance", {
            "uuid": self.instance_uuid,
            "daemonId": self.daemon_id,
        })

    def send_command(self, command: str) -> bool:
        """发送命令到 MC 控制台（不返回命令输出）

        Args:
            command: 命令文本，如 "spark healthreport"，不加 /

        Returns:
            True=发送成功，False=失败
        """
        try:
            self._request("/api/protected_instance/command", {
                "uuid": self.instance_uuid,
                "daemonId": self.daemon_id,
                "command": command,
            })
            logger.debug(f"MCSManager 已发送命令: {command}")
            return True
        except Exception as e:
            logger.error(f"MCSManager 发送命令失败: {e}")
            return False

    def get_output(self, size_kb: int = 128) -> str:
        """获取控制台输出日志

        Args:
            size_kb: 拉取的日志大小（1~2048 KB）

        Returns:
            日志文本（可能多行）
        """
        try:
            return self._request("/api/protected_instance/outputlog", {
                "uuid": self.instance_uuid,
                "daemonId": self.daemon_id,
                "size": size_kb * 1024,
            }) or ""
        except Exception as e:
            logger.error(f"MCSManager 获取日志失败: {e}")
            return ""

    @staticmethod
    def extract_rcon_config(detail: dict) -> dict:
        """从实例详情中提取 RCON 配置

        Args:
            detail: get_instance_detail() 的返回值

        Returns:
            {"host": str, "port": int, "password": str, "enabled": bool}
            enabled=False 表示实例未启用 RCON
        """
        config = detail.get("config", {}) if detail else {}
        enabled = bool(config.get("enableRcon", False))
        host = config.get("rconIp", "") or "127.0.0.1"
        port = int(config.get("rconPort", 25575) or 25575)
        password = config.get("rconPassword", "") or ""
        return {
            "host": host,
            "port": port,
            "password": password,
            "enabled": enabled,
        }

    @staticmethod
    def extract_instance_info(detail: dict) -> dict:
        """从实例详情中提取运行状态信息

        Returns:
            {"status": int, "pid": int, "players": int, "max_players": int, "version": str}
            status: -1=忙碌, 0=停止, 1=停止中, 2=启动中, 3=运行中
        """
        info = detail.get("info", {}) if detail else {}
        proc = detail.get("processInfo", {}) if detail else {}
        return {
            "status": detail.get("status", 0) if detail else 0,
            "pid": int(proc.get("pid", 0) or 0),
            "players": int(info.get("currentPlayers", -1) or -1),
            "max_players": int(info.get("maxPlayers", -1) or -1),
            "version": info.get("version", "") or "",
        }

    # --- 自动发现 ---

    # MC 实例名称匹配关键词（不区分大小写）
    MC_NAME_KEYWORDS = ("minecraft", "mc", "craft", "paper", "spigot",
                        "folia", "leaves", "lophine", "purpur", "fabric",
                        "forge", "生存", "创造", "空岛", "小游戏")

    def discover_instances(self) -> list:
        """自动发现所有节点上的 MC 服务器实例

        遍历所有可用守护进程节点，列出每个节点下的实例，
        筛选出可能是 MC 服务器的实例（按名称关键词或 pingConfig 判断）。

        Returns:
            [{"daemon_id", "daemon_name", "instance_uuid", "instance_name",
              "status", "process_type", "ping_port"}, ...]
        """
        results = []

        # 1. 获取所有节点
        overview = self._request("/api/overview")
        remotes = overview.get("remote", []) if overview else []
        if not remotes:
            logger.warning("MCSManager 未找到任何节点（守护进程）")
            return results

        for remote in remotes:
            if not remote.get("available", False):
                continue
            daemon_id = remote.get("uuid", "")
            daemon_name = remote.get("remarks", "") or remote.get("ip", "")

            # 2. 获取该节点下的实例列表
            try:
                resp = self._request("/api/service/remote_service_instances", {
                    "daemonId": daemon_id,
                    "page": 1,
                    "page_size": 100,
                    "status": -1,  # -1 = 全部状态
                })
            except Exception as e:
                logger.warning(f"获取节点 {daemon_name} 的实例列表失败: {e}")
                continue

            instances = []
            if isinstance(resp, dict):
                instances = resp.get("data", []) or []
            elif isinstance(resp, list):
                instances = resp

            for inst in instances:
                config = inst.get("config", {}) or {}
                nickname = config.get("nickname", "") or ""
                process_type = config.get("processType", "") or ""
                ping_config = config.get("pingConfig", {}) or {}
                ping_port = int(ping_config.get("port", 0) or 0)

                # 判断是否 MC 服务器：名称含关键词，或 pingConfig 有端口
                name_lower = nickname.lower()
                is_mc = (
                    any(kw in name_lower for kw in self.MC_NAME_KEYWORDS)
                    or ping_port in (25565, 25566, 25567)
                )
                if not is_mc:
                    continue

                results.append({
                    "daemon_id": daemon_id,
                    "daemon_name": daemon_name,
                    "instance_uuid": inst.get("instanceUuid", ""),
                    "instance_name": nickname,
                    "status": inst.get("status", 0),
                    "process_type": process_type,
                    "ping_port": ping_port,
                })

        return results

    def auto_select_instance(self) -> Optional[dict]:
        """自动选择最可能的 MC 实例

        策略：
          1. 发现所有 MC 实例
          2. 如果只有一个，自动选中
          3. 如果多个，优先选运行中的（status=3）
          4. 仍有多个，打印列表并返回 None（需用户显式配置）

        Returns:
            选中的实例信息 dict，或 None（需用户手动配置）
        """
        instances = self.discover_instances()
        if not instances:
            logger.error("MCSManager 未发现任何 MC 服务器实例")
            return None

        if len(instances) == 1:
            inst = instances[0]
            logger.info(
                f"MCSManager 自动选中唯一 MC 实例: "
                f"{inst['instance_name']} (daemon={inst['daemon_name']})"
            )
            return inst

        # 多个实例：优先运行中的
        running = [i for i in instances if i["status"] == 3]
        if len(running) == 1:
            logger.info(
                f"MCSManager 自动选中运行中的 MC 实例: "
                f"{running[0]['instance_name']} (daemon={running[0]['daemon_name']})"
            )
            return running[0]

        # 多个候选：打印列表，要求用户显式配置
        logger.warning(
            f"MCSManager 发现 {len(instances)} 个 MC 实例，无法自动确定，"
            f"请在 config.yml 中显式填写 mcsm_daemon_id 和 mcsm_instance_uuid："
        )
        status_map = {-1: "忙碌", 0: "停止", 1: "停止中", 2: "启动中", 3: "运行中"}
        for i, inst in enumerate(instances):
            logger.warning(
                f"  [{i}] {inst['instance_name']} | "
                f"daemon={inst['daemon_name']} ({inst['daemon_id'][:8]}...) | "
                f"instance={inst['instance_uuid'][:8]}... | "
                f"状态={status_map.get(inst['status'], '?')} | "
                f"类型={inst['process_type'] or '通用'} | "
                f"端口={inst['ping_port'] or '-'}"
            )
        return None


# ============================================================
# 控制台命令发送器（通用方案）
# ============================================================
# 为什么需要这个而不是只用 RCON：
#   RCON 命令走 RconCommandSender，很多插件（包括 Paper 自带 spark）
#   不把输出返回给 RCON 客户端。但是交互式控制台（ConsoleCommandSender）
#   的命令输出会写入 stdout/日志，所有插件都适用。
#
# 原理：
#   直接向 MC 服务器进程的 stdin（/proc/{pid}/fd/0）写入命令文本，
#   模拟在控制台手动输入。输出正常写入日志/stdout。
#
# 通用性：
#   不依赖任何插件、不依赖 Docker、不依赖 RCON 密码。
#   只要 Agent 能访问 MC 服务器进程的 /proc/{pid}/fd/0 就能用。
#   （Agent 和 MC 跑在同一台机器上，进程 PID 可以从 /proc 或 ps 找到）

class ConsoleCommander:
    """通过 Docker 控制台、本机进程 stdin 或 MCSManager API 发送命令

    使用方式：
        # 直连模式（默认）
        cmd = ConsoleCommander(pid=12345)
        cmd.send("spark healthreport")

        # MCSManager 模式
        cmd = ConsoleCommander(mcsm_client=client)
        cmd.send("spark healthreport")
        # 命令输出去日志了，等 2 秒后用 LogTailer 或读日志提取
    """

    def __init__(self, pid: int = 0, docker_container: str = "",
                 rcon_port: int = 0, mcsm_client=None,
                 win_console_inject: bool = None):
        """初始化控制台命令发送器

        Args:
            pid: MC 服务器 java 进程的 PID。传 0 则自动查找。
            rcon_port: agent 配置的 RCON 端口，用于多容器场景区分（0=不使用）
            mcsm_client: MCSManagerClient 实例。传入则优先通过面板 API 发送命令，
                         跳过 /proc/fd 和 Docker 直连逻辑。
            win_console_inject: Windows 控制台注入开关。None=Windows 默认 True，
                               Linux 默认 False；True/False 显式覆盖。
        """
        self.mcsm_client = mcsm_client
        self.pid = pid
        self.docker_info = None
        self.docker_container = ""
        # Windows 控制台注入：None 时按平台自动决定
        if win_console_inject is None:
            self.win_console_inject = (sys.platform == "win32")
        else:
            self.win_console_inject = win_console_inject

        # MCSManager 模式：不走 Docker/PID 探测
        if self.mcsm_client:
            return

        # Windows 非 Docker 模式：跳过 Docker 检测（Docker Desktop 环境可后续支持）
        if sys.platform == "win32" and not docker_container:
            return

        self.docker_info = self._inspect_docker_container(
            docker_container, pid, rcon_port
        )
        self.docker_container = (
            self.docker_info.get("Id", "") if self.docker_info else ""
        )
        if self.docker_info:
            name = self.docker_info.get("Name", "").lstrip("/")
            logger.info(f"检测到 MC Docker 容器: {name} ({self.docker_container[:12]})")

    def is_available(self) -> bool:
        if self.mcsm_client:
            return True
        if self.docker_container:
            config = self.docker_info.get("Config", {})
            env = config.get("Env", []) or []
            pipe_enabled = any(
                item.upper() == "CREATE_CONSOLE_IN_PIPE=TRUE" for item in env
            )
            return pipe_enabled or bool(config.get("OpenStdin") and config.get("Tty"))
        if not self.pid:
            return False
        # Windows: 需要验证 AttachConsole 可行
        if sys.platform == "win32" and self.win_console_inject:
            return self._win32_console_probe()
        # Linux: 有 PID 即可写 /proc/{pid}/fd/0
        return True

    def send(self, command: str) -> bool:
        """向 MC 服务器控制台发送命令

        优先级：MCSManager API > Docker exec > Win32 控制台注入（Windows）> /proc/{pid}/fd/0（Linux）

        Args:
            command: 要执行的命令，如 "spark healthreport"，不加 /

        Returns:
            True=发送成功，False=发送失败
        """
        if self.mcsm_client:
            return self.mcsm_client.send_command(command)

        if self.docker_container:
            return self._send_via_docker(command)

        if not self.pid:
            self.pid = self._find_mc_pid()
            if not self.pid:
                logger.error("未找到 MC 服务器进程 PID")
                return False

        # Windows: 使用 Win32 控制台 API 注入命令
        if sys.platform == "win32" and self.win_console_inject:
            return self._send_via_win32_console(command)

        # Linux: 写入 /proc/{pid}/fd/0
        stdin_path = f"/proc/{self.pid}/fd/0"
        try:
            with open(stdin_path, "w", encoding="utf-8") as f:
                f.write(command + "\n")
                f.flush()
            logger.debug(f"已发送命令到控制台 (PID={self.pid}): {command}")
            return True
        except PermissionError:
            logger.error(
                f"无权限写入 {stdin_path}。"
                f"请以 root 或 MC 服务器进程相同用户运行 Agent"
            )
            return False
        except FileNotFoundError:
            logger.error(f"进程 PID={self.pid} 不存在或 stdin 不可访问: {stdin_path}")
            return False
        except Exception as e:
            logger.error(f"发送命令到控制台失败: {e}")
            return False

    # --- Win32 控制台注入（Windows 专用）---
    # 原理：通过 AttachConsole(pid) 附加到 MC 服务器的控制台会话，
    # 然后用 WriteConsoleInputW 向其 stdin 写入按键事件，
    # 等效于在控制台窗口手动输入命令。
    #
    # 前提：MC 服务器必须有控制台窗口（java -jar 启动，不是 javaw），
    #       Agent 和 MC 在同一 Windows 用户会话。
    # 限制：MC 作为 Windows 服务（Session 0）运行时不可用。

    _ATTACH_PARENT_PROCESS = 0xFFFFFFFF

    def _win32_console_probe(self) -> bool:
        """Dry-run 探测 AttachConsole 是否可行（不写入任何内容）。"""
        if not self.pid:
            return False
        try:
            kernel32 = ctypes.windll.kernel32
            # 先脱离当前控制台（如有）
            kernel32.FreeConsole()
            attached = kernel32.AttachProcess(self.pid)
            if not attached:
                logger.debug(
                    f"Win32 AttachConsole(PID={self.pid}) 失败，"
                    f"MC 可能以 Windows 服务运行或无控制台窗口"
                )
                return False
            kernel32.FreeConsole()
            # 重新附加回父进程控制台，恢复 Agent 日志输出
            kernel32.AttachProcess(self._ATTACH_PARENT_PROCESS)
            return True
        except Exception as e:
            logger.debug(f"Win32 控制台探测异常: {e}")
            return False

    def _send_via_win32_console(self, command: str) -> bool:
        """通过 Win32 Console API 向 MC 服务器控制台注入命令。

        使用 ctypes 调用 kernel32，零外部依赖。
        整个操作约 50ms（Attach + Write + Detach），不阻塞 MC 服务器。
        """
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.windll.kernel32

        # --- 构造 INPUT_RECORD 序列 ---
        # 每个字符生成 KeyDOWN + KeyUP，末尾追加 Enter
        class KEY_EVENT_RECORD(ctypes.Structure):
            _fields_ = [
                ("bKeyDown", wintypes.BOOL),
                ("wRepeatCount", wintypes.WORD),
                ("wVirtualKeyCode", wintypes.WORD),
                ("wVirtualScanCode", wintypes.WORD),
                ("uChar", wintypes.WCHAR),
                ("dwControlKeyState", wintypes.DWORD),
            ]

        class INPUT_RECORD(ctypes.Structure):
            _fields_ = [
                ("EventType", wintypes.WORD),
                ("KeyEvent", KEY_EVENT_RECORD),
            ]

        INPUT_KEYBOARD = 1
        events = []
        for ch in command:
            vk = ctypes.windll.user32.VkKeyScanW(ord(ch)) & 0xFF
            # KeyDOWN
            events.append(INPUT_RECORD(
                EventType=INPUT_KEYBOARD,
                KeyEvent=KEY_EVENT_RECORD(
                    bKeyDown=True, wRepeatCount=1,
                    wVirtualKeyCode=vk, wVirtualScanCode=0,
                    uChar=ch, dwControlKeyState=0,
                ),
            ))
            # KeyUP
            events.append(INPUT_RECORD(
                EventType=INPUT_KEYBOARD,
                KeyEvent=KEY_EVENT_RECORD(
                    bKeyDown=False, wRepeatCount=1,
                    wVirtualKeyCode=vk, wVirtualScanCode=0,
                    uChar=ch, dwControlKeyState=0,
                ),
            ))
        # Enter 键
        events.append(INPUT_RECORD(
            EventType=INPUT_KEYBOARD,
            KeyEvent=KEY_EVENT_RECORD(
                bKeyDown=True, wRepeatCount=1,
                wVirtualKeyCode=0x0D, wVirtualScanCode=0,
                uChar='\r', dwControlKeyState=0,
            ),
        ))
        events.append(INPUT_RECORD(
            EventType=INPUT_KEYBOARD,
            KeyEvent=KEY_EVENT_RECORD(
                bKeyDown=False, wRepeatCount=1,
                wVirtualKeyCode=0x0D, wVirtualScanCode=0,
                uChar='\r', dwControlKeyState=0,
            ),
        ))

        arr = (INPUT_RECORD * len(events))(*events)
        written = wintypes.DWORD(0)

        try:
            # 1. 脱离当前控制台
            kernel32.FreeConsole()

            # 2. 附加到 MC 服务器控制台
            if not kernel32.AttachProcess(self.pid):
                logger.error(
                    f"AttachConsole(PID={self.pid}) 失败。"
                    f"MC 可能以 Windows 服务（Session 0）运行，或 PID 无效"
                )
                kernel32.AttachProcess(self._ATTACH_PARENT_PROCESS)
                return False

            # 3. 写入按键事件
            stdin_handle = kernel32.GetStdHandle(-10)  # STD_INPUT_HANDLE = -10
            if not stdin_handle or stdin_handle == -1:
                logger.error("GetStdHandle(STD_INPUT_HANDLE) 失败")
                kernel32.FreeConsole()
                kernel32.AttachProcess(self._ATTACH_PARENT_PROCESS)
                return False

            result = kernel32.WriteConsoleInputW(
                stdin_handle, arr, len(events), ctypes.byref(written)
            )
            if not result:
                logger.error(f"WriteConsoleInputW 失败 (gle={ctypes.GetLastError()})")
                kernel32.FreeConsole()
                kernel32.AttachProcess(self._ATTACH_PARENT_PROCESS)
                return False

            logger.debug(f"已通过 Win32 控制台注入命令 (PID={self.pid}): {command}")
            return True

        except Exception as e:
            logger.error(f"Win32 控制台注入失败: {e}")
            return False
        finally:
            # 4. 脱离 MC 控制台，恢复 Agent 自己的控制台
            try:
                kernel32.FreeConsole()
                kernel32.AttachProcess(self._ATTACH_PARENT_PROCESS)
            except Exception:
                pass

    def _send_via_docker(self, command: str) -> bool:
        """优先使用官方控制台管道，其次使用容器开放的 stdin/TTY。"""
        import subprocess

        config = self.docker_info.get("Config", {})
        env = config.get("Env", []) or []
        console_pipe = any(
            item.upper() == "CREATE_CONSOLE_IN_PIPE=TRUE" for item in env
        )

        if console_pipe:
            try:
                result = subprocess.run(
                    ["docker", "exec", "--user", "1000", self.docker_container,
                     "mc-send-to-console", *shlex.split(command)],
                    capture_output=True, text=True, timeout=10,
                )
                if result.returncode == 0:
                    logger.info(f"已通过 Docker 控制台管道发送命令: {command}")
                    return True
                logger.warning(
                    f"mc-send-to-console 失败: {result.stderr.strip()[:300]}"
                )
            except (subprocess.TimeoutExpired, FileNotFoundError, OSError) as e:
                logger.warning(f"Docker 控制台管道调用失败: {e}")

        if config.get("OpenStdin") and config.get("Tty"):
            proc = None
            try:
                proc = subprocess.Popen(
                    ["docker", "attach", "--sig-proxy=false",
                     self.docker_container],
                    stdin=subprocess.PIPE,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                )
                proc.stdin.write((command + "\n").encode("utf-8"))
                proc.stdin.flush()
                time.sleep(0.2)
                # Docker 默认 detach keys：Ctrl-p, Ctrl-q。
                proc.stdin.write(b"\x10\x11")
                proc.stdin.flush()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    # sig-proxy=false 确保终止的只是 attach 客户端，不是 MC 容器。
                    proc.kill()
                    proc.wait(timeout=5)
                logger.info(f"已通过 Docker stdin/TTY 发送命令: {command}")
                return True
            except (BrokenPipeError, FileNotFoundError, OSError,
                    subprocess.SubprocessError) as e:
                logger.error(f"Docker stdin/TTY 发送命令失败: {e}")
                if proc and proc.poll() is None:
                    proc.kill()

        logger.error(
            "MC 位于 Docker，但容器没有可用控制台输入。请在 compose 中设置 "
            "CREATE_CONSOLE_IN_PIPE: 'true'，或同时设置 stdin_open: true 和 tty: true"
        )
        return False

    @staticmethod
    def _inspect_docker_container(container: str, pid: int,
                                  rcon_port: int = 0) -> Optional[dict]:
        """按显式名称、容器特征或 Java 宿主 PID 定位 Docker 容器。

        三层检测策略（优先级从高到低）：
          1. 显式容器名/ID（container 参数非空时直接用）
          2. 特征匹配：itzg/minecraft-server 镜像 + MC 端口/环境变量
             多容器时用 RCON 端口映射区分
          3. PID 匹配：cgroup 提取容器 ID，或 docker top 逐个检查
        """
        import subprocess

        try:
            # --- 显式指定容器名/ID ---
            if container:
                result = subprocess.run(
                    ["docker", "inspect", container], capture_output=True,
                    text=True, timeout=10,
                )
                if result.returncode == 0:
                    infos = json.loads(result.stdout)
                    if infos:
                        logger.info(f"使用显式指定的容器: {container}")
                        return infos[0]
                logger.warning(f"显式指定的容器 {container} inspect 失败，尝试自动检测")

            # --- 获取所有运行中容器 ---
            result = subprocess.run(
                ["docker", "ps", "-q"], capture_output=True,
                text=True, timeout=5,
            )
            if result.returncode != 0 or not result.stdout.strip():
                return None
            targets = [item for item in result.stdout.splitlines() if item]
            if not targets:
                return None

            result = subprocess.run(
                ["docker", "inspect", *targets], capture_output=True,
                text=True, timeout=10,
            )
            if result.returncode != 0:
                logger.warning(f"Docker inspect 失败: {result.stderr.strip()[:300]}")
                return None
            infos = json.loads(result.stdout)
            if not infos:
                return None

            # --- 第一层：特征匹配 ---
            # 筛选 itzg/minecraft-server 镜像或有 MC 服务端 TYPE 环境变量的容器
            mc_containers = []
            for info in infos:
                image = info.get("Config", {}).get("Image", "").lower()
                env_list = info.get("Config", {}).get("Env", []) or []
                env_str = " ".join(env_list).upper()

                # 匹配 itzg/minecraft-server 镜像，或 TYPE 环境变量为 MC 服务端类型
                is_mc_image = "minecraft-server" in image
                is_mc_type = any(
                    t in env_str for t in (
                        "TYPE=CUSTOM", "TYPE=PAPER", "TYPE=SPIGOT",
                        "TYPE=FORGE", "TYPE=FABRIC", "TYPE=VANILLA",
                        "TYPE=BUKKIT",
                    )
                )
                # 排除代理类容器（BungeeCord/Velocity）
                is_proxy = any(
                    t in env_str for t in ("TYPE=BUNGEECORD", "TYPE=VELOCITY")
                )

                if (is_mc_image or is_mc_type) and not is_proxy:
                    mc_containers.append(info)

            if mc_containers:
                # 只有一个 MC 容器，直接用
                if len(mc_containers) == 1:
                    name = mc_containers[0].get("Name", "").lstrip("/")
                    logger.info(f"特征匹配命中唯一 MC 容器: {name}")
                    return mc_containers[0]

                # 多个 MC 容器，用 RCON 端口映射区分
                if rcon_port:
                    for info in mc_containers:
                        ports = info.get("NetworkSettings", {}).get("Ports", {})
                        # 检查 25575 端口映射是否匹配 agent 配置的 rcon_port
                        rcon_mapping = ports.get("25575/tcp") or []
                        for binding in rcon_mapping:
                            host_port = binding.get("HostPort", "")
                            if host_port == str(rcon_port):
                                name = info.get("Name", "").lstrip("/")
                                logger.info(
                                    f"RCON 端口 {rcon_port} 匹配命中容器: {name}"
                                )
                                return info
                    logger.warning(
                        f"多个 MC 容器但 RCON 端口 {rcon_port} 未匹配到任何容器，"
                        f"使用第一个 MC 容器"
                    )
                    return mc_containers[0]
                else:
                    logger.warning(
                        f"检测到 {len(mc_containers)} 个 MC 容器但未配置 RCON 端口，"
                        f"使用第一个: {mc_containers[0].get('Name', '').lstrip('/')}"
                    )
                    return mc_containers[0]

            # --- 第二层：PID 匹配（fallback）---
            # 通过 cgroup 提取容器 ID
            if pid:
                try:
                    cgroup = Path(f"/proc/{pid}/cgroup").read_text(
                        encoding="utf-8", errors="replace"
                    )
                    match = re.search(
                        r"(?:docker[\-/]|cri-containerd[\-/])([0-9a-f]{12,64})",
                        cgroup,
                    ) or re.search(r"/([0-9a-f]{64})(?:\.scope)?(?:\n|$)", cgroup)
                    if match:
                        cid = match.group(1)
                        for info in infos:
                            if info.get("Id", "").startswith(cid):
                                name = info.get("Name", "").lstrip("/")
                                logger.info(f"cgroup PID 匹配命中容器: {name}")
                                return info
                except OSError:
                    pass

                # docker top 逐个检查
                for info in infos:
                    container_id = info.get("Id", "")
                    if not container_id:
                        continue
                    top = subprocess.run(
                        ["docker", "top", container_id, "-eo", "pid"],
                        capture_output=True, text=True, timeout=5,
                    )
                    if top.returncode != 0:
                        continue
                    container_pids = {
                        int(value.strip()) for value in top.stdout.splitlines()[1:]
                        if value.strip().isdigit()
                    }
                    if int(pid) in container_pids:
                        name = info.get("Name", "").lstrip("/")
                        logger.info(f"docker top PID 匹配命中容器: {name}")
                        return info

            logger.warning("Docker 容器检测：所有匹配策略均未命中")
        except (subprocess.TimeoutExpired, FileNotFoundError, OSError,
                ValueError, json.JSONDecodeError) as e:
            logger.debug(f"Docker 容器检测不可用: {e}")
        return None

    @staticmethod
    def _find_mc_pid(jar_patterns: list = None) -> int:
        """自动查找 MC 服务器进程 PID

        Linux: 使用 pgrep 匹配 java 进程命令行中的 jar 名模式。
        Windows: 使用 wmic 或 PowerShell 匹配 java.exe 进程命令行。

        Args:
            jar_patterns: 自定义 JAR 匹配模式列表（来自 config.yml windows.jar_patterns）。
                          为 None 时使用内置默认列表。

        Returns:
            匹配到的进程 PID，找不到返回 0。
        """
        import subprocess

        default_patterns = [
            r"server.*\.jar", r"minecraft_server", r"paper.*\.jar",
            r"spigot.*\.jar", r"purpur.*\.jar", r"fabric.*\.jar",
            r"forge.*\.jar", r"neoforge.*\.jar",
            r"leaf.*\.jar", r"leaves.*\.jar",
        ]
        patterns = jar_patterns if jar_patterns else default_patterns

        if sys.platform == "win32":
            return ConsoleCommander._find_mc_pid_win(patterns)
        return ConsoleCommander._find_mc_pid_linux(patterns)

    @staticmethod
    def _find_mc_pid_linux(patterns: list) -> int:
        """Linux: pgrep 匹配 java 进程命令行"""
        import subprocess
        for pattern in patterns:
            try:
                result = subprocess.run(
                    ["pgrep", "-f", pattern],
                    capture_output=True, text=True, timeout=5,
                )
                pids = result.stdout.strip().split("\n")
                if pids and pids[0]:
                    pid = int(pids[0])
                    logger.info(f"自动检测到 MC 进程 PID={pid} (匹配: {pattern})")
                    return pid
            except (subprocess.TimeoutExpired, ValueError, FileNotFoundError):
                continue
        return 0

    @staticmethod
    def _find_mc_pid_win(patterns: list) -> int:
        """Windows: 通过 wmic 或 PowerShell 查找 MC 服务器的 java.exe 进程

        优先 wmic（快），失败降级 PowerShell（兼容 Win11 24H2+）。
        """
        for pattern in patterns:
            pid = ConsoleCommander._wmic_find_java(pattern)
            if pid:
                return pid
            pid = ConsoleCommander._ps_find_java(pattern)
            if pid:
                return pid
        return 0

    @staticmethod
    def _wmic_find_java(pattern: str) -> int:
        """通过 wmic 查询 java.exe 进程命令行，匹配 JAR 模式。"""
        import subprocess
        try:
            result = subprocess.run(
                ["wmic", "process", "where", "name='java.exe'",
                 "get", "processid,commandline"],
                capture_output=True, text=True, timeout=5,
            )
            for line in result.stdout.splitlines():
                line = line.strip()
                if not line or line.startswith("CommandLine") or line.startswith("Node"):
                    continue
                if re.search(pattern, line, re.IGNORECASE):
                    pid = line.split()[-1]
                    if pid.isdigit():
                        logger.info(f"[wmic] 自动检测到 MC 进程 PID={pid} (匹配: {pattern})")
                        return int(pid)
        except (subprocess.TimeoutExpired, FileNotFoundError, OSError):
            pass
        return 0

    @staticmethod
    def _ps_find_java(pattern: str) -> int:
        """通过 PowerShell Get-CimInstance 查询 java.exe 进程（wmic 降级方案）。"""
        import subprocess
        import json as _json
        try:
            ps_cmd = (
                "Get-CimInstance Win32_Process -Filter \"name='java.exe'\" | "
                "Select-Object -Property ProcessId,CommandLine | "
                "ConvertTo-Json -Compress"
            )
            result = subprocess.run(
                ["powershell", "-NoProfile", "-Command", ps_cmd],
                capture_output=True, text=True, timeout=8,
            )
            data = _json.loads(result.stdout)
            # 单条记录时 ConvertTo-Json 返回 dict，多条返回 list
            processes = data if isinstance(data, list) else [data]
            for proc in processes:
                cmdline = proc.get("CommandLine", "") or ""
                if re.search(pattern, cmdline, re.IGNORECASE):
                    pid = proc.get("ProcessId", 0)
                    if pid:
                        logger.info(f"[PowerShell] 自动检测到 MC 进程 PID={pid} (匹配: {pattern})")
                        return int(pid)
        except (subprocess.TimeoutExpired, FileNotFoundError, OSError,
                ValueError, _json.JSONDecodeError):
            pass
        return 0


# ============================================================
# 日志采集器
# ============================================================
# 设计决策：用轮询而不是 inotify/watchdog
#   - 轮询更简单、更可移植（Linux/Mac/Windows 都能用）
#   - 每 2 秒读一次新行，性能开销几乎为零
#   - MC 日志写入频率不高，2 秒延迟完全可接受
#
# 日志轮转处理：
#   - MC 服务端每天轮转日志（latest.log → 年-月-日-1.log）
#   - 轮转后 latest.log 会被重建（inode 变化或文件大小归零）
#   - 检测方式：记录上次读取的文件大小和 inode，
#     如果 inode 变了或文件大小变小了，说明轮转了，从头读

class LogTailer:
    """日志 tail 采集器（支持本地文件和 MCSManager 远程日志）

    使用方式：
        # 本地文件模式
        tailer = LogTailer("logs/latest.log")
        for line in tailer.get_new_lines():
            print(line)

        # MCSManager 远程日志模式
        tailer = LogTailer("", mcsm_client=client)
        for line in tailer.get_new_lines():
            print(line)
    """

    # MCSManager 模式下每次拉取的日志大小（KB）
    MCSM_FETCH_SIZE_KB = 256
    # MCSManager 模式下去重用的行 hash 集合上限
    MCSM_DEDUP_MAX = 500

    def __init__(self, log_file: str = "", mcsm_client=None):
        """初始化日志采集器

        Args:
            log_file: 本地日志文件路径（MCSManager 模式可留空）
            mcsm_client: MCSManagerClient 实例。传入则从面板 outputlog API 拉取日志，
                         忽略本地文件。
        """
        self.mcsm_client = mcsm_client
        self.log_file = Path(log_file) if log_file else None
        self.position = 0     # 上次读取到的文件位置
        self.inode = None     # 上次的文件 inode（检测轮转）

        # MCSManager 模式的增量去重状态
        self._mcsm_seen_hashes = None  # set，首次拉取时延迟初始化（首次全量接收）
        self._mcsm_last_tail = ""      # 上次拉取的最后一行，用于快速定位分界

    def get_new_lines(self) -> list:
        """获取自上次调用以来的新日志行。

        返回行列表（不含换行符）。无新内容返回空列表。
        """
        if self.mcsm_client:
            return self._get_new_lines_mcsm()
        return self._get_new_lines_local()

    def _get_new_lines_local(self) -> list:
        """本地文件模式：从文件尾部读取增量"""
        if not self.log_file or not self.log_file.exists():
            return []

        try:
            stat = self.log_file.stat()

            # 检测日志轮转：inode 变了 或 文件变小了
            current_inode = stat.st_ino
            if self.inode is not None and (current_inode != self.inode or stat.st_size < self.position):
                logger.info("检测到日志轮转，从头开始读取")
                self.position = 0

            self.inode = current_inode

            # 没有新内容
            if stat.st_size <= self.position:
                return []

            # 读取新内容
            with open(self.log_file, "r", encoding="utf-8", errors="replace") as f:
                f.seek(self.position)
                lines = f.readlines()
                self.position = f.tell()

            # 去掉换行符
            return [line.rstrip("\n") for line in lines if line.strip()]

        except Exception as e:
            logger.error(f"读取日志失败: {e}")
            return []

    def _get_new_lines_mcsm(self) -> list:
        """MCSManager 模式：从 outputlog API 拉取增量日志

        outputlog API 返回最近 N KB 的全量控制台文本，需要做增量去重。
        去重策略：
          1. 首次拉取：全部当新行（初始化 seen_hashes）
          2. 后续拉取：用行内容 hash 去重，只返回没见过的行
          3. seen_hashes 维护最近 MCSM_DEDUP_MAX 条，防止内存膨胀
        """
        raw = self.mcsm_client.get_output(size_kb=self.MCSM_FETCH_SIZE_KB)
        if not raw:
            return []

        # 按行分割，去掉空行
        all_lines = [ln.rstrip("\r\n") for ln in raw.split("\n") if ln.strip()]
        if not all_lines:
            return []

        # 首次拉取：初始化 seen_hashes，返回全部行
        if self._mcsm_seen_hashes is None:
            self._mcsm_seen_hashes = set()
            new_lines = []
            for ln in all_lines:
                h = hashlib.md5(ln.encode("utf-8")).hexdigest()
                self._mcsm_seen_hashes.add(h)
                new_lines.append(ln)
            # 限制集合大小
            if len(self._mcsm_seen_hashes) > self.MCSM_DEDUP_MAX:
                self._mcsm_seen_hashes = set(
                    list(self._mcsm_seen_hashes)[-self.MCSM_DEDUP_MAX:]
                )
            self._mcsm_last_tail = all_lines[-1]
            return new_lines

        # 后续拉取：去重
        new_lines = []
        for ln in all_lines:
            h = hashlib.md5(ln.encode("utf-8")).hexdigest()
            if h not in self._mcsm_seen_hashes:
                self._mcsm_seen_hashes.add(h)
                new_lines.append(ln)

        # 限制集合大小：超过上限时只保留最近的
        if len(self._mcsm_seen_hashes) > self.MCSM_DEDUP_MAX:
            # 重建集合：用最近 MCSM_DEDUP_MAX 行的 hash
            recent_hashes = set()
            for ln in all_lines[-self.MCSM_DEDUP_MAX:]:
                recent_hashes.add(hashlib.md5(ln.encode("utf-8")).hexdigest())
            self._mcsm_seen_hashes = recent_hashes

        if new_lines:
            self._mcsm_last_tail = all_lines[-1]

        return new_lines


# ============================================================
# 日志解析器
# ============================================================
# 设计决策：用正则匹配 MC 日志格式
#   - MC 日志格式相对固定：[HH:MM:SS LEVEL]: [Source] content
#   - 不同类型的内容（聊天、进出服、报错）用不同的正则匹配
#   - 匹配不到的行就跳过，不做猜测
#
# MC 日志行类型：
#   聊天:     [HH:MM:SS INFO]: <PlayerName> message
#   加入:     [HH:MM:SS INFO]: PlayerName joined the game
#   离开:     [HH:MM:SS INFO]: PlayerName left the game
#   死亡:     [HH:MM:SS INFO]: PlayerName was slain by Zombie
#   服务器:   [HH:MM:SS INFO]: [Server] message
#   插件:     [HH:MM:SS INFO]: [PluginName] message
#   报错:     [HH:MM:SS ERROR]: Could not pass event...
#   警告:     [HH:MM:SS WARN]: ...
#
# 注意：聊天格式可能因聊天插件不同而变化（如 VentureChat、TownyChat）
#       MVP 阶段先支持原生格式，后续加适配层

class LogParser:
    """MC 日志行解析器

    使用方式：
        parser = LogParser()
        parsed = parser.parse("[13:25:00 INFO]: <Steve> hello world")
        # parsed = {"type": "chat", "time": "13:25:00", "player": "Steve", "message": "hello world"}
    """

    # MC 日志行基础格式
    # Paper/Spigot:  [08:54:52 INFO]: content
    # Lophine/Fabric: [00:21:44] [Async Chat Thread - #134/INFO]: content
    # Forge: [08:43:13] [Server thread/INFO] [net.minecraft.server/]: content
    # 统一策略：匹配 [时间]，然后非贪婪匹配到级别关键字，再匹配 ]:，最后是内容
    BASE_PATTERN = re.compile(
        r"^\[(\d{2}:\d{2}:\d{2})\b.*?"
        r"(INFO|WARN|ERROR|FATAL|DEBUG|TRACE)\]?:\s*"
        r"(.*)$"
    )

    # 聊天消息：<PlayerName> message
    # 可能带前缀：[Not Secure] [ 萌新 ] <PlayerName> message
    # 前缀部分在 parse() 里用 CHAT_SEARCH 在 content 中搜索
    CHAT_PATTERN = re.compile(r"<(\w+)>\s*(.*)$")

    # 玩家加入：PlayerName joined the game
    JOIN_PATTERN = re.compile(r"joined the game")

    # 玩家离开：PlayerName left the game
    LEAVE_PATTERN = re.compile(r"left the game")

    # 玩家死亡：各种死亡消息（被杀、掉落、淹死等）
    # 这里用宽松匹配，捕获 "XXX was/went/drowned/fell..."
    DEATH_PATTERN = re.compile(
        r"^(\w+)\s+"
        r"(was|went|drowned|fell|blew up|died|slain|shot|killed|"
        r"pummeled|suffocated|starved|struck|withered)\b(.*)$"
    )

    # 服务器消息：[Server] message
    SERVER_MSG_PATTERN = re.compile(r"^\[Server\]\s*(.*)$")

    # Spark 消息：[⚡] message
    SPARK_PATTERN = re.compile(r"^\[⚡\]\s*(.*)$")

    def parse(self, line: str) -> Optional[dict]:
        """解析一行日志，返回结构化字典。无法识别返回 None。"""
        m = self.BASE_PATTERN.match(line)
        if not m:
            return None

        time_str = m.group(1)
        level = m.group(2)
        content = m.group(3)

        # 补全日期（日志里只有时间，没有日期）
        today = datetime.now().strftime("%Y-%m-%d")
        timestamp = f"{today}T{time_str}"

        # ERROR/WARN 级别的日志当作错误/警告事件
        if level in ("ERROR", "FATAL"):
            return {
                "type": "error",
                "timestamp": timestamp,
                "level": level,
                "message": content,
            }

        if level == "WARN":
            return {
                "type": "warning",
                "timestamp": timestamp,
                "level": level,
                "message": content,
            }

        # INFO 级别按内容类型再匹配

        # 聊天：内容里搜索 <PlayerName> message
        # 聊天行可能带前缀：[Not Secure] [ 萌新 ] <PlayerName> message
        # 用 search 而不是 match，跳过前缀直接找 <名字>
        m = self.CHAT_PATTERN.search(content)
        if m:
            player = m.group(1)
            message = m.group(2)

            # 过滤机器人/系统消息（不以正常玩家名发送的消息）
            # 特征：名字包含 URL、IP、路径、API 端点等非玩家名特征
            if re.search(r'(https?://|:\d{4,}|/api|/hook|\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3})', player):
                return None  # 机器人消息，跳过不采集

            return {
                "type": "chat",
                "timestamp": timestamp,
                "player": player,
                "message": message,
            }

        # 加入/离开：用 search，因为 content 可能带线程前缀
        if self.JOIN_PATTERN.search(content):
            # 从 content 里提取玩家名
            # 格式: "PlayerName joined the game" 或 "xxx/PlayerName joined the game"
            join_match = re.search(r"([^\s/]+)\s+joined the game", content)
            player = join_match.group(1) if join_match else "unknown"
            return {
                "type": "join",
                "timestamp": timestamp,
                "player": player,
            }

        if self.LEAVE_PATTERN.search(content):
            leave_match = re.search(r"([^\s/]+)\s+left the game", content)
            player = leave_match.group(1) if leave_match else "unknown"
            return {
                "type": "leave",
                "timestamp": timestamp,
                "player": player,
            }

        # 死亡
        m = self.DEATH_PATTERN.match(content)
        if m:
            return {
                "type": "death",
                "timestamp": timestamp,
                "player": m.group(1),
                "cause": (m.group(2) + m.group(3)).strip(),
            }

        # 无法识别的 INFO 行，跳过
        # （包括插件输出、keepalive、各种系统消息等）
        return None


# ============================================================
# Spark Health 采集器
# ============================================================
# 设计决策：基于实际 Spark v1.10.152 输出格式解析
#   - 先跑 /spark health 拿到原始文本
#   - 用正则逐段提取 TPS / Tick durations / CPU / Memory / Disk
#   - 过滤掉 Unicode 进度条
#   - 解析失败的字段保持默认值（0），不阻塞其他字段
#
# 实际输出格式（来自用户服务器 Spark v1.10.152）：
#   > TPS from last 5s, 10s, 1m, 5m, 15m:
#       20.0, 20.0, 19.68, 19.93, 19.98
#   > Tick durations (min/med/95%ile/max ms) from last 10s, 1m:
#       9.4/14.0/25.6/92.7; 0.2/11.1/36.5/794.4
#   > CPU usage from last 10s, 1m, 15m:
#       49%, 44%, 44%  (system)
#       49%, 44%, 44%  (process)
#   > Memory usage:
#       1.9 GB / 14.6 GB   (12%)
#   > Disk usage:
#       45.4 TB / 58.3 TB   (77%)
#
# 关键指标：tick_1m_max
#   TPS 均值可能正常（19.68），但 tick_1m_max 可能很高（794.4ms）。
#   这说明有隐藏的卡顿尖峰——TPS 看不出来，但玩家能感觉到。
#   这是产品核心价值之一：发现均值掩盖的问题。

class SparkCollector:
    """Spark Health 采集器 — 通用方案，不依赖特定部署方式

    使用方式：
        collector = SparkCollector(
            rcon=rcon_client,
            log_file="logs/latest.log",
            console=console_commander,
        )
        metrics = collector.collect()

    数据采集优先级：
      1. 控制台执行 health --upload，拉取 Spark Raw JSON
      2. 控制台执行 health，解析规范化日志
      3. RCON 直接返回（降级）

    为什么控制台 stdin 是主方案：
      RCON 走 RconCommandSender，插件输出不返回给 RCON。
      控制台 stdin 走 ConsoleCommandSender，输出写入 stdout/日志，所有插件通用。
      不依赖 Docker、不依赖 spark 插件是否写日志、不依赖任何特殊配置。
      只要 Agent 和 MC 在同一台机器上就能用。
    """

    VIEWER_URL_PATTERN = re.compile(
        r"https?://spark\.lucko\.me/[A-Za-z0-9_-]+"
    )

    def __init__(self, rcon: Optional[RCONClient] = None, log_file: str = "",
                 console: ConsoleCommander = None, mcsm_client=None):
        self.rcon = rcon
        self.log_file = Path(log_file) if log_file else None
        self.console = console
        self.mcsm_client = mcsm_client

    # --- 正则模式 ---

    # TPS: 5 个值 (5s, 10s, 1m, 5m, 15m)
    TPS_PATTERN = re.compile(
        r"TPS from last.*?:\s*\n\s*"
        r"\*?([\d.]+),\s*\*?([\d.]+),\s*\*?([\d.]+),\s*"
        r"\*?([\d.]+),\s*\*?([\d.]+)"
    )

    # Tick durations: 2组×4值 (min/med/95th/max; min/med/95th/max)
    TICK_PATTERN = re.compile(
        r"Tick durations.*?:\s*\n\s*"
        r"([\d.]+)/([\d.]+)/([\d.]+)/([\d.]+);\s*"
        r"([\d.]+)/([\d.]+)/([\d.]+)/([\d.]+)"
    )

    # CPU: system 行
    CPU_SYS_PATTERN = re.compile(
        r"([\d.]+)%,\s*([\d.]+)%,\s*([\d.]+)%\s*\(system\)"
    )

    # CPU: process 行
    CPU_PROC_PATTERN = re.compile(
        r"([\d.]+)%,\s*([\d.]+)%,\s*([\d.]+)%\s*\(process\)"
    )

    # Memory: 兼容 GB/MB
    MEM_PATTERN = re.compile(
        r"([\d.]+)\s*(GB|MB)\s*/\s*([\d.]+)\s*(GB|MB)\s*\(([\d.]+)%\)"
    )
    MEM_SECTION_PATTERN = re.compile(
        r">\s*Memory usage:\s*\n\s*"
        r"([\d.]+)\s*(GB|MB)\s*/\s*([\d.]+)\s*(GB|MB)\s*\(([\d.]+)%\)"
    )

    # Disk: 兼容 TB/GB/MB
    DISK_PATTERN = re.compile(
        r"([\d.]+)\s*(TB|GB|MB)\s*/\s*([\d.]+)\s*(TB|GB|MB)\s*\(([\d.]+)%\)"
    )
    DISK_SECTION_PATTERN = re.compile(
        r">\s*Disk usage:\s*\n\s*"
        r"([\d.]+)\s*(TB|GB|MB)\s*/\s*([\d.]+)\s*(TB|GB|MB)\s*\(([\d.]+)%\)"
    )

    # --- 通用文本指标提取正则（不依赖特定核心/插件）---
    # 设计思路：不管什么核心、什么命令，输出的都是文本。
    # 关键指标的出现模式有限，用统一正则匹配即可。

    # TPS -- Paper/Spigot: "TPS from last 1m, 5m, 15m: 20.0, 19.9, 20.0"
    GENERIC_TPS_PAPER = re.compile(
        r"TPS.*?(?:1m|last\s*1)[^:]*:\s*\*?([\d.]+)[, ]+\*?([\d.]+)[, ]+\*?([\d.]+)"
    )
    # TPS -- Essentials: "当前服务器TPS=20.01" / "TPS=20.01"
    GENERIC_TPS_EQ = re.compile(r"TPS\s*[=：]\s*([\d.]+)")
    # TPS -- Lophine/Luminol: "Lowest/Median/Highest Region TPS: 19.99"
    GENERIC_TPS_REGION = re.compile(
        r"(Lowest|Median|Highest)\s+(?:Region\s+)?TPS[:\s]+([\d.]+)"
    )
    # TPS -- 后缀: "19.99 TPS" (Luminol 区域行末尾)
    GENERIC_TPS_SUFFIX = re.compile(r"([\d.]+)\s*TPS")

    # MSPT -- "0.40 MSPT" (Luminol 区域行)
    GENERIC_MSPT = re.compile(r"([\d.]+)\s*MSPT")

    # 内存 -- Lophine: "Memory: 3,960 MB / 8,192 MB (48.3%)"
    GENERIC_MEM_LOPHINE = re.compile(
        r"Memory:\s*([\d,]+)\s*MB\s*/\s*([\d,]+)\s*MB\s*\(([\d.]+)%\)"
    )
    # 内存 -- Essentials: "最大内存：2,048MB。已分配内存：2,048MB。空闲内存：1,515MB。"
    GENERIC_MEM_ESSENTIALS = re.compile(
        r"最大内存[：:]\s*([\d,]+)\s*MB.*?已分配内存[：:]\s*([\d,]+)\s*MB.*?空闲内存[：:]\s*([\d,]+)\s*MB"
    )

    # 玩家数 -- "Online Players: 0"
    GENERIC_PLAYERS = re.compile(r"Online\s+Players[:\s]+(\d+)")

    # 区域利用率 -- "Utilisation: 1.2% / 200.0%"
    GENERIC_UTIL = re.compile(r"Utilisation:\s*([\d.]+)%\s*/\s*([\d.]+)%")

    def collect(self) -> dict:
        """采集一次 Spark health 数据，返回结构化指标字典。

        采集优先级：
          1. 控制台执行 healthreport --upload，拉取 Spark Raw JSON
          2. 控制台执行 healthreport，解析规范化后的日志文本
          3. RCON 触发执行 + 日志文本解析（Windows 跨会话降级）
          4. RCON 直接返回（降级）
          5. RCON 原版 /tps（最后兜底，不依赖 spark）

        控制台可用条件：
          - 直连模式：console 可用 且 本地日志文件可读
          - MCSManager 模式：console 可用（日志从 outputlog API 拉取，不需要本地文件）
        """
        console_ready = bool(self.console and self.console.is_available())
        has_local_log = bool(self.log_file and self.log_file.exists())

        # --- 路径 1：结构化 Raw JSON（最稳定）---
        # 控制台可用即可：MCSManager 模式从 outputlog API 等 URL，直连模式从本地日志读 URL
        if console_ready:
            metrics = self._collect_via_upload()
            if metrics:
                return metrics
            logger.warning("Spark healthreport Raw JSON 采集失败，降级为文本解析")

        # --- 路径 2：控制台 + 日志文本解析 ---
        # 直连模式：从本地日志文件提取 spark 块
        # MCSManager 模式：从 outputlog API 提取 spark 块
        if console_ready:
            raw = self._collect_via_console()
            if raw:
                metrics = self._parse_raw(raw)
                if metrics:
                    return metrics
            logger.warning("控制台日志解析 spark healthreport 失败，尝试 RCON+日志路径")

        # --- 路径 3：RCON 触发 + 日志文本解析（Windows 跨会话降级）---
        # console 不可用时，用 RCON 发命令触发执行，从日志读取输出
        # 适用：Windows Server AttachConsole 跨会话失败、Linux /proc/fd 不可写
        if not console_ready and self.rcon and has_local_log:
            raw = self._collect_via_rcon_and_log()
            if raw:
                metrics = self._parse_raw(raw)
                if metrics:
                    return metrics
            logger.warning("RCON+日志采集 spark healthreport 失败，尝试 RCON 直接返回")

        # --- 路径 4：RCON 直接返回（降级）---
        if self.rcon:
            raw = self.rcon.command("spark healthreport", response_timeout=5.0)
            if raw and "TPS" in raw:
                metrics = self._parse_raw(raw)
                if metrics:
                    return metrics

        # --- 路径 5：通用文本指标提取（不依赖 spark，兼容所有核心）---
        # 通过任意可用通道（RCON 或控制台）发送候选命令（tps / gc），
        # 收集所有文本响应，用统一正则提取 TPS / MSPT / 内存等指标。
        # 适配：直连 RCON、Docker 控制台、MCSManager API 均可走通。
        metrics = self._collect_via_generic_commands()
        if metrics:
            logger.info("通用文本指标采集成功")
            return metrics

        logger.warning("所有采集方案均失败")
        return {}

    # --- 通用文本指标采集（路径5：不依赖 spark，兼容所有核心）---
    # 候选命令列表：按优先级排列，第一个有响应的命令也会被使用，
    # 但所有命令的响应都会被拼在一起提取指标，最大化覆盖。
    GENERIC_CANDIDATE_COMMANDS = ["tps", "gc"]

    def _collect_via_generic_commands(self) -> dict:
        """通用文本指标采集 -- 通过任意可用通道发送候选命令，统一正则提取。

        适配所有部署模式：
          - RCON 可用时：直接发命令拿 RCON 响应文本
          - 控制台可用时（Docker / MCSManager / /proc/fd / Win32）：
            发命令后从日志读取输出（直连读本地文件，MCSManager 读 outputlog API）
          - 两者都可用时：RCON 优先（响应更快、不需要等日志写入）

        不关心核心类型（Paper/Spigot/Lophine/Luminol/Purpur/Folia...），
        也不关心命令来源（原版/Essentials/其他插件），只要输出文本中
        包含可识别的指标模式即可提取。
        """
        responses = []

        # --- 通道 1：RCON 直接返回 ---
        if self.rcon:
            for cmd in self.GENERIC_CANDIDATE_COMMANDS:
                try:
                    raw = self.rcon.command(cmd, response_timeout=5.0)
                    if raw and raw.strip():
                        cleaned = self._strip_formatting(raw)
                        responses.append(cleaned)
                        logger.debug(f"RCON {cmd} 响应 ({len(cleaned)} chars)")
                except Exception as e:
                    logger.debug(f"RCON {cmd} 失败: {e}")

        # --- 通道 2：控制台 + 日志（Docker / MCSManager / 直连）---
        # RCON 没拿到足够数据时，尝试通过控制台发命令并从日志读取
        if not responses and self.console and self.console.is_available():
            for cmd in self.GENERIC_CANDIDATE_COMMANDS:
                if not self.console.send(cmd):
                    continue
                # 等待输出写入日志
                time.sleep(2)
                raw = self._read_recent_log()
                if raw:
                    cleaned = self._strip_formatting(raw)
                    responses.append(cleaned)
                    logger.debug(f"控制台 {cmd} 日志响应 ({len(cleaned)} chars)")

        if not responses:
            logger.warning("通用采集：所有命令通道均无响应")
            return {}

        # 合并所有响应文本，统一提取
        combined = "\n".join(responses)
        metrics = self._extract_generic_metrics(combined)
        if not metrics:
            logger.warning(f"通用采集：未能从响应中提取任何指标，原始文本: {combined[:500]}")
            return {}

        metrics["timestamp"] = datetime.now().isoformat()
        metrics["source"] = "generic_text"
        metrics["tps_raw"] = combined[:2000]

        logger.info(
            f"通用文本采集: TPS={metrics.get('tps_1m', '?')}, "
            f"MSPT(min/max)={metrics.get('mspt_min', '?')}/{metrics.get('mspt_max', '?')}, "
            f"MEM={metrics.get('mem_percent', '?')}%, "
            f"Players={metrics.get('online_players', '?')}"
        )
        return metrics

    def _extract_generic_metrics(self, text: str) -> dict:
        """从任意文本中提取 TPS / MSPT / 内存等指标。

        不关心文本来源（哪个核心、哪个命令），纯模式匹配。
        返回的 dict 只包含成功提取到的字段。
        """
        metrics = {}

        # --- TPS ---
        # 优先 Paper/Spigot 格式 (1m/5m/15m 三值)
        m = self.GENERIC_TPS_PAPER.search(text)
        if m:
            metrics["tps_1m"] = float(m.group(1))
            metrics["tps_5m"] = float(m.group(2))
            metrics["tps_15m"] = float(m.group(3))

        # Region TPS (Lophine/Luminol: Lowest/Median/Highest)
        tps_region = {}
        for m in self.GENERIC_TPS_REGION.finditer(text):
            label = m.group(1).lower()
            tps_region[label] = float(m.group(2))
        if tps_region:
            metrics.update({f"tps_{k}": v for k, v in tps_region.items()})
            # 用 region 值填充标准 tps_1m/5m/15m 字段
            if "tps_1m" not in metrics and "median" in tps_region:
                metrics["tps_1m"] = tps_region["median"]
            if "tps_5m" not in metrics and "lowest" in tps_region:
                metrics["tps_5m"] = tps_region["lowest"]
            if "tps_15m" not in metrics and "highest" in tps_region:
                metrics["tps_15m"] = tps_region["highest"]

        # Essentials 等号格式 (TPS=20.01)
        if "tps_1m" not in metrics:
            m = self.GENERIC_TPS_EQ.search(text)
            if m:
                metrics["tps_1m"] = float(m.group(1))

        # 后缀格式 (19.99 TPS) -- 最后兜底，取最低值最保守
        if "tps_1m" not in metrics:
            tps_suffixes = [
                float(m.group(1)) for m in self.GENERIC_TPS_SUFFIX.finditer(text)
            ]
            if tps_suffixes:
                metrics["tps_1m"] = min(tps_suffixes)

        # --- MSPT (毫秒/帧) ---
        mspt_values = [float(m.group(1)) for m in self.GENERIC_MSPT.finditer(text)]
        if mspt_values:
            metrics["mspt_min"] = min(mspt_values)
            metrics["mspt_max"] = max(mspt_values)
            metrics["mspt_avg"] = round(sum(mspt_values) / len(mspt_values), 2)

        # --- 内存 ---
        # Lophine 格式: "Memory: 3,960 MB / 8,192 MB (48.3%)"
        m = self.GENERIC_MEM_LOPHINE.search(text)
        if m:
            metrics["mem_used_mb"] = int(m.group(1).replace(",", ""))
            metrics["mem_total_mb"] = int(m.group(2).replace(",", ""))
            metrics["mem_percent"] = float(m.group(3))

        # Essentials 格式: "最大内存：2,048MB。已分配内存：2,048MB。空闲内存：1,515MB。"
        if "mem_total_mb" not in metrics:
            m = self.GENERIC_MEM_ESSENTIALS.search(text)
            if m:
                total = int(m.group(1).replace(",", ""))
                allocated = int(m.group(2).replace(",", ""))
                free = int(m.group(3).replace(",", ""))
                metrics["mem_total_mb"] = total
                metrics["mem_used_mb"] = allocated - free
                metrics["mem_percent"] = (
                    round((allocated - free) / total * 100, 1) if total else 0
                )

        # --- 玩家数 ---
        m = self.GENERIC_PLAYERS.search(text)
        if m:
            metrics["online_players"] = int(m.group(1))

        # --- 区域利用率 (Folia 分支特有) ---
        m = self.GENERIC_UTIL.search(text)
        if m:
            metrics["server_utilisation"] = float(m.group(1))

        # 至少要拿到 TPS 才算有效
        if not any(k.startswith("tps_") for k in metrics):
            return {}

        return metrics

    def _read_recent_log(self) -> str:
        """读取最近的日志输出（直连模式读本地文件，MCSManager 读 outputlog API）"""
        if self.mcsm_client:
            try:
                return self.mcsm_client.get_output(size_kb=128) or ""
            except Exception as e:
                logger.debug(f"MCSManager outputlog 读取失败: {e}")
                return ""
        if self.log_file and self.log_file.exists():
            try:
                # 读最后 8KB
                size = self.log_file.stat().st_size
                offset = max(0, size - 8192)
                with open(self.log_file, "r", encoding="utf-8", errors="replace") as f:
                    f.seek(offset)
                    return f.read()
            except Exception as e:
                logger.debug(f"日志文件读取失败: {e}")
                return ""
        return ""

    def _collect_via_upload(self) -> dict:
        """执行 health --upload，通过 viewer Raw JSON 获取结构化指标。"""
        if not self.console.send("spark healthreport --upload"):
            return {}

        if self.mcsm_client:
            viewer_url = self._wait_for_viewer_url_mcsm(timeout=30)
        else:
            try:
                start_pos = self.log_file.stat().st_size
            except OSError:
                start_pos = 0
            viewer_url = self._wait_for_viewer_url(start_pos, timeout=30)

        if not viewer_url:
            logger.warning("spark healthreport --upload 未返回 viewer URL")
            return {}

        health_data = self._fetch_health_json(viewer_url)
        if not health_data:
            return {}

        metrics = self._parse_health_json(health_data)
        if not metrics:
            logger.warning("Spark Raw JSON 中未找到可识别的 health 指标")
            return {}

        metrics["viewer_url"] = viewer_url
        metrics["spark_health_raw"] = health_data
        metrics["source"] = "spark_health_upload"
        logger.info(f"Spark health Raw JSON 采集成功: {viewer_url}")
        return metrics

    def _collect_via_console(self) -> str:
        """通过控制台发送 spark health，从日志提取输出

        MCSManager 模式：console 走 API 发命令，从 outputlog API 拉取输出
        直连模式：console 走 /proc/fd，从本地日志文件读取输出
        """
        # 1. 通过控制台发送命令
        if not self.console.send("spark healthreport"):
            return ""

        # 2. 等待输出写入日志，然后提取 spark 输出块
        if self.mcsm_client:
            raw = self._wait_and_extract_mcsm(wait_seconds=3)
            if not raw:
                raw = self._wait_and_extract_mcsm(wait_seconds=2)
        else:
            try:
                start_pos = self.log_file.stat().st_size
            except Exception:
                start_pos = 0
            raw = self._wait_and_extract(start_pos, wait_seconds=3)
            if not raw:
                raw = self._wait_and_extract(start_pos, wait_seconds=2)

        if raw:
            logger.info("控制台采集 spark health 成功")
        return raw or ""

    def _collect_via_rcon_and_log(self) -> str:
        """通过 RCON 发送 spark health 命令，从本地日志文件提取输出

        适用场景：Windows Server 跨会话无法 AttachConsole，
        或 Linux 上 /proc/{pid}/fd/0 不可写（如 Lophine+MCSManager）。

        原理：RCON 发送命令时，即使 RCON 客户端拿不到返回值
        （spark 不把输出写给 RconCommandSender），命令本身会在
        服务端执行，输出写入 logs/latest.log。因此：
          1. 记录发送前的日志文件位置
          2. 通过 RCON 发送 spark healthreport（忽略返回值）
          3. 等待几秒后从日志增量读取，提取 spark 输出块
        """
        if not self.rcon or not self.log_file or not self.log_file.exists():
            return ""

        # 1. 记录发送前的日志位置
        try:
            start_pos = self.log_file.stat().st_size
        except Exception:
            start_pos = 0

        # 2. 通过 RCON 发送命令（忽略返回值，命令会执行）
        self.rcon.command("spark healthreport", response_timeout=1.0)

        # 3. 等待输出写入日志，然后提取
        raw = self._wait_and_extract(start_pos, wait_seconds=3)
        if not raw:
            raw = self._wait_and_extract(start_pos, wait_seconds=2)

        if raw:
            logger.info("RCON+日志采集 spark health 成功")
        return raw or ""

    def _wait_for_viewer_url_mcsm(self, timeout: int = 30) -> str:
        """MCSManager 模式：轮询 outputlog API 等待 Spark viewer URL"""
        pending = ""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            time.sleep(0.5)
            raw = self.mcsm_client.get_output(size_kb=128)
            if not raw:
                continue
            pending = (pending + raw)[-8192:]
            cleaned = self._strip_formatting(pending)
            match = self.VIEWER_URL_PATTERN.search(cleaned)
            if match:
                return match.group(0)
        return ""

    def _fetch_health_json(self, viewer_url: str) -> Optional[dict]:
        """拉取完整 Health JSON；旧版接口不支持 full 时自动退回元数据。"""
        for suffix in ("?raw=1&full=true", "?raw=1"):
            try:
                with requests.get(
                    viewer_url + suffix, stream=True, timeout=(10, 60)
                ) as resp:
                    resp.raise_for_status()
                    body = bytearray()
                    for chunk in resp.iter_content(chunk_size=64 * 1024):
                        body.extend(chunk)
                        if len(body) > 10 * 1024 * 1024:
                            raise ValueError("Health JSON 超过 10MB 安全上限")
                    data = json.loads(body.decode("utf-8"))
                    if isinstance(data, dict):
                        return data
            except (requests.RequestException, UnicodeDecodeError,
                    json.JSONDecodeError, ValueError) as e:
                logger.warning(f"拉取 Spark health JSON 失败 ({suffix}): {e}")
        return None

    @staticmethod
    def _json_get(data: dict, *names, default=None):
        if not isinstance(data, dict):
            return default
        for name in names:
            if name in data:
                return data[name]
        return default

    @staticmethod
    def _as_float(value) -> Optional[float]:
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _cpu_percent(value) -> Optional[float]:
        value = SparkCollector._as_float(value)
        if value is None:
            return None
        # Protobuf 统计通常使用 0..1；兼容已经转换成百分数的 JSON。
        return value * 100 if 0 <= value <= 1 else value

    def _parse_health_json(self, data: dict) -> dict:
        """把 Spark HealthData/HealthDataLite JSON 映射为现有指标字段。"""
        metadata = self._json_get(data, "metadata", default={})
        platform = self._json_get(
            metadata, "platformStatistics", "platform_statistics", default={}
        )
        system = self._json_get(
            metadata, "systemStatistics", "system_statistics", default={}
        )
        metrics = {"timestamp": datetime.now().isoformat()}

        generated = self._json_get(metadata, "generatedTime", "generated_time")
        try:
            if generated:
                metrics["timestamp"] = datetime.fromtimestamp(
                    int(generated) / 1000
                ).isoformat()
        except (TypeError, ValueError, OSError):
            pass

        tps = self._json_get(platform, "tps", default={})
        for source_name, target_name in (
            ("last1m", "tps_1m"), ("last5m", "tps_5m"),
            ("last15m", "tps_15m"),
        ):
            value = self._as_float(self._json_get(tps, source_name))
            if value is not None:
                metrics[target_name] = value

        mspt = self._json_get(platform, "mspt", default={})
        last_1m = self._json_get(mspt, "last1m", default={})
        for source_name, target_name in (
            ("min", "tick_1m_min"), ("median", "tick_1m_med"),
            ("percentile95", "tick_1m_p95"), ("max", "tick_1m_max"),
        ):
            value = self._as_float(self._json_get(last_1m, source_name))
            if value is not None:
                metrics[target_name] = value

        cpu = self._json_get(system, "cpu", default={})
        for usage_name, prefix in (
            ("processUsage", "cpu_proc"), ("systemUsage", "cpu_sys"),
        ):
            usage = self._json_get(
                cpu, usage_name,
                "process_usage" if usage_name == "processUsage" else "system_usage",
                default={},
            )
            for window, suffix in (("last1m", "1m"), ("last15m", "15m")):
                value = self._cpu_percent(self._json_get(usage, window))
                if value is not None:
                    metrics[f"{prefix}_{suffix}"] = value

        memory = self._json_get(platform, "memory", default={})
        heap = self._json_get(memory, "heap", default={})
        used = self._as_float(self._json_get(heap, "used"))
        total = self._as_float(self._json_get(heap, "max"))
        if total is None or total <= 0:
            total = self._as_float(self._json_get(heap, "committed"))
        if used is not None:
            metrics["mem_used_mb"] = int(used / 1024 / 1024)
        if total is not None and total > 0:
            metrics["mem_total_mb"] = int(total / 1024 / 1024)
            if used is not None:
                metrics["mem_percent"] = used * 100 / total

        disk = self._json_get(system, "disk", default={})
        disk_used = self._as_float(self._json_get(disk, "used"))
        disk_total = self._as_float(self._json_get(disk, "total"))
        if disk_used is not None:
            metrics["disk_used_gb"] = disk_used / 1024 / 1024 / 1024
        if disk_total is not None and disk_total > 0:
            metrics["disk_total_gb"] = disk_total / 1024 / 1024 / 1024
            if disk_used is not None:
                metrics["disk_percent"] = disk_used * 100 / disk_total

        if not any(key.startswith(("tps_", "tick_", "cpu_", "mem_", "disk_"))
                   for key in metrics):
            return {}
        return metrics

    def _wait_and_extract(self, start_pos: int, wait_seconds: float = 2.0) -> str:
        """等待指定秒数后，从日志文件提取 spark health 输出块。

        Args:
            start_pos: 命令发出前的日志文件位置（字节偏移）
            wait_seconds: 等待秒数

        Returns:
            spark health 输出块的原始文本，找不到返回空字符串
        """
        # 分段 sleep（每次最多 0.5 秒），这样 Ctrl+C 时能及时响应
        deadline = time.monotonic() + wait_seconds
        while time.monotonic() < deadline:
            time.sleep(min(0.5, deadline - time.monotonic()))

        try:
            # 检测日志轮转：如果文件变小了，从头读
            current_size = self.log_file.stat().st_size
            if current_size < start_pos:
                logger.info("检测到日志轮转，从头读取")
                start_pos = 0

            with open(self.log_file, "r", encoding="utf-8", errors="replace") as f:
                f.seek(start_pos)
                new_lines = f.readlines()
        except Exception as e:
            logger.error(f"读取日志失败: {e}")
            return ""

        return self._extract_spark_block(new_lines)

    def _wait_and_extract_mcsm(self, wait_seconds: float = 2.0) -> str:
        """MCSManager 模式：等待后从 outputlog API 拉取日志，提取 spark 块。

        outputlog 返回最近 N KB 全量文本，从中提取最后一个 spark health 块。
        spark healthreport 5 分钟才执行一次，256KB 足够覆盖最近输出。

        Args:
            wait_seconds: 等待秒数（让 MC 服务端把输出写到控制台）

        Returns:
            spark health 输出块原始文本，找不到返回空字符串
        """
        deadline = time.monotonic() + wait_seconds
        while time.monotonic() < deadline:
            time.sleep(min(0.5, deadline - time.monotonic()))

        raw = self.mcsm_client.get_output(size_kb=256)
        if not raw:
            return ""

        lines = raw.split("\n")
        return self._extract_spark_block(lines)

    def _extract_spark_block(self, lines: list) -> str:
        """从日志行列表中提取 spark health 输出块。

        spark health 输出块的特征（来自实际 Spark v1.10.152 日志）：
          [HH:MM:SS INFO]: [⚡] Generating server health report...
          [HH:MM:SS INFO]:
          > TPS from last 5s, 10s, 1m, 5m, 15m:
              20.0, 20.0, 19.68, 19.93, 19.98
          > Tick durations (min/med/95%ile/max ms) from last 10s, 1m:
              9.4/14.0/25.6/92.7; 0.2/11.1/36.5/794.4
          > CPU usage from last 10s, 1m, 15m:
              49%, 44%, 44%  (system)
              49%, 44%, 44%  (process)
          > Memory usage:
              1.9 GB / 14.6 GB   (12%)
              [┃┃┃┃┃╻╻╻...]
          > Disk usage:
              45.4 TB / 58.3 TB   (77%)
              [┃┃┃┃┃╻╻╻...]

        判断规则：
          - 块开始：包含 "> TPS from last" 的行
          - 块内容：以 ">" 开头的行（段标题）、以空格开头的行（数据行）、
                    进度条行 [┃╻...]、空行
          - 块结束：遇到不符合上述特征的行（回到普通日志格式）
        """
        spark_lines = []
        in_block = False
        saw_disk_heading = False

        for line in lines:
            # Paper 会给 health 的每一行都加日志前缀；Forge 则可能只给首行加。
            # 先统一清理前缀，再进行块识别和正则解析。
            stripped = self._normalize_log_line(line)

            if "> TPS from last" in stripped:
                in_block = True

            if not in_block:
                continue

            spark_lines.append(stripped)
            if "> Disk usage" in stripped:
                saw_disk_heading = True
            elif saw_disk_heading and self.DISK_PATTERN.search(stripped):
                break

            # 防止异常日志导致无限收集；正常报告远少于 60 行。
            if len(spark_lines) >= 60:
                break

        return "\n".join(spark_lines) if spark_lines else ""

    @staticmethod
    def _strip_formatting(text: str) -> str:
        # 清除 MC 颜色码：§a, §7, §x, §# 等所有 §+单字符格式
        # 以及 Lophine/某些插件用的 §x§r§g 等多段颜色码
        text = re.sub(r"\u00a7[0-9a-fk-orx#]", "", text, flags=re.IGNORECASE)
        # 清除 ANSI 颜色码
        return re.sub(r"\x1b\[[0-9;]*m", "", text)

    @classmethod
    def _normalize_log_line(cls, line: str) -> str:
        line = cls._strip_formatting(line.rstrip("\r\n"))
        # Paper/Spigot: [08:54:52 INFO]: content
        line = re.sub(
            r"^\[\d{2}:\d{2}:\d{2}\s+(?:TRACE|DEBUG|INFO|WARN|ERROR|FATAL)\]:\s*",
            "", line,
        )
        # 当前用户环境/Fabric: [08:43:13] [Server thread/INFO]: content
        line = re.sub(
            r"^\[\d{2}:\d{2}:\d{2}\]\s*"
            r"\[[^\]]+/(?:TRACE|DEBUG|INFO|WARN|ERROR|FATAL)\]:\s*",
            "", line,
        )
        # Forge/NeoForge: [date] [thread/INFO] [logger/]: content
        line = re.sub(
            r"^\[[^\]]+\]\s*\[[^\]]+/(?:TRACE|DEBUG|INFO|WARN|ERROR|FATAL)\]"
            r"\s*\[[^\]]+\]:\s*",
            "", line,
        )
        line = re.sub(r"^\[System\]\s*\[CHAT\]\s*", "", line)
        return line

    def _parse_raw(self, raw: str) -> dict:
        """解析 spark health 原始文本，返回结构化指标字典。"""
        # RCON 返回也可能带颜色码/ANSI；日志前缀按行统一清理。
        raw = "\n".join(self._normalize_log_line(line) for line in raw.splitlines())

        metrics = {
            "timestamp": datetime.now().isoformat(),
            "spark_raw": raw,  # 保留原始文本用于调试
        }

        # 逐段解析
        self._parse_tps(raw, metrics)
        self._parse_ticks(raw, metrics)
        self._parse_cpu(raw, metrics)
        self._parse_memory(raw, metrics)
        self._parse_disk(raw, metrics)

        if not any(key.startswith(("tps_", "tick_", "cpu_", "mem_", "disk_"))
                   for key in metrics):
            logger.warning("spark health 文本存在，但没有解析出任何指标")
            return {}

        logger.info(
            f"Spark 采集: TPS={metrics.get('tps_1m', '?')}, "
            f"tick_max={metrics.get('tick_1m_max', '?')}ms, "
            f"CPU={metrics.get('cpu_proc_1m', '?')}%, "
            f"MEM={metrics.get('mem_percent', '?')}%"
        )

        return metrics

    def _parse_tps(self, raw: str, metrics: dict):
        m = self.TPS_PATTERN.search(raw)
        if m:
            metrics["tps_5s"] = float(m.group(1))
            metrics["tps_10s"] = float(m.group(2))
            metrics["tps_1m"] = float(m.group(3))
            metrics["tps_5m"] = float(m.group(4))
            metrics["tps_15m"] = float(m.group(5))

    def _parse_ticks(self, raw: str, metrics: dict):
        m = self.TICK_PATTERN.search(raw)
        if m:
            # 10s 窗口: min/med/95th/max
            metrics["tick_10s_min"] = float(m.group(1))
            metrics["tick_10s_med"] = float(m.group(2))
            metrics["tick_10s_p95"] = float(m.group(3))
            metrics["tick_10s_max"] = float(m.group(4))
            # 1m 窗口: min/med/95th/max
            metrics["tick_1m_min"] = float(m.group(5))
            metrics["tick_1m_med"] = float(m.group(6))
            metrics["tick_1m_p95"] = float(m.group(7))
            metrics["tick_1m_max"] = float(m.group(8))  # 关键指标

    def _parse_cpu(self, raw: str, metrics: dict):
        m = self.CPU_SYS_PATTERN.search(raw)
        if m:
            metrics["cpu_sys_10s"] = float(m.group(1))
            metrics["cpu_sys_1m"] = float(m.group(2))
            metrics["cpu_sys_15m"] = float(m.group(3))

        m = self.CPU_PROC_PATTERN.search(raw)
        if m:
            metrics["cpu_proc_10s"] = float(m.group(1))
            metrics["cpu_proc_1m"] = float(m.group(2))
            metrics["cpu_proc_15m"] = float(m.group(3))

    def _parse_memory(self, raw: str, metrics: dict):
        m = self.MEM_SECTION_PATTERN.search(raw)
        if m:
            used = float(m.group(1))
            used_unit = m.group(2)
            total = float(m.group(3))
            total_unit = m.group(4)
            pct = float(m.group(5))

            # 统一转 MB
            metrics["mem_used_mb"] = int(used * 1024 if used_unit == "GB" else used)
            metrics["mem_total_mb"] = int(total * 1024 if total_unit == "GB" else total)
            metrics["mem_percent"] = pct

    def _parse_disk(self, raw: str, metrics: dict):
        m = self.DISK_SECTION_PATTERN.search(raw)
        if m:
            used = float(m.group(1))
            used_unit = m.group(2)
            total = float(m.group(3))
            total_unit = m.group(4)
            pct = float(m.group(5))

            # 统一转 GB
            unit_factor = {"TB": 1024, "GB": 1, "MB": 0.001}
            metrics["disk_used_gb"] = used * unit_factor[used_unit]
            metrics["disk_total_gb"] = total * unit_factor[total_unit]
            metrics["disk_percent"] = pct


# ============================================================
# Spark Profile 采集器
# ============================================================

class SparkProfileCollector:
    """启动定时 Spark Profile，并把 viewer 数据拉回给分析后端。"""

    VIEWER_URL_PATTERN = re.compile(
        r"https?://spark\.lucko\.me/[A-Za-z0-9_-]+"
    )

    def __init__(self, log_file: str, duration: int = 60,
                 fetch_full: bool = True, max_size_mb: int = 50,
                 console: ConsoleCommander = None, mcsm_client=None):
        self.log_file = Path(log_file) if log_file else None
        self.duration = max(10, int(duration))
        self.fetch_full = fetch_full
        self.max_size_bytes = max(1, int(max_size_mb)) * 1024 * 1024
        self.console = console
        self.mcsm_client = mcsm_client

    def collect(self) -> dict:
        """采集一个 Profile；失败返回空字典，不影响其它采集任务。"""
        if not self.mcsm_client:
            if not self.log_file or not self.log_file.exists():
                logger.error(f"Profile 采集失败，日志文件不存在: {self.log_file}")
                return {}
            try:
                start_pos = self.log_file.stat().st_size
            except OSError:
                start_pos = 0
        else:
            start_pos = 0

        command = f"spark profiler start --timeout {self.duration}"
        sent = self.console.send(command) if self.console else False

        if not sent:
            logger.error("Profile 采集失败：异步 Spark 命令必须通过 MC 控制台发送")
            return {}

        logger.info(f"Spark Profile 已启动，将运行 {self.duration} 秒")
        if self.mcsm_client:
            viewer_url = self._wait_for_viewer_url_mcsm()
        else:
            viewer_url = self._wait_for_viewer_url(start_pos)
        if not viewer_url:
            logger.error("Spark Profile 已结束，但未在日志中找到 viewer URL")
            return {}

        profile = {
            "timestamp": datetime.now().isoformat(),
            "source": "spark_profiler",
            "format": "spark_raw_json",
            "duration_seconds": self.duration,
            "viewer_url": viewer_url,
        }

        # 元数据体积小，始终尝试采集；完整调用树可由配置关闭或受大小上限保护。
        metadata = self._fetch_json(f"{viewer_url}?raw=1", 2 * 1024 * 1024)
        if metadata is not None:
            profile["metadata"] = metadata

        if self.fetch_full:
            full_data = self._fetch_json(
                f"{viewer_url}?raw=1&full=true", self.max_size_bytes
            )
            if full_data is not None:
                profile["profile_data"] = full_data
                logger.info("Spark Profile 完整调用树拉取成功")
            else:
                profile["full_data_available"] = False

        return profile

    def _wait_for_viewer_url(self, start_pos: int) -> str:
        """轮询 Profile 启动后的新日志，等待 spark 上传完成链接。"""
        read_pos = start_pos
        deadline = time.monotonic() + self.duration + 45
        while time.monotonic() < deadline:
            time.sleep(1)
            try:
                current_size = self.log_file.stat().st_size
                if current_size < read_pos:  # 日志轮转
                    read_pos = 0
                with open(self.log_file, "r", encoding="utf-8", errors="replace") as f:
                    f.seek(read_pos)
                    chunk = f.read()
                    read_pos = f.tell()
            except OSError as e:
                logger.warning(f"等待 Spark Profile 日志失败: {e}")
                continue

            # 去除 MC 颜色代码后再提取，避免 URL 中间混入格式字符。
            chunk = re.sub(r"\u00a7[0-9a-fk-or]", "", chunk, flags=re.IGNORECASE)
            match = self.VIEWER_URL_PATTERN.search(chunk)
            if match:
                url = match.group(0)
                logger.info(f"Spark Profile 上传完成: {url}")
                return url
        return ""

    def _wait_for_viewer_url_mcsm(self) -> str:
        """MCSManager 模式：轮询 outputlog API 等待 Profile viewer URL"""
        deadline = time.monotonic() + self.duration + 45
        while time.monotonic() < deadline:
            time.sleep(1)
            raw = self.mcsm_client.get_output(size_kb=128)
            if not raw:
                continue
            cleaned = re.sub(r"\u00a7[0-9a-fk-or]", "", raw, flags=re.IGNORECASE)
            match = self.VIEWER_URL_PATTERN.search(cleaned)
            if match:
                url = match.group(0)
                logger.info(f"Spark Profile 上传完成: {url}")
                return url
        return ""

    def _fetch_json(self, url: str, max_bytes: int) -> Optional[dict]:
        """流式下载 JSON，并在解析前执行严格大小限制。"""
        try:
            with requests.get(url, stream=True, timeout=(10, 120)) as resp:
                resp.raise_for_status()
                content_length = int(resp.headers.get("Content-Length", "0") or 0)
                if content_length > max_bytes:
                    logger.warning(
                        f"Spark Profile 数据过大 ({content_length} bytes)，仅保留 viewer URL"
                    )
                    return None

                body = bytearray()
                for chunk in resp.iter_content(chunk_size=64 * 1024):
                    body.extend(chunk)
                    if len(body) > max_bytes:
                        logger.warning(
                            f"Spark Profile 数据超过 {max_bytes} bytes 上限，停止下载"
                        )
                        return None
                return json.loads(body.decode("utf-8"))
        except (requests.RequestException, UnicodeDecodeError, json.JSONDecodeError,
                ValueError) as e:
            logger.warning(f"拉取 Spark Profile JSON 失败: {e}")
            return None


# ============================================================
# 数据缓冲区
# ============================================================
# 设计决策：内存缓冲 + 批量上传
#   - 不写本地文件（减少磁盘 I/O，MC 服务器磁盘可能很忙）
#   - 上传失败时数据保留在缓冲区，下次重试
#   - 缓冲区有上限，防止网络长时间故障导致内存爆炸
#   - 超过上限时丢弃最旧的数据（宁可丢旧数据也不能拖垮服务器）

class DataBuffer:
    """数据缓冲区 - 在内存中暂存待上传的数据

    使用方式：
        buffer = DataBuffer(max_size=10000)
        buffer.add_chat({"player": "Steve", "message": "hello"})
        buffer.add_metric({"tps_1m": 19.68})
        payload = buffer.flush()  # 取出所有数据，清空缓冲区
    """

    def __init__(self, max_size: int = 10000):
        self.max_size = max_size
        self.max_profiles = 3  # Profile 可能很大，避免断网时撑爆内存
        self.chat_messages: list = []
        self.events: list = []
        self.metrics: list = []
        self.profiles: list = []
        self.errors: list = []

    def add_chat(self, msg: dict):
        self._add(self.chat_messages, msg)

    def add_event(self, event: dict):
        self._add(self.events, event)

    def add_metric(self, metric: dict):
        self._add(self.metrics, metric)

    def add_profile(self, profile: dict):
        self._add(self.profiles, profile)

    def add_error(self, error: dict):
        self._add(self.errors, error)

    def _add(self, target: list, item: dict):
        target.append(item)
        if target is self.profiles and len(target) > self.max_profiles:
            del target[:-self.max_profiles]
            return
        # 超过上限时丢弃最旧的数据
        # 注意：只对 chat/events/errors/profiles 做截断，metrics 不截断
        # （指标数据量小且重要，不该丢）
        if len(target) > self.max_size and target is not self.metrics:
            del target[:len(target) - self.max_size]

    def flush(self) -> dict:
        """取出所有缓冲数据并清空缓冲区"""
        payload = {
            "chat_messages": self.chat_messages,
            "events": self.events,
            "metrics": self.metrics,
            "profiles": self.profiles,
            "errors": self.errors,
        }
        self.chat_messages = []
        self.events = []
        self.metrics = []
        self.profiles = []
        self.errors = []
        return payload

    def restore(self, payload: dict):
        """把上传失败的数据放回队首，同时保留上传期间新采集的数据。"""
        for name in ("chat_messages", "events", "metrics", "profiles", "errors"):
            failed_items = payload.get(name, [])
            current_items = getattr(self, name)
            merged = failed_items + current_items
            if name == "profiles" and len(merged) > self.max_profiles:
                merged = merged[-self.max_profiles:]
            elif name != "metrics" and len(merged) > self.max_size:
                merged = merged[-self.max_size:]
            setattr(self, name, merged)

    def total_items(self) -> int:
        return (
            len(self.chat_messages) + len(self.events) + len(self.metrics)
            + len(self.profiles) + len(self.errors)
        )


# ============================================================
# SaaS 上传器
# ============================================================
# 设计决策：HTTPS POST + JSON + 重试
#   - 用 requests 库（最简单的 HTTP 客户端）
#   - 数据格式 JSON（可读性好，调试方便）
#   - 上传失败重试 3 次，间隔递增（1s, 2s, 4s）
#   - 重试全失败则数据留在缓冲区，下次上传时一起发
#   - 超时 30 秒（网络差时不能一直卡着）

class SaaSUploader:
    """SaaS 数据上传器

    使用方式：
        uploader = SaaSUploader("https://saas.com", "server_id", "api_key")
        success = uploader.upload(payload)
    """

    def __init__(self, saas_url: str, server_id: str, api_key: str,
                 admin_players: list = None):
        self.upload_url = f"{saas_url.rstrip('/')}/api/v1/ingest"
        self.server_id = server_id
        self.api_key = api_key
        self.admin_players = admin_players or []

    def upload(self, payload: dict) -> bool:
        """上传数据到 SaaS。成功返回 True，失败返回 False。"""
        # 包装成 API 请求格式
        body = {
            "server_id": self.server_id,
            "timestamp": datetime.now().isoformat(),
            "data": payload,
        }
        # 附带管理员列表（SaaS 端用于区分管理员与玩家）
        if self.admin_players:
            body["admin_players"] = self.admin_players

        # 重试 3 次
        for attempt in range(3):
            try:
                resp = requests.post(
                    self.upload_url,
                    json=body,
                    timeout=30,
                    headers={
                        "Content-Type": "application/json",
                        "X-API-Key": self.api_key,  # 推荐：Header 传输
                    },
                )
                if resp.status_code == 200:
                    item_count = (
                        len(payload.get("chat_messages", []))
                        + len(payload.get("events", []))
                        + len(payload.get("metrics", []))
                        + len(payload.get("profiles", []))
                        + len(payload.get("errors", []))
                    )
                    logger.info(
                        f"上传成功: {item_count} 条数据 "
                        f"(聊天{len(payload.get('chat_messages', []))} "
                        f"事件{len(payload.get('events', []))} "
                        f"指标{len(payload.get('metrics', []))} "
                        f"Profile{len(payload.get('profiles', []))} "
                        f"错误{len(payload.get('errors', []))})"
                    )
                    return True
                else:
                    logger.warning(
                        f"上传失败 (HTTP {resp.status_code}): {resp.text[:200]}"
                    )
            except Exception as e:
                logger.warning(f"上传异常 (尝试 {attempt + 1}/3): {e}")

            if attempt < 2:
                time.sleep(2 ** attempt)  # 1s, 2s

        logger.error("上传失败，数据保留在缓冲区等待下次重试")
        return False


# ============================================================
# Agent 主程序
# ============================================================
# 设计决策：asyncio 事件循环 + 四个并发任务
#   - 日志采集: 每 2 秒读一次新日志行
#   - RCON 采集: 每 5 分钟跑一次 spark health
#   - Profile: 每 30 分钟采集一次完整调用树
#   - 数据上传: 每 5 分钟把缓冲区数据上传一次
#
# 为什么用 asyncio 而不是多线程：
#   - 四个任务都是 I/O 密集（读文件、TCP、HTTP），asyncio 更合适
#   - 单线程避免 GIL 问题，也更轻量
#   - 日志采集和上传之间不需要复杂同步，通过共享的 DataBuffer 通信
#
# 为什么不用 asyncio 原生的 RCON/HTTP：
#   - RCON 用同步 socket（简单可靠，且每 5 分钟才调一次）
#   - HTTP 用 requests（同步库，但在 asyncio 里用 run_in_executor 包一层）
#   - MVP 阶段不追求极致性能，简单可靠优先

class Agent:
    """Agent 主程序

    使用方式：
        agent = Agent(config)
        agent.run()  # 阻塞运行，直到收到 SIGTERM/SIGINT
    """

    def __init__(self, config: AgentConfig):
        self.config = config
        self.buffer = DataBuffer(max_size=config.max_buffer_size)
        self.parser = LogParser()

        # MCSManager 模式：配了 url + apikey 就启用
        self.mcsm_client: Optional[MCSManagerClient] = None
        if config.mcsm_url and config.mcsm_apikey:
            self.mcsm_client = MCSManagerClient(
                url=config.mcsm_url,
                apikey=config.mcsm_apikey,
                daemon_id=config.mcsm_daemon_id,
                instance_uuid=config.mcsm_instance_uuid,
            )
            logger.info(f"MCSManager 模式已启用: {config.mcsm_url}")

        # 日志采集器：MCSManager 模式走 API，否则走本地文件
        if self.mcsm_client:
            self.tailer = LogTailer("", mcsm_client=self.mcsm_client)
        else:
            self.tailer = LogTailer(config.log_file)

        self.rcon: Optional[RCONClient] = None
        self.spark: Optional[SparkCollector] = None
        self.profiler: Optional[SparkProfileCollector] = None
        self.console: Optional[ConsoleCommander] = None
        self.spark_command_lock = threading.Lock()
        self.uploader = SaaSUploader(
            config.saas_url, config.server_id, config.api_key,
            admin_players=config.admin_players,
        )
        self.running = True
        # 停止信号：用 Event 让所有 sleep 可被立即唤醒
        # 必须在事件循环线程里创建，所以 __init__ 里先置 None
        self._stop_event: Optional[asyncio.Event] = None

    async def _sleep(self, seconds: float) -> bool:
        """可中断的 sleep。收到停止信号时立即返回 True，否则超时返回 False。"""
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=seconds)
            return True  # 被停止信号唤醒
        except asyncio.TimeoutError:
            return False  # 正常超时

    async def _init_mcsm_mode(self):
        """MCSManager 模式初始化

        1. 测试面板连通性
        2. 自动发现或验证实例（daemon_id + instance_uuid）
        3. 拉取实例详情，自动提取 RCON 配置
        4. 创建 MCSManager ConsoleCommander（命令走 API）

        自动发现策略：
          - daemon_id 和 instance_uuid 都填了 → 直接用
          - 缺一个或都没填 → 调用 auto_select_instance 自动发现
          - 自动发现失败（多个候选）→ 打印列表，Agent 继续运行但功能受限
        """
        loop = asyncio.get_running_loop()

        # 1. 测试连通性
        connected = await loop.run_in_executor(None, self.mcsm_client.test_connection)
        if not connected:
            logger.error(
                "MCSManager 面板连接失败，请检查 mcsm_url / mcsm_apikey。"
                "Agent 将继续运行，但命令发送和日志采集会失败"
            )
        else:
            logger.info("MCSManager 面板连接成功")

        # 2. 自动发现或验证实例
        need_discover = (
            not self.config.mcsm_daemon_id
            or not self.config.mcsm_instance_uuid
        )
        if need_discover:
            logger.info("MCSManager daemon_id/instance_uuid 未配置，开始自动发现...")
            selected = await loop.run_in_executor(
                None, self.mcsm_client.auto_select_instance
            )
            if selected:
                self.config.mcsm_daemon_id = selected["daemon_id"]
                self.config.mcsm_instance_uuid = selected["instance_uuid"]
                # 更新 client 的 daemon_id / instance_uuid
                self.mcsm_client.daemon_id = selected["daemon_id"]
                self.mcsm_client.instance_uuid = selected["instance_uuid"]
                logger.info(
                    f"MCSManager 实例已确定: {selected['instance_name']} "
                    f"(类型={selected['process_type'] or '通用'}, "
                    f"端口={selected['ping_port'] or '-'})"
                )
            else:
                logger.error(
                    "MCSManager 无法自动确定目标实例，请在 config.yml 中显式填写 "
                    "mcsm_daemon_id 和 mcsm_instance_uuid"
                )

        # 3. 自动探测 RCON 配置
        if self.config.mcsm_auto_rcon and self.mcsm_client.instance_uuid:
            try:
                detail = await loop.run_in_executor(
                    None, self.mcsm_client.get_instance_detail
                )
                rcon_cfg = MCSManagerClient.extract_rcon_config(detail)
                if rcon_cfg["enabled"] and rcon_cfg["password"]:
                    self.config.rcon_host = rcon_cfg["host"]
                    self.config.rcon_port = rcon_cfg["port"]
                    self.config.rcon_password = rcon_cfg["password"]
                    logger.info(
                        f"MCSManager 自动探测 RCON: "
                        f"{rcon_cfg['host']}:{rcon_cfg['port']}"
                    )
                else:
                    logger.warning(
                        "MCSManager 实例未启用 RCON（enableRcon=false），"
                        "spark health 采集将依赖控制台+outputlog 路径"
                    )

                # 打印实例状态
                info = MCSManagerClient.extract_instance_info(detail)
                status_map = {-1: "忙碌", 0: "停止", 1: "停止中", 2: "启动中", 3: "运行中"}
                logger.info(
                    f"MCSManager 实例状态: {status_map.get(info['status'], '未知')}, "
                    f"玩家: {info['players']}/{info['max_players']}, "
                    f"版本: {info['version']}"
                )
                if info["status"] != 3:
                    logger.warning(
                        "MCSManager 实例当前未运行，Agent 将等待实例启动后自动恢复采集"
                    )
            except Exception as e:
                logger.error(f"MCSManager 获取实例详情失败: {e}")

        # 4. 创建 ConsoleCommander（MCSManager 模式）
        self.console = ConsoleCommander(mcsm_client=self.mcsm_client)
        if self.console.is_available():
            logger.info("MCSManager 控制台命令发送器就绪（通过面板 API）")
        else:
            logger.warning("MCSManager 控制台命令发送器不可用")

    async def _init_direct_mode(self):
        """直连模式初始化（原有逻辑：PID + Docker + /proc/fd / Win32 控制台注入）"""
        # Windows 下可传入自定义 JAR 匹配模式
        jar_pats = self.config.win_jar_patterns if sys.platform == "win32" else None
        console_pid = self.config.console_pid or ConsoleCommander._find_mc_pid(jar_pats)
        self.console = ConsoleCommander(
            pid=console_pid,
            docker_container=self.config.docker_container,
            rcon_port=self.config.rcon_port,
            win_console_inject=self.config.win_console_inject,
        )
        if self.console.is_available():
            logger.info(f"控制台命令发送器就绪 (PID={self.console.pid})")
        else:
            if sys.platform == "win32":
                logger.warning(
                    "MC 控制台命令发送器不可用。可能原因："
                    "1) MC 以 Windows 服务运行（Session 0 无控制台）；"
                    "2) MC 用 javaw 启动而非 java；"
                    "3) Agent 与 MC 不在同一用户会话。"
                    "将降级为 RCON 采集（仅 TPS 指标）"
                )
            else:
                logger.warning(
                    "MC 控制台命令发送器不可用；Docker 部署请启用 "
                    "CREATE_CONSOLE_IN_PIPE=true，或 stdin_open + tty"
                )

    async def run(self):
        """启动 Agent，运行直到收到停止信号"""
        logger.info("=" * 50)
        logger.info("MC Server Analyzer Agent 启动")
        if self.mcsm_client:
            logger.info(f"MCSManager: {self.config.mcsm_url}")
            logger.info(f"  Daemon: {self.config.mcsm_daemon_id}")
            logger.info(f"  Instance: {self.config.mcsm_instance_uuid}")
        else:
            logger.info(f"日志文件: {self.config.log_file}")
        logger.info(f"RCON: {self.config.rcon_host}:{self.config.rcon_port}")
        logger.info(f"SaaS: {self.config.saas_url}")
        logger.info(f"Server ID: {self.config.server_id}")
        logger.info("=" * 50)

        if self.mcsm_client:
            # === MCSManager 模式 ===
            await self._init_mcsm_mode()
        else:
            # === 直连模式（原有逻辑）===
            await self._init_direct_mode()

        # Health 不依赖 RCON 初始化成功；控制台可用时应立即具备采集能力。
        self.spark = SparkCollector(
            rcon=None,
            log_file=self.config.log_file,
            console=self.console,
            mcsm_client=self.mcsm_client,
        )
        self.profiler = SparkProfileCollector(
            log_file=self.config.log_file,
            duration=self.config.profile_duration,
            fetch_full=self.config.profile_fetch_full,
            max_size_mb=self.config.profile_max_size_mb,
            console=self.console,
            mcsm_client=self.mcsm_client,
        )

        # 注册信号处理（优雅退出）
        # 注意：loop.add_signal_handler 在 Windows 不支持 SIGINT，
        # 所以用 signal.signal 兜底，跨平台都能触发。
        self._stop_event = asyncio.Event()
        loop = asyncio.get_event_loop()
        try:
            for sig in (signal.SIGTERM, signal.SIGINT):
                loop.add_signal_handler(sig, self._signal_handler)
        except (NotImplementedError, RuntimeError):
            # Windows: add_signal_handler 不支持，用 signal.signal 兜底
            for sig in (signal.SIGTERM, signal.SIGINT):
                signal.signal(sig, self._signal_handler_sync)

        # 启动四个并发任务
        await asyncio.gather(
            self._log_collection_loop(),
            self._rcon_collection_loop(),
            self._profile_collection_loop(),
            self._upload_loop(),
        )

    def _signal_handler(self):
        """收到 SIGTERM/SIGINT 时优雅停止（Unix）"""
        self._trigger_stop()

    def _signal_handler_sync(self, signum, frame):
        """收到 SIGTERM/SIGINT 时优雅停止（Windows 兜底）"""
        self._trigger_stop()

    def _trigger_stop(self):
        """统一的停止逻辑：设标志 + 唤醒所有 sleep"""
        if not self.running:
            return
        logger.info("收到停止信号，正在退出...")
        self.running = False
        if self.rcon:
            try:
                self.rcon.disconnect()
            except Exception:
                pass
        if self._stop_event is not None:
            # 在信号处理里调用 loop.call_soon_threadsafe，
            # 因为 Event.set() 不是线程安全的
            try:
                loop = asyncio.get_event_loop()
                loop.call_soon_threadsafe(self._stop_event.set)
            except RuntimeError:
                # 循环已关闭（Ctrl+C 多次按）
                self._stop_event.set()

    # --- Task 1: 日志采集 ---

    async def _log_collection_loop(self):
        """日志采集循环：每 N 秒读取新日志行，解析后放入缓冲区"""
        logger.info("日志采集任务启动")
        while self.running:
            try:
                lines = self.tailer.get_new_lines()
                for line in lines:
                    parsed = self.parser.parse(line)
                    if parsed is None:
                        continue

                    msg_type = parsed["type"]
                    if msg_type == "chat":
                        logger.debug(
                            f"采集到聊天: [{parsed['player']}] {parsed['message']}"
                        )
                        self.buffer.add_chat(parsed)
                    elif msg_type in ("join", "leave", "death"):
                        logger.debug(
                            f"采集到事件: {msg_type} [{parsed.get('player', '?')}]"
                        )
                        self.buffer.add_event(parsed)
                    elif msg_type in ("error", "warning"):
                        self.buffer.add_error(parsed)

            except Exception as e:
                logger.error(f"日志采集异常: {e}")

            if await self._sleep(self.config.log_poll_interval):
                break  # 收到停止信号

    # --- Task 2: RCON 采集 ---

    async def _rcon_collection_loop(self):
        """指标采集循环：每 N 分钟跑一次 spark health，解析后放入缓冲区

        RCON 重连策略：
          - 正常采集：每 rcon_interval（5分钟）一次
          - RCON 断开时：每 30 秒重试一次，直到连上
          - 这样 MC 服务器重启后能快速恢复，不用等 5 分钟
        """
        logger.info("指标采集任务启动")

        loop = asyncio.get_running_loop()
        # RCON 是降级路径，连接失败不能禁用控制台 Health 采集。
        await loop.run_in_executor(None, self._ensure_rcon)

        rcon_retry_interval = 30  # RCON 断开时的重试间隔（秒）

        while self.running:
            try:
                if self.rcon is None:
                    logger.info(f"RCON 未连接，{rcon_retry_interval} 秒后重试...")
                    if await self._sleep(rcon_retry_interval):
                        break  # 收到停止信号
                    await loop.run_in_executor(None, self._ensure_rcon)
                    if self.rcon is None:
                        continue  # 重连失败，等下一轮重试
                    # 刚重连成功，立即采集一次
                if self.spark:
                    metrics = await loop.run_in_executor(
                        None, self._collect_health_locked
                    )
                    if metrics:
                        self.buffer.add_metric(metrics)

            except Exception as e:
                logger.error(f"指标采集异常: {e}")
                # 出错后重置连接，下次循环用短间隔重试
                self.rcon = None
                if self.spark:
                    self.spark.rcon = None

            if await self._sleep(self.config.rcon_interval):
                break

    def _ensure_rcon(self):
        """确保 RCON 连接可用，不可用则尝试连接"""
        if self.rcon is not None:
            return
        try:
            self.rcon = RCONClient(
                self.config.rcon_host,
                self.config.rcon_port,
                self.config.rcon_password,
            )
            self.rcon.connect()
            if self.spark:
                self.spark.rcon = self.rcon
        except Exception as e:
            logger.error(f"RCON 连接失败: {e}")
            self.rcon = None
            if self.spark:
                self.spark.rcon = None

    def _collect_health_locked(self) -> dict:
        """串行执行 Spark 命令，避免 Health 与 Profile 的日志 URL 串线。"""
        with self.spark_command_lock:
            return self.spark.collect() if self.spark else {}

    def _collect_profile_locked(self) -> dict:
        with self.spark_command_lock:
            return self.profiler.collect() if self.profiler else {}

    # --- Task 3: Spark Profile 采集 ---

    async def _profile_collection_loop(self):
        """定期采集完整 Spark Profile，供性能分析工具使用。"""
        logger.info("Spark Profile 采集任务启动")
        # 与启动时的 health 采集错开，避免同时占用控制台/RCON。
        await asyncio.sleep(5)

        while self.running:
            try:
                if self.profiler:
                    loop = asyncio.get_running_loop()
                    profile = await loop.run_in_executor(
                        None, self._collect_profile_locked
                    )
                    if profile:
                        self.buffer.add_profile(profile)
            except Exception as e:
                logger.error(f"Spark Profile 采集异常: {e}")

            if await self._sleep(self.config.profile_interval):
                break

    # --- Task 4: 数据上传 ---

    async def _upload_loop(self):
        """数据上传循环：每 N 分钟把缓冲区数据上传到 SaaS"""
        logger.info("数据上传任务启动")

        # 首次上传延迟 1 分钟（让日志和 RCON 先采集一些数据）
        if await self._sleep(60):
            return

        while self.running:
            try:
                if self.buffer.total_items() == 0:
                    logger.debug("缓冲区为空，跳过上传")
                else:
                    # run_in_executor 让同步的 requests 在线程池里跑，不阻塞事件循环
                    loop = asyncio.get_event_loop()
                    payload = self.buffer.flush()
                    success = await loop.run_in_executor(
                        None, self.uploader.upload, payload
                    )
                    if not success:
                        # 上传失败，把旧数据放回队首，不覆盖上传期间新采集的数据。
                        self.buffer.restore(payload)

            except Exception as e:
                logger.error(f"上传异常: {e}")

            if await self._sleep(self.config.upload_interval):
                break


# ============================================================
# 入口
# ============================================================

def main():
    parser = argparse.ArgumentParser(description="MC Server Analyzer Agent")
    parser.add_argument(
        "--config", "-c",
        default="config.yml",
        help="配置文件路径 (默认: config.yml)",
    )
    parser.add_argument(
        "--debug",
        action="store_true",
        help="启用 DEBUG 级别日志",
    )
    args = parser.parse_args()

    if args.debug:
        logging.getLogger().setLevel(logging.DEBUG)

    # 加载配置
    try:
        config = AgentConfig.from_yaml(args.config)
    except FileNotFoundError:
        logger.error(f"配置文件不存在: {args.config}")
        return
    except Exception as e:
        logger.error(f"配置文件解析失败: {e}")
        return

    # 启动 Agent
    agent = Agent(config)
    try:
        asyncio.run(agent.run())
    except KeyboardInterrupt:
        logger.info("Agent 已停止")


if __name__ == "__main__":
    main()

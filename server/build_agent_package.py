#!/usr/bin/env python3
"""Agent 自动打包器

用途：填入 server_id、api_key、SaaS 地址，自动生成 config.yml 并把
     Agent 全套文件打包成 zip，发给服主解压即用。

用法：
  python build_agent_package.py --saas-url http://8.153.101.162:8000 \\
      --server-id e4b5a4d2-5c6 --api-key afdaf53d0df3...

  # 指定输出路径
  python build_agent_package.py ... --output /tmp/agent_某服.zip

输出：
  当前目录下生成 agent_<server_id>.zip，包含：
    - mc_agent.py        （Agent 主程序）
    - requirements.txt   （Python 依赖）
    - config.yml         （已填好 SaaS 三项，RCON/日志留空给服主填）
    - 部署说明.txt        （一键操作指引）
"""

import argparse
import os
import sys
import zipfile
from pathlib import Path


# 生成的 config.yml 模板
# 设计原则：
#   - SaaS 三项（saas_url/server_id/api_key）已填好，服主不用动
#   - RCON 留空，服主按自己服务器填（不填则 Agent 降级到控制台 stdin）
#   - 日志路径用默认值，大多数 Paper/Spigot 服务器不用改
#   - 采集频率用默认值，高级用户可调
CONFIG_TEMPLATE = """# Agent 配置文件
# 部署到 MC 服务器上，改完这个文件就能用
#
# ===== 你只需要改下面 RCON 那几行，其他保持默认即可 =====

# === RCON 配置 ===
# 在 MC 服务器的 server.properties 里设置：
#   enable-rcon=true
#   rcon.port=25575
#   rcon.password=你的密码
# 然后把下面三项填上。如果不想配 RCON，留空也能用（降级为控制台 stdin 采集）。
rcon_host: ""                               # MC 服务器 IP，本机就填 127.0.0.1
rcon_port: 25575
rcon_password: ""                           # server.properties 里的 rcon.password

# === 日志文件路径 ===
# Paper/Spigot 默认就是 logs/latest.log，一般不用改
# Pterodactyl Panel 可能是 /home/container/logs/latest.log
log_file: "logs/latest.log"

# === SaaS 后端配置（已为你填好，不用改）===
saas_url: "{saas_url}"
server_id: "{server_id}"
api_key: "{api_key}"

# === 采集频率（秒，一般不用改）===
log_poll_interval: 2        # 日志轮询间隔
rcon_interval: 300          # RCON 采集间隔（5分钟）
upload_interval: 300        # 数据上传间隔（5分钟）

# === 缓冲区上限 ===
max_buffer_size: 10000
"""


# 部署说明，放进 zip 里给服主看
DEPLOY_README = """MC Server Analyzer Agent 部署说明
================================

1. 安装 Python 3.8+（如果没有）
   Ubuntu/Debian: sudo apt install python3 python3-pip
   CentOS: sudo yum install python3

2. 安装依赖
   pip3 install pyyaml requests websockets

3. 编辑 config.yml
   只需要填 RCON 三项（rcon_host / rcon_port / rcon_password）
   SaaS 地址和密钥已经帮你填好了，不要改

   如何获取 RCON 信息：
   在 MC 服务器的 server.properties 里设置：
     enable-rcon=true
     rcon.port=25575
     rcon.password=你自定义的密码
   然后把这三个值填到 config.yml

4. 启动 Agent
   python3 mc_agent.py --config config.yml

5. 查看日报
   打开浏览器访问：
   {saas_url}/reports/{server_id}/latest?api_key={api_key}

6. 后台常驻运行（推荐用 systemd）
   sudo tee /etc/systemd/system/mc-agent.service > /dev/null <<EOF
   [Unit]
   Description=MC Server Analyzer Agent
   After=network.target

   [Service]
   Type=simple
   WorkingDirectory={agent_dir}
   ExecStart=/usr/bin/python3 mc_agent.py --config config.yml
   Restart=always
   RestartSec=10

   [Install]
   WantedBy=multi-user.target
   EOF
   sudo systemctl enable mc-agent
   sudo systemctl start mc-agent
   sudo systemctl status mc-agent   # 看是否运行中
   journalctl -u mc-agent -f        # 实时看日志

常见问题：
  - "RCON 连接失败" → 检查 server.properties 里 enable-rcon=true
  - "上传失败" → 检查 config.yml 里 saas_url 是否正确
  - "Spark health 无响应" → 确认装了 Spark 插件，控制台手动跑 /spark health
"""


def build_package(saas_url: str, server_id: str, api_key: str,
                  agent_source_dir: str, output_path: str) -> str:
    """打包 Agent zip

    Args:
        saas_url: SaaS 后端地址
        server_id: 服务器 ID
        api_key: API Key（明文）
        agent_source_dir: agent 源码目录（含 mc_agent.py, requirements.txt）
        output_path: 输出 zip 路径

    Returns:
        实际生成的 zip 路径
    """
    agent_dir = Path(agent_source_dir)
    mc_agent_path = agent_dir / "mc_agent.py"
    requirements_path = agent_dir / "requirements.txt"

    if not mc_agent_path.exists():
        raise FileNotFoundError(f"找不到 mc_agent.py: {mc_agent_path}")
    if not requirements_path.exists():
        raise FileNotFoundError(f"找不到 requirements.txt: {requirements_path}")

    # 生成 config.yml
    config_content = CONFIG_TEMPLATE.format(
        saas_url=saas_url,
        server_id=server_id,
        api_key=api_key,
    )

    # 生成部署说明
    deploy_readme = DEPLOY_README.format(
        saas_url=saas_url,
        server_id=server_id,
        api_key=api_key,
        agent_dir="~/mc-agent",
    )

    # 打包 zip
    with zipfile.ZipFile(output_path, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.write(mc_agent_path, "mc_agent.py")
        zf.write(requirements_path, "requirements.txt")
        zf.writestr("config.yml", config_content)
        zf.writestr("部署说明.txt", deploy_readme)

    return output_path


def main():
    parser = argparse.ArgumentParser(
        description="Agent 自动打包器：生成填好配置的 Agent zip 包"
    )
    parser.add_argument(
        "--saas-url", required=True,
        help="SaaS 后端地址，如 http://8.153.101.162:8000",
    )
    parser.add_argument(
        "--server-id", required=True,
        help="服务器 ID（在 SaaS 注册时获得）",
    )
    parser.add_argument(
        "--api-key", required=True,
        help="API Key（注册时返回的明文 key）",
    )
    parser.add_argument(
        "--agent-dir", default=None,
        help="agent 源码目录（默认：脚本同目录下的 ../agent）",
    )
    parser.add_argument(
        "--output", "-o", default=None,
        help="输出 zip 路径（默认：当前目录下 agent_<server_id>.zip）",
    )
    args = parser.parse_args()

    # 默认 agent 源码目录：脚本所在目录的上级 agent/
    script_dir = Path(__file__).parent.resolve()
    agent_dir = args.agent_dir or str(script_dir.parent / "agent")

    # 默认输出路径
    output = args.output or f"agent_{args.server_id}.zip"
    if not output.endswith(".zip"):
        output += ".zip"

    try:
        result = build_package(
            saas_url=args.saas_url,
            server_id=args.server_id,
            api_key=args.api_key,
            agent_source_dir=agent_dir,
            output_path=output,
        )
        size_kb = os.path.getsize(result) / 1024
        print(f"打包成功: {result} ({size_kb:.1f} KB)")
        print()
        print("包内文件:")
        with zipfile.ZipFile(result, "r") as zf:
            for name in zf.namelist():
                print(f"  - {name}")
        print()
        print("发给服主后，解压 → 改 config.yml 的 RCON 三项 → 启动")
    except Exception as e:
        print(f"打包失败: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()

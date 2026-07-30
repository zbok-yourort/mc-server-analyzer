#!/usr/bin/env python3
"""
MC Server Analyzer Agent - 一键打包脚本
======================================
在 Windows 上运行，同时生成 Windows exe 和 Linux ELF 二进制。

用法：
    python build.py                  # 打包两个平台（默认）
    python build.py --platform win   # 仅 Windows
    python build.py --platform linux # 仅 Linux（通过 WSL）
    python build.py --clean          # 打包前清理 dist 和缓存

前提：
    - Windows: 已安装 PyInstaller（pip install pyinstaller）
    - Linux:   WSL 已安装 Python3 + PyInstaller（脚本会自动检查）

输出：
    dist/mc-agent.exe   (Windows)
    dist/mc-agent       (Linux ELF)
"""

import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path

# 脚本所在目录（agent/）
AGENT_DIR = Path(__file__).resolve().parent
PROJECT_DIR = AGENT_DIR.parent
DIST_DIR = PROJECT_DIR / "dist"
ENTRY = AGENT_DIR / "mc_agent.py"

# 需要显式声明的隐藏导入（PyInstaller 可能漏掉的）
HIDDEN_IMPORTS = ["yaml", "requests"]


def clean(dirs: list):
    """清理指定目录"""
    for d in dirs:
        if d.exists():
            shutil.rmtree(d, ignore_errors=True)
            print(f"  已清理: {d}")


def build_windows() -> bool:
    """在 Windows 上用 PyInstaller 打包 exe"""
    print("\n[Windows] 开始打包 mc-agent.exe ...")
    workpath = PROJECT_DIR / "build_win"
    specpath = PROJECT_DIR / "build_win"

    cmd = [
        sys.executable, "-m", "PyInstaller",
        "--onefile",
        "--name", "mc-agent",
        "--noconfirm",
        "--clean",
        "--distpath", str(DIST_DIR),
        "--workpath", str(workpath),
        "--specpath", str(specpath),
    ]
    for mod in HIDDEN_IMPORTS:
        cmd += ["--hidden-import", mod]
    cmd.append(str(ENTRY))

    try:
        result = subprocess.run(cmd, check=True, cwd=str(AGENT_DIR))
    except subprocess.CalledProcessError as e:
        print(f"[Windows] 打包失败: {e}")
        return False

    exe = DIST_DIR / "mc-agent.exe"
    if exe.exists():
        size_mb = exe.stat().st_size / (1024 * 1024)
        print(f"[Windows] 打包成功: {exe} ({size_mb:.1f} MB)")
        return True
    print("[Windows] 打包失败: exe 未生成")
    return False


def build_linux() -> bool:
    """通过 WSL 在 Linux 环境打包 ELF 二进制"""
    print("\n[Linux] 开始打包 mc-agent (通过 WSL) ...")

    # 检查 WSL 可用性
    check = subprocess.run(
        ["wsl", "--list", "--quiet"],
        capture_output=True, text=True
    )
    if check.returncode != 0 or not check.stdout.strip():
        print("[Linux] WSL 不可用，跳过 Linux 打包")
        return False

    workpath = PROJECT_DIR / "build_linux"
    specpath = PROJECT_DIR / "build_linux"

    # WSL 路径：/mnt/d/...
    def to_wsl(p: Path) -> str:
        """Windows 路径转 WSL 路径"""
        s = str(p)
        if len(s) >= 2 and s[1] == ":":
            drive = s[0].lower()
            rest = s[2:].replace("\\", "/")
            return f"/mnt/{drive}{rest}"
        return s

    wsl_entry = to_wsl(ENTRY)
    wsl_dist = to_wsl(DIST_DIR)
    wsl_work = to_wsl(workpath)
    wsl_spec = to_wsl(specpath)
    wsl_agent_dir = to_wsl(AGENT_DIR)

    # 构建 PyInstaller 命令
    hidden_args = " ".join(f"--hidden-import {m}" for m in HIDDEN_IMPORTS)
    pyinstaller_cmd = (
        f"python3 -m PyInstaller --onefile --name mc-agent --noconfirm --clean "
        f"--distpath {wsl_dist} --workpath {wsl_work} --specpath {wsl_spec} "
        f"{hidden_args} {wsl_entry}"
    )

    # 检查 WSL 中 PyInstaller 是否可用，不可用则自动安装
    wsl_script = f"""
        set -e
        # 确保 pip 可用
        python3 -c "import pip" 2>/dev/null || python3 -m ensurepip --user 2>/dev/null || true
        # 确保 PyInstaller 可用
        python3 -c "import PyInstaller" 2>/dev/null || python3 -m pip install --user pyinstaller pyyaml requests 2>&1
        # 确保依赖可用
        python3 -c "import yaml, requests" 2>/dev/null || python3 -m pip install --user pyyaml requests 2>&1
        # 执行打包
        cd {wsl_agent_dir}
        {pyinstaller_cmd}
    """

    try:
        result = subprocess.run(
            ["wsl", "bash", "-c", wsl_script],
            capture_output=False,
        )
    except Exception as e:
        print(f"[Linux] WSL 调用失败: {e}")
        return False

    if result.returncode != 0:
        print(f"[Linux] 打包失败 (exit code: {result.returncode})")
        return False

    binary = DIST_DIR / "mc-agent"
    if binary.exists():
        size_mb = binary.stat().st_size / (1024 * 1024)
        print(f"[Linux] 打包成功: {binary} ({size_mb:.1f} MB)")
        return True
    print("[Linux] 打包失败: 二进制未生成")
    return False


def main():
    parser = argparse.ArgumentParser(description="MC Agent 一键打包工具")
    parser.add_argument(
        "--platform", "-p",
        choices=["win", "linux", "both"],
        default="both",
        help="目标平台 (默认: both)",
    )
    parser.add_argument(
        "--clean",
        action="store_true",
        help="打包前清理 dist/ 和构建缓存",
    )
    parser.add_argument(
        "--keep-cache",
        action="store_true",
        help="保留构建中间文件（调试用）",
    )
    args = parser.parse_args()

    print(f"项目目录: {PROJECT_DIR}")
    print(f"入口文件: {ENTRY}")
    print(f"输出目录: {DIST_DIR}")

    if args.clean:
        print("\n清理旧产物...")
        clean([DIST_DIR, PROJECT_DIR / "build_win", PROJECT_DIR / "build_linux"])

    DIST_DIR.mkdir(parents=True, exist_ok=True)

    success = []
    if args.platform in ("win", "both"):
        if build_windows():
            success.append("Windows")

    if args.platform in ("linux", "both"):
        if build_linux():
            success.append("Linux")

    # 清理中间文件
    if not args.keep_cache:
        print("\n清理构建缓存...")
        clean([PROJECT_DIR / "build_win", PROJECT_DIR / "build_linux"])

    # 汇总
    print("\n" + "=" * 50)
    if success:
        print(f"打包完成: {', '.join(success)}")
        print(f"产物目录: {DIST_DIR}")
        for f in sorted(DIST_DIR.iterdir()):
            if f.is_file():
                size_mb = f.stat().st_size / (1024 * 1024)
                print(f"  {f.name:20s} {size_mb:6.1f} MB")
    else:
        print("打包失败，请检查上方日志")
        sys.exit(1)


if __name__ == "__main__":
    main()

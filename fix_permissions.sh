#!/bin/bash
# 修复 traces 目录的权限问题
# 用法: bash fix_permissions.sh

# 方法1: 如果有 sudo 权限
if command -v sudo &>/dev/null; then
    echo "尝试 sudo chmod ..."
    sudo chmod 644 traces/*.ndjson 2>/dev/null && echo "成功: 权限已修复" && exit 0
fi

# 方法2: 通过 Docker 容器修复
if command -v docker &>/dev/null; then
    echo "尝试通过 Docker 修复 ..."
    docker compose run --rm trace-llm-proxy chmod 644 /app/traces/*.ndjson 2>/dev/null && echo "成功: 权限已修复" && exit 0
fi

echo "无法自动修复权限，请手动运行:"
echo "  sudo chmod 644 traces/*.ndjson"
echo "  sudo chown \$USER:\$USER traces/*.ndjson"

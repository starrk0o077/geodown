#!/bin/bash
# macOS 双击启动器：GEO 数据集下载器
# 优先调用 Go 版二进制 geodown，缺失时回退到 Python 版 geo_downloader.py
cd "$(dirname "$0")" || exit 1

echo "=========================================="
echo "  GEO 数据集下载器 (macOS)"
echo "=========================================="
read -r -p "请输入 GSE 编号（如 GSE1009，直接回车退出）: " GSE
if [ -z "$GSE" ]; then
    exit 0
fi
read -r -p "并发连接数（回车=默认 8）: " CONN
CONN="${CONN:-8}"

if [ -x "./geodown" ]; then
    ./geodown "$GSE" -y -c "$CONN"
else
    python3 python/geo_downloader.py "$GSE" -y -c "$CONN" -o ./data
fi
echo
read -r -p "按回车键关闭窗口..." _
# GEO 数据集下载器 — macOS 版

> 现已提供 Go 重写版 `geodown`（`run.command` 默认调用它，缺失时自动回退本 Python 版），详见 [README_Go.md](README_Go.md)。原 Python 版脚本与备份已归档到 `../python/` 目录，下文为原说明，命令已按新路径更新。

## 修复了什么

原脚本 `geo_downloader.py.bak` 在 macOS 上无法运行，原因有两个：

1. **缺少 `requests` 依赖**：Mac 自带 Python 没有安装 `requests`，直接报 `ModuleNotFoundError`。
2. **TLS 证书验证失败**：python.org 版 Python 的 OpenSSL 默认不带 CA 根证书，即使装了 `requests`，访问 NCBI HTTPS 也会报 `SSL: CERTIFICATE_VERIFY_FAILED`。

现在已改为**纯 Python 3 标准库实现**（内置轻量 `requests` 兼容层），并自动从 macOS 系统钥匙串加载根证书，不需要 `pip install`，也不需要运行 `Install Certificates.command`。支持 macOS 自带 Python 3.9 及 python.org / Homebrew Python 3.12+。

## 使用方法

### 方式一：双击启动（推荐）
双击 `run.command`，按提示输入 GSE 编号和并发连接数即可。
若提示「无法打开，因为来自身份不明的开发者」，右键点击 →「打开」，或在终端执行：

```bash
chmod +x /Users/woo/Music/geodown/run.command
```

### 方式二：命令行

```bash
cd /Users/woo/Music/geodown

# 先列出文件清单（不下载）
python3 python/geo_downloader.py GSE1009 --list

# 下载整个数据集，8 条连接，跳过确认
python3 python/geo_downloader.py GSE1009 -y -c 8 -o ./data

# 只下载 matrix 和 suppl，保存到指定目录
python3 python/geo_downloader.py GSE62452 -o ~/geo -y --parts suppl,matrix -c 8

# 覆盖重下 / 关闭校验
python3 python/geo_downloader.py GSE1009 --force -o ./data
python3 python/geo_downloader.py GSE1009 --verify off -o ./data
```

下载结果默认保存在 `python/data/<GSE编号>/`；在项目根目录按上面方式加 `-o ./data` 则保存到根目录的 `data/<GSE编号>/`。中断后重跑会自动续传（`.part` 与 `.part.json` 保留）。

## 参数速查

| 参数 | 说明 |
|---|---|
| `-c, --connections` | 总连接数（默认 4，即 2 文件 × 2 段） |
| `-f, --files` | 同时下载的文件数（默认 2） |
| `-s, --segments` | 每个文件的分段数 |
| `--parts` | 子目录：`matrix,miniml,soft,suppl` 或 `all` |
| `--list` | 只列清单不下载 |
| `-y, --yes` | 跳过交互确认 |
| `--force` | 覆盖已存在文件 |
| `--verify` | `auto` / `deep` / `size` / `off` |
| `--backend` | `https`（默认，支持分段）/ `ftp` / `ascp` |
| `--insecure` | 最后手段：跳过 TLS 证书校验（不推荐） |

## 验证记录（2026-12-25，macOS）

- `python3 geo_downloader.py GSE1009 --list -y`：成功列出 5 个文件
- `matrix` 单流下载 225.6KB：成功，gzip 深度校验通过
- `miniml` / `soft` 分段并行下载 4.1MB：成功，gzip 深度校验通过
- 二次运行：正确跳过已存在文件
- `/usr/bin/python3`（系统 Python 3.9.6）同样通过

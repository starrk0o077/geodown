# geodown — GEO 数据集下载器

> GEO dataset downloader: 输入 GSE 编号，分段并行下载 NCBI GEO 数据集。Go 单文件二进制 + 纯标准库 Python 双实现，macOS 开箱即用。

从 NCBI GEO 批量下载数据集的命令行工具。输入一个 `GSE` 编号，自动解析文件清单，多连接分段并行下载，支持断点续传、落盘校验、FTP / Aspera 后端。

- **Go 版（推荐）**：单个可执行文件，零第三方依赖，直接用系统根证书，无需 `pip`、无需装证书。
- **Python 版（归档）**：纯 Python 3 标准库实现，兼容 macOS 自带 Python 3.9 与 python.org / Homebrew 3.12+，作为参考保留在 `python/`。

## 快速开始

```bash
# macOS 双击启动器（优先调用 geodown 二进制，缺失时回退 Python 版）
open run.command

# 或命令行
./geodown GSE1009 --list               # 只列清单，不下载
./geodown GSE1009 -y -c 8              # 8 条连接下载全部
./geodown GSE62452 -o ~/geo -y --parts suppl,matrix -c 8
./geodown --help
```

下载结果默认保存到 `data/<GSE编号>/`。**中断（Ctrl+C）后重跑同一命令自动续传**。

> 二进制首次在非本机下载时可能被 Gatekeeper 拦截：右键 → 打开，或执行 `xattr -d com.apple.quarantine geodown`。

## 参数速查

| 参数 | 说明 |
|---|---|
| `-c, --connections` | 总连接数（默认 4 = 2 文件 × 2 段） |
| `-f, --files` / `-s, --segments` | 同时下载文件数 / 每文件分段数 |
| `--parts` | 子目录：`matrix,miniml,soft,suppl` 或 `all` |
| `--list` | 只列清单不下载 |
| `-y, --yes` | 跳过交互确认 |
| `--force` | 覆盖已存在文件 |
| `--verify` | `auto` / `deep` / `size` / `off` 落盘校验 |
| `--backend` | `https`（默认，支持分段）/ `ftp` / `ascp` |
| `--no-progress` | 输出 `[PARTS]` `[TOTAL_BYTES]` `[PROGRESS]` 等机器可读标记 |
| `--retries` / `--timeout` | 重试次数（默认 3）/ 超时秒数（默认 30） |

完整参数与机器可读输出格式见 [docs/README_Go.md](docs/README_Go.md)。

## 目录结构

```
geodown/
├── geodown        可执行程序（macOS arm64）
├── run.command    双击启动器
├── src/           Go 源码与单元测试
├── python/        原 Python 版脚本（归档）
├── docs/          详细文档（Go 版 / macOS 版）
└── data/          下载的数据（已 gitignore）
```

## 构建

```bash
cd src
go build -trimpath -o ../geodown .
go test ./...        # 单元测试：参数解析、分段、状态文件、校验、格式化
```

Go 1.23+，仅标准库。

## 文档

- [docs/README_Go.md](docs/README_Go.md) — Go 版完整说明、源码结构、验证记录
- [docs/README_macOS.md](docs/README_macOS.md) — Python 版修复说明与用法

## License

MIT

# GEO 数据集下载器 — Go 版（geodown）

原 `geo_downloader.py` 的 Go 重写版：原 Python 版归档在 `python/` 作为参考，日常使用直接运行根目录下的
`geodown` 二进制（`run.command` 已改为优先调用它）。Go 版只依赖标准库，无任何第三方包，
编译后是单个可执行文件，macOS 下直接使用系统根证书，不需要 `pip` 或证书脚本。

## 目录结构

```
/Users/woo/Music/geodown/
├── geodown          可执行程序（根目录）
├── run.command      双击启动器（优先调用 geodown）
├── data/            下载的数据（data/<GSE编号>/...）
├── src/             Go 源码与单元测试
├── python/          原 Python 版脚本与备份
└── docs/            说明文档
```

## 构建

```bash
# 本机安装位置：~/sdk/go（Go 1.23.4）
export PATH="$HOME/sdk/go/bin:$PATH"
cd /Users/woo/Music/geodown/src
go build -trimpath -o ../geodown .
```

源码文件（均在 `src/` 目录，`package main`）：

| 文件 | 职责 |
|---|---|
| `main.go` | 命令行主流程、交互式选择数据类型、并发调度、中断处理 |
| `cli.go` | 参数解析（兼容原版全部参数与 `-c8` / `--opt=value` 写法） |
| `http.go` | HTTP 会话与重试、目录页解析、GSE 编号规范化、HEAD/Range 探测 |
| `download.go` | 分段并行下载、逐段续传状态文件、单流续传、落盘校验（gz 深度校验） |
| `backends.go` | FTP（最小匿名实现：EPSV/PASV + REST 续传）、Aspera `ascp` 后端 |
| `progress.go` | 进度条 / 行模式 / `[PROGRESS]` 机器可读输出、字节与时间格式化 |
| `geodown_test.go` | 参数解析、分段、状态文件、校验、格式化等单元测试 |

## 用法

```bash
./geodown GSE1009 --list                     # 只列清单
./geodown GSE1009 -y -c 8                    # 8 条连接下载全部
./geodown GSE62452 -o ~/geo -y --parts suppl,matrix -c 8
./geodown GSE1009 --force                    # 覆盖重下
./geodown GSE1009 --verify off               # 关闭落盘校验
./geodown GSE101974 --backend ftp --parts matrix -y
./geodown --help
```

默认保存到 `<可执行文件目录>/data/<GSE编号>/`（与原版脚本同级 `data/` 一致）。
中断（Ctrl+C）后 `.part` / `.part.json` 保留，重跑同一命令自动续传。

### 参数

| 参数 | 说明 |
|---|---|
| `-c, --connections` | 总连接数（默认 4，即 2 文件 × 2 段） |
| `-f, --files` | 同时下载的文件数（默认 2） |
| `-s, --segments` | 每个文件的分段数（默认 2） |
| `--min-segment` | 单段最小体积 MB（默认 4） |
| `--parts` | 子目录：`matrix,miniml,soft,suppl` 或 `all` |
| `--list` | 只列清单不下载 |
| `-y, --yes` | 跳过交互确认 |
| `--force` | 覆盖已存在文件 |
| `--retries` / `--timeout` | 重试次数（默认 3）/ 超时秒数（默认 30） |
| `--verify` | `auto` / `deep` / `size` / `off` |
| `--backend` | `https`（默认，支持分段）/ `ftp` / `ascp` |
| `--no-progress` | 输出 `[PARTS] [TOTAL_BYTES] [TOTAL_FILES] [FILE_DONE] [PROGRESS]` 供脚本解析 |
| `--progress-mode` | `auto` / `bar` / `line` / `off` |
| `--progress-interval` | 刷新间隔秒 |
| `--insecure` | 跳过 TLS 证书校验（最后手段） |

脚本可直接解析的标记格式与原版完全一致：`[PARTS]`、`[TOTAL_BYTES]`、`[TOTAL_FILES]`、
`[FILE_DONE]`、`[PROGRESS]`、`[OK]`、`[FAIL]`、`[FAIL-verify]`。

## 与 Python 版的差异

- 功能对齐：分段并行、逐段状态文件续传、Range 不可用自动降级单流、gzip 深度校验、
  已存在文件跳过、交互式 parts 选择、进度显示模式、FTP / ascp 后端、退出码（0/1/2/130）。
- TLS：直接使用 Go 内置系统证书池（macOS 读取 Keychain），无需原版为 python.org 版 Python 加的证书兼容层。
- 小改进：跳过已完成文件时会顺带清理上次强制重下遗留的 `.part` / `.part.json`。

## 验证记录（2026-12-26，macOS arm64）

- `./geodown GSE101974 --list -y`：输出与原版 `geo_downloader.py` 逐行一致（7 个文件，15.3MB）。
- 全新下载 `GSE101974 -y -c 8`：7 个文件全部成功，`GSE101974_RAW.tar` 分段 3 段并行；
  4 个 `.gz/.tgz` 深度校验通过；下载结果与 `data/GSE101974` 逐字节一致（`diff -r` 无差异）。
- 二次运行：正确跳过 7 个文件；`--no-progress` 的 `[PARTS]/[TOTAL_*]/[PROGRESS]` 与原版一致。
- 中断续传：删除 `GSE101974_RAW.tar` 后开始下载，发送 SIGINT 进程 2 秒内退出（码 130），
  `.part` 与 `.part.json` 保留（3 段进度分别为 1.99MB / 1.18MB / 1.57MB）；重跑后只补取剩余 8.4MB，
  完成后状态文件清理，SHA-256 与源文件一致（`38604c0d5342e2bd…`）。
- `--backend ftp --parts matrix`：通过匿名 FTP 下载 2 个小文件，大小正确。
- 错误处理：非法编号返回 2，未知参数返回 2，不存在的 GSE 打印 `[warn]` 与提示并返回 1。
- `ascp` 后端需本机安装 Aspera `ascp`，本机未安装，未做在线验证。
package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type options struct {
	gse              string
	outdir           string
	files            int
	segments         int
	connections      int
	minSegment       float64
	parts            string
	list             bool
	yes              bool
	force            bool
	retries          int
	timeout          float64
	verify           string
	backend          string
	ftpHost          string
	ascpBin          string
	ascpKey          string
	noProgress       bool
	insecure         bool
	progressMode     string
	progressInterval float64
	progressSet      bool
	help             bool
}

const helpText = `用法: geodown [选项] GSE编号

GEO 数据集全量下载器（分段并行版，Go 实现）

位置参数:
  GSE编号                  例如 GSE1009（也接受纯数字 1009）

选项:
  -o, --outdir DIR         输出根目录（默认 <可执行文件目录>/data）
  -f, --files N            同时下载几个文件（默认 2）
  -s, --segments N         每个文件开几条连接（分段数，默认 2）。总连接数 = files × segments
  -c, --connections N      总连接数快捷方式：0=取 files×segments；指定则反推每段连接数
                           （segments = connections // files）
  --min-segment MB         单段最小体积 MB（默认 4）；文件小于它就不切段
  --parts LIST             要下载的子目录：matrix,miniml,soft,suppl（默认 all）
  --list                   只列出文件清单，不下载
  -y, --yes                跳过下载前确认
  --force                  覆盖已存在的文件（默认跳过）
  --retries N              单段/单文件失败重试次数（默认 3）
  --timeout SEC            连接/目录列表超时秒数（默认 30）
  --verify MODE            落盘校验：auto=比体积+小 gz 深校验；deep=一律深校验；
                           size=只比体积；off=不校验（默认 auto）
  --backend MODE           https(默认,支持分段) | ftp(匿名,每文件一连接) | ascp(需装 ascp)
  --ftp-host HOST          FTP 后端主机（默认 ftp.ncbi.nlm.nih.gov）
  --ascp-bin PATH          ascp 可执行文件路径（默认 ascp）
  --ascp-key PATH          Aspera 私钥路径
  --no-progress            关闭内置进度条（供外部脚本接管）
  --insecure               跳过 TLS 证书校验（最后手段，不推荐）
  --progress-mode MODE     进度显示：auto=终端单行刷新/非终端按间隔每行一条（默认），
                           bar=始终单行刷新，line=按间隔每行一条，off=输出 [PROGRESS] 机器可读行
  --progress-interval SEC  进度刷新间隔秒（bar 默认 0.4，line 默认 10，off 默认 1）
  -h, --help               显示本帮助

示例:
  geodown GSE1009 --list
  geodown GSE62452 -c 8 -y
  geodown GSE62452 --parts suppl,matrix
  geodown GSE62452 --backend ftp -o ~/geo
`

func defaultOptions() *options {
	return &options{
		outdir:           filepath.Join(exeDir(), "data"),
		files:            2,
		segments:         2,
		minSegment:       4,
		parts:            "all",
		retries:          3,
		timeout:          30,
		verify:           "auto",
		backend:          "https",
		ftpHost:          "ftp.ncbi.nlm.nih.gov",
		ascpBin:          "ascp",
		progressMode:     "auto",
		progressInterval: -1,
	}
}

func exeDir() string {
	exe, err := os.Executable()
	if err == nil {
		if p, err2 := filepath.EvalSymlinks(exe); err2 == nil {
			exe = p
		}
		return filepath.Dir(exe)
	}
	wd, _ := os.Getwd()
	return wd
}

func atoiArg(name, v string) (int, error) {
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("参数 %s 的整数值无效: %q", name, v)
	}
	return n, nil
}

func atofArg(name, v string) (float64, error) {
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return 0, fmt.Errorf("参数 %s 的数值无效: %q", name, v)
	}
	return f, nil
}

// parseArgs 仿 argparse：支持长/短选项、--opt=value、-c8 以及任意位置的选项。
func parseArgs(argv []string) (*options, error) {
	o := defaultOptions()
	var positional []string

	for i := 0; i < len(argv); i++ {
		a := argv[i]
		if a == "--" {
			positional = append(positional, argv[i+1:]...)
			break
		}
		if a == "-h" || a == "--help" {
			o.help = true
			continue
		}

		if strings.HasPrefix(a, "--") {
			name := a[2:]
			val := ""
			hasVal := false
			if k := strings.IndexByte(name, '='); k >= 0 {
				val, name, hasVal = name[k+1:], name[:k], true
			}
			need := func() (string, error) {
				if hasVal {
					return val, nil
				}
				if i+1 >= len(argv) {
					return "", fmt.Errorf("参数 --%s 需要一个值", name)
				}
				i++
				return argv[i], nil
			}
			setBool := func(dst *bool) error {
				if !hasVal {
					*dst = true
					return nil
				}
				b, err := strconv.ParseBool(val)
				if err != nil {
					return fmt.Errorf("参数 --%s 的值无效: %q", name, val)
				}
				*dst = b
				return nil
			}
			var err error
			var v string
			switch name {
			case "outdir":
				if v, err = need(); err == nil {
					o.outdir = v
				}
			case "files":
				if v, err = need(); err == nil {
					o.files, err = atoiArg("--files", v)
				}
			case "segments":
				if v, err = need(); err == nil {
					o.segments, err = atoiArg("--segments", v)
				}
			case "connections":
				if v, err = need(); err == nil {
					o.connections, err = atoiArg("--connections", v)
				}
			case "min-segment":
				if v, err = need(); err == nil {
					o.minSegment, err = atofArg("--min-segment", v)
				}
			case "parts":
				if v, err = need(); err == nil {
					o.parts = v
				}
			case "retries":
				if v, err = need(); err == nil {
					o.retries, err = atoiArg("--retries", v)
				}
			case "timeout":
				if v, err = need(); err == nil {
					o.timeout, err = atofArg("--timeout", v)
				}
			case "verify":
				if v, err = need(); err == nil {
					o.verify = v
				}
			case "backend":
				if v, err = need(); err == nil {
					o.backend = v
				}
			case "ftp-host":
				if v, err = need(); err == nil {
					o.ftpHost = v
				}
			case "ascp-bin":
				if v, err = need(); err == nil {
					o.ascpBin = v
				}
			case "ascp-key":
				if v, err = need(); err == nil {
					o.ascpKey = v
				}
			case "progress-mode":
				if v, err = need(); err == nil {
					o.progressMode = v
				}
			case "progress-interval":
				if v, err = need(); err == nil {
					o.progressInterval, err = atofArg("--progress-interval", v)
					if err == nil {
						o.progressSet = true
					}
				}
			case "list":
				err = setBool(&o.list)
			case "yes":
				err = setBool(&o.yes)
			case "force":
				err = setBool(&o.force)
			case "no-progress":
				err = setBool(&o.noProgress)
			case "insecure":
				err = setBool(&o.insecure)
			default:
				return nil, fmt.Errorf("未知参数: --%s", name)
			}
			if err != nil {
				return nil, err
			}
			continue
		}

		if strings.HasPrefix(a, "-") && len(a) > 1 {
			c := a[1]
			rest := a[2:]
			take := func() (string, error) {
				rest = strings.TrimPrefix(rest, "=")
				if rest != "" {
					return rest, nil
				}
				if i+1 >= len(argv) {
					return "", fmt.Errorf("参数 -%c 需要一个值", c)
				}
				i++
				return argv[i], nil
			}
			var err error
			var v string
			switch c {
			case 'y':
				if rest != "" {
					return nil, fmt.Errorf("未知参数: %s", a)
				}
				o.yes = true
			case 'h':
				o.help = true
			case 'o':
				if v, err = take(); err == nil {
					o.outdir = v
				}
			case 'f':
				if v, err = take(); err == nil {
					o.files, err = atoiArg("-f", v)
				}
			case 's':
				if v, err = take(); err == nil {
					o.segments, err = atoiArg("-s", v)
				}
			case 'c':
				if v, err = take(); err == nil {
					o.connections, err = atoiArg("-c", v)
				}
			default:
				return nil, fmt.Errorf("未知参数: %s", a)
			}
			if err != nil {
				return nil, err
			}
			continue
		}

		positional = append(positional, a)
	}

	if o.help {
		return o, nil
	}
	if len(positional) == 0 {
		return nil, fmt.Errorf("缺少 GSE 编号")
	}
	if len(positional) > 1 {
		return nil, fmt.Errorf("多余的位置参数: %s", strings.Join(positional[1:], " "))
	}
	o.gse = positional[0]

	switch o.verify {
	case "auto", "deep", "size", "off":
	default:
		return nil, fmt.Errorf("参数 --verify 无效: %q（可选 auto/deep/size/off）", o.verify)
	}
	switch o.backend {
	case "https", "ftp", "ascp":
	default:
		return nil, fmt.Errorf("参数 --backend 无效: %q（可选 https/ftp/ascp）", o.backend)
	}
	switch o.progressMode {
	case "auto", "bar", "line", "off":
	default:
		return nil, fmt.Errorf("参数 --progress-mode 无效: %q（可选 auto/bar/line/off）", o.progressMode)
	}
	return o, nil
}

package main

import (
	"bufio"
	"context"
	"fmt"
	"math"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type fileTask struct {
	rel    string
	url    string
	size   *int64
	rough  int64
	etag   string
	ranges bool
}

type groupInfo struct {
	count int
	bytes int64
}

func collectParts(tasks []*fileTask) map[string]*groupInfo {
	groups := map[string]*groupInfo{}
	for _, t := range tasks {
		prefix := t.rel
		if k := strings.IndexByte(prefix, '/'); k >= 0 {
			prefix = prefix[:k]
		}
		g := groups[prefix]
		if g == nil {
			g = &groupInfo{}
			groups[prefix] = g
		}
		g.count++
		if t.size != nil {
			g.bytes += *t.size
		}
	}
	return groups
}

func sortedGroupNames(groups map[string]*groupInfo) []string {
	names := make([]string, 0, len(groups))
	for n := range groups {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

func groupsLine(groups map[string]*groupInfo) string {
	names := sortedGroupNames(groups)
	out := make([]string, 0, len(names))
	for _, n := range names {
		g := groups[n]
		out = append(out, fmt.Sprintf("%s:%d:%d", n, g.count, g.bytes))
	}
	return strings.Join(out, "|")
}

func relToLocal(outdir, rel string) string {
	var segs []string
	for _, p := range strings.Split(rel, "/") {
		if p != "" && p != "." {
			segs = append(segs, p)
		}
	}
	return filepath.Join(append([]string{outdir}, segs...)...)
}

func topPrefix(rel string) string {
	if k := strings.IndexByte(rel, '/'); k >= 0 {
		return rel[:k]
	}
	return rel
}

func readLine(r *bufio.Reader) string {
	line, _ := r.ReadString('\n')
	return strings.TrimSpace(strings.TrimRight(line, "\r\n"))
}

func isTerminal(f *os.File) bool { return isTTY(f) }

func main() {
	os.Exit(run())
}

func run() int {
	o, err := parseArgs(os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "geodown: %v\n\n%s", err, helpText)
		return 2
	}
	if o.help {
		fmt.Print(helpText)
		return 0
	}

	gse, err := normalizeGSE(o.gse)
	if err != nil {
		fmt.Printf("[错误] %v\n", err)
		return 2
	}

	var parts map[string]bool
	pl := strings.ToLower(strings.TrimSpace(o.parts))
	if pl != "" && pl != "all" && pl != "*" {
		parts = map[string]bool{}
		for _, x := range strings.Split(pl, ",") {
			if x = strings.TrimSpace(x); x != "" {
				parts[x] = true
			}
		}
	}

	rootURL := seriesRootURL(gse)
	outdir := filepath.Join(o.outdir, gse)

	// 连接数换算必须在横幅之前，否则横幅显示的是没换算过的旧值
	o.files = max(1, o.files)
	if o.connections > 0 {
		o.segments = max(1, o.connections/o.files)
	}
	o.segments = max(1, o.segments)
	minSeg := int64(o.minSegment * 1048576)
	if minSeg < 1 {
		minSeg = 1
	}
	timeout := time.Duration(o.timeout * float64(time.Second))
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	absOut, _ := filepath.Abs(outdir)

	fmt.Println(strings.Repeat("=", 68))
	fmt.Println("  GEO 数据集下载器（分段并行版）")
	fmt.Printf("  数据集   : %s\n", gse)
	fmt.Printf("  源       : %s\n", rootURL)
	fmt.Printf("  保存到   : %s\n", absOut)
	fmt.Printf("  并发     : %d 文件 × %d 段 = %d 连接\n", o.files, o.segments, o.files*o.segments)
	fmt.Printf("  后端     : %s\n", o.backend)
	if parts == nil {
		fmt.Println("  子目录   : 全部")
	} else {
		fmt.Printf("  子目录   : %s\n", strings.Join(sortedGroupNames(func() map[string]*groupInfo {
			m := map[string]*groupInfo{}
			for k := range parts {
				m[k] = &groupInfo{}
			}
			return m
		}()), ", "))
	}
	fmt.Println(strings.Repeat("=", 68))

	sess := buildSession(o.insecure)

	// 1) 枚举所有文件
	fmt.Printf("\n[1/4] 正在扫描目录 ...\n")
	raws := walkDataset(context.Background(), sess, rootURL, parts, timeout)
	if len(raws) == 0 {
		fmt.Println("[提示] 没有扫描到任何可下载文件。请检查 GSE 编号，或换用 --parts all。")
		return 1
	}

	// 2) 探测精确体积（目录页里的 14.0MB 是四舍五入的，不能用来校验）
	fmt.Printf("\n[2/4] 正在探测远端文件体积 ...\n")
	tasks := make([]*fileTask, 0, len(raws))
	var totalBytes int64
	for _, rf := range raws {
		size, etag, ranges := probe(sess, rf.url, timeout)
		if size == nil {
			fmt.Printf("  [warn] 无法探测精确体积：%s（按估值 %s 展示，跳过体积校验与分段）\n",
				rf.rel, fmtSize(float64(rf.rough)))
		} else {
			totalBytes += *size
		}
		tasks = append(tasks, &fileTask{
			rel: rf.rel, url: rf.url, size: size, rough: rf.rough, etag: etag, ranges: ranges,
		})
	}

	// 3) 列清单
	fmt.Printf("\n[3/4] 共发现 %d 个文件，合计约 %s\n", len(tasks), fmtSize(float64(totalBytes)))
	width := 0
	for _, t := range tasks {
		if len(t.rel) > width {
			width = len(t.rel)
		}
	}
	for _, t := range tasks {
		var shown int64
		mark := ""
		flag := "单流"
		if t.size != nil {
			shown = *t.size
			if t.ranges && *t.size >= minSeg {
				flag = "分段"
			}
		} else {
			shown = t.rough
			mark = "~"
		}
		disp := mark + fmtSize(float64(shown))
		fmt.Printf("    %-*s   %9s   %s\n", width, t.rel, disp, flag)
	}

	groups := collectParts(tasks)
	if o.noProgress {
		fmt.Println("[PARTS] " + groupsLine(groups))
	}

	// --- 交互式选择数据类型 ---
	reader := bufio.NewReader(os.Stdin)
	interactive := parts == nil && isTerminal(os.Stdin) && !o.list && !o.yes && len(groups) > 1
	if interactive {
		fmt.Println()
		fmt.Println(strings.Repeat("=", 40))
		fmt.Println("  选择要下载的数据类型（可多选，逗号分隔）")
		fmt.Println(strings.Repeat("=", 40))
		fmt.Println("  0) 全部（默认）")
		names := sortedGroupNames(groups)
		for i, name := range names {
			g := groups[name]
			fmt.Printf("  %d) %-8s  %d 文件  %s\n", i+1, name, g.count, fmtSize(float64(g.bytes)))
		}
		fmt.Println()
		fmt.Print("请输入编号（例: 1,3  或直接回车=全部）: ")
		raw := readLine(reader)
		if raw == "" || raw == "0" {
			parts = nil
		} else {
			chosen := map[string]bool{}
			for _, tok := range strings.Split(raw, ",") {
				tok = strings.TrimSpace(tok)
				if isDigits(tok) {
					if idx, e := strconv.Atoi(tok); e == nil && idx >= 1 && idx <= len(names) {
						chosen[names[idx-1]] = true
					}
				}
			}
			if len(chosen) == 0 {
				fmt.Println("[warn] 没有匹配到任何编号，将下载全部。")
				parts = nil
			} else {
				parts = chosen
				fmt.Printf("  -> 已选择: %s\n", strings.Join(sortedGroupNames(func() map[string]*groupInfo {
					m := map[string]*groupInfo{}
					for k := range parts {
						m[k] = &groupInfo{}
					}
					return m
				}()), ", "))
			}
		}

		if parts != nil {
			var filtered []*fileTask
			for _, t := range tasks {
				if parts[topPrefix(t.rel)] {
					filtered = append(filtered, t)
				}
			}
			if len(filtered) == 0 {
				fmt.Println("[错误] 你的选择过滤后没有文件可下载。")
				return 1
			}
			tasks = filtered
			totalBytes = 0
			for _, t := range tasks {
				if t.size != nil {
					totalBytes += *t.size
				}
			}
		}

		if o.noProgress {
			fmt.Printf("[TOTAL_BYTES] %d\n", totalBytes)
			fmt.Printf("[TOTAL_FILES] %d\n", len(tasks))
			groups = collectParts(tasks)
			fmt.Println("[PARTS] " + groupsLine(groups))
		}
	}

	if o.noProgress && !interactive {
		fmt.Printf("[TOTAL_BYTES] %d\n", totalBytes)
		fmt.Printf("[TOTAL_FILES] %d\n", len(tasks))
	}

	if o.list {
		fmt.Println("\n（--list 模式：仅列清单，未下载任何文件）")
		return 0
	}

	if !o.yes {
		var prompt string
		if interactive {
			prompt = fmt.Sprintf("\n确认下载 %d 个文件（约 %s）? [y/N] ", len(tasks), fmtSize(float64(totalBytes)))
		} else {
			prompt = fmt.Sprintf("\n开始下载 %d 个文件（约 %s）? [y/N] ", len(tasks), fmtSize(float64(totalBytes)))
		}
		fmt.Print(prompt)
		ans := strings.ToLower(readLine(reader))
		if ans != "y" && ans != "yes" {
			fmt.Println("已取消。")
			return 0
		}
	}

	// 4) 下载
	counters := &Counters{totalFiles: len(tasks), totalBytes: totalBytes}
	progressMode := o.progressMode
	if o.noProgress {
		progressMode = "off"
	} else if progressMode == "auto" {
		if isTerminal(os.Stdout) {
			progressMode = "bar"
		} else {
			progressMode = "line"
		}
	}
	interval := 10.0
	switch progressMode {
	case "bar":
		interval = 0.4
	case "line":
		interval = 10.0
	case "off":
		interval = 1.0
	}
	if o.progressSet {
		interval = math.Max(0.1, o.progressInterval)
	}
	intervalDur := time.Duration(interval * float64(time.Second))

	pctx, pcancel := context.WithCancel(context.Background())
	var progWG sync.WaitGroup
	progWG.Add(1)
	if progressMode == "off" {
		go func() {
			defer progWG.Done()
			progressReporter(pctx, counters, intervalDur)
		}()
	} else {
		go func() {
			defer progWG.Done()
			progressPrinter(pctx, counters, intervalDur, progressMode == "line")
		}()
	}

	var ascpKey string
	if o.backend == "ascp" {
		ascpKey, err = ensureAscpKey(o.ascpKey)
		if err != nil {
			pcancel()
			progWG.Wait()
			fmt.Printf("[错误] 无法准备 Aspera 密钥：%v\n", err)
			return 1
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var interrupted atomic.Bool
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	doneSig := make(chan struct{})
	go func() {
		select {
		case <-sigCh:
			interrupted.Store(true)
			fmt.Println("\n[中断] 收到 Ctrl+C，正在停止 ...（.part 与 .part.json 保留，下次自动续传）")
			cancel()
			select {
			case <-sigCh:
				os.Exit(130)
			case <-doneSig:
			}
		case <-doneSig:
		}
	}()

	fmt.Printf("\n[4/4] 开始下载（%d 文件 × %d 段 = %d 连接）...\n", o.files, o.segments, o.files*o.segments)

	tStart := time.Now()
	type dlResult struct {
		rel    string
		status string
		info   string
	}
	sem := make(chan struct{}, max(1, o.files))
	results := make(chan dlResult, len(tasks))
	var wg sync.WaitGroup

	for _, t := range tasks {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
		}
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		go func(t *fileTask) {
			defer wg.Done()
			defer func() { <-sem }()
			dest := relToLocal(outdir, t.rel)
			var status, info string
			switch o.backend {
			case "ftp":
				rp := "/"
				if u, e := url.Parse(t.url); e == nil {
					rp = "/" + strings.TrimLeft(u.Path, "/")
				}
				status, info = downloadFTP(o.ftpHost, rp, dest, counters, o.retries, 21, o.force, timeout)
			case "ascp":
				rp := ""
				if u, e := url.Parse(t.url); e == nil {
					rp = u.Path
				}
				status, info = downloadAscp(rp, dest, counters, o.ascpBin, ascpKey, o.retries, o.force)
			default:
				status, info = downloadOneHTTPS(ctx, sess, t, dest, counters, o, minSeg)
			}
			results <- dlResult{rel: t.rel, status: status, info: info}
		}(t)
	}
	wg.Wait()
	close(results)

	ok, skipped, failed := 0, 0, 0
	var failures [][2]string
	for r := range results {
		switch r.status {
		case "skip":
			skipped++
		case "ok":
			ok++
		default:
			if interrupted.Load() {
				continue
			}
			failed++
			failures = append(failures, [2]string{r.rel, r.info})
			fmt.Printf("  [FAIL] %s  (%s)\n", r.rel, r.info)
		}
	}

	elapsed := time.Since(tStart).Seconds()
	pcancel()
	progWG.Wait()
	signal.Stop(sigCh)
	close(doneSig)

	if interrupted.Load() {
		return 130
	}

	fmt.Printf("\n完成：新下载 %d 个，跳过已存在 %d 个，失败 %d 个。\n", ok, skipped, failed)
	fetched, _, _ := counters.stats()
	if elapsed > 0 && fetched > 0 {
		fmt.Printf("实际新取 %s，耗时 %s，均速 %s\n",
			fmtSize(float64(fetched)), fmtEta(elapsed), fmtSpeed(float64(fetched)/elapsed))
	}
	fmt.Printf("保存位置：%s\n", absOut)
	if len(failures) > 0 {
		fmt.Println("\n失败清单（重跑自动续传）：")
		for _, f := range failures {
			fmt.Printf("  - %s: %s\n", f[0], f[1])
		}
		return 1
	}
	return 0
}

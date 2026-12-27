package main

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// --------------------------------------------------------------------------
// 计数器
// --------------------------------------------------------------------------

type Counters struct {
	mu         sync.Mutex
	totalFiles int
	totalBytes int64
	fetched    int64 // 本次新取字节
	prior      int64 // 落盘已有字节（跳过的整文件 / 续传前已完成的段）
	filesDone  int
}

func (c *Counters) addFetched(n int64) {
	c.mu.Lock()
	c.fetched += n
	c.mu.Unlock()
}

func (c *Counters) addPrior(n int64) {
	c.mu.Lock()
	c.prior += n
	c.mu.Unlock()
}

func (c *Counters) fileDone() {
	c.mu.Lock()
	c.filesDone++
	c.mu.Unlock()
}

func (c *Counters) stats() (fetched, prior int64, filesDone int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.fetched, c.prior, c.filesDone
}

// --------------------------------------------------------------------------
// 分段状态文件（<dest>.part.json）
// --------------------------------------------------------------------------

type statePayload struct {
	V    int        `json:"v"`
	URL  string     `json:"url"`
	Size int64      `json:"size"`
	ETag string     `json:"etag"`
	Segs [][3]int64 `json:"segs"`
}

type segState struct {
	path     string
	url      string
	size     int64
	etag     string
	segs     [][3]int64 // [start, end, done]
	mu       sync.Mutex
	lastSave time.Time
}

func (st *segState) doneLocked() int64 {
	var d int64
	for _, s := range st.segs {
		d += s[2]
	}
	return d
}

func (st *segState) done() int64 {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.doneLocked()
}

func (st *segState) segInfo(i int) (start, end, done int64) {
	st.mu.Lock()
	defer st.mu.Unlock()
	s := st.segs[i]
	return s[0], s[1], s[2]
}

func (st *segState) addDone(i int, n int64) {
	st.mu.Lock()
	st.segs[i][2] += n
	st.mu.Unlock()
}

func (st *segState) save(force bool) {
	now := time.Now()
	st.mu.Lock()
	defer st.mu.Unlock()
	if !force && now.Sub(st.lastSave) < saveInterval {
		return
	}
	st.lastSave = now
	payload := statePayload{
		V:    stateVersion,
		URL:  st.url,
		Size: st.size,
		ETag: st.etag,
		Segs: st.segs,
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return
	}
	tmp := st.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return
	}
	_ = os.Rename(tmp, st.path)
}

func loadSegState(path, rawurl string, size int64, etag string) *segState {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var p statePayload
	if err := json.Unmarshal(data, &p); err != nil {
		return nil
	}
	if p.V != stateVersion || p.URL != rawurl {
		return nil
	}
	if size > 0 && p.Size != size {
		return nil
	}
	if len(p.Segs) == 0 {
		return nil
	}
	if p.Size == 0 {
		p.Size = size
	}
	if p.ETag != "" {
		etag = p.ETag
	}
	return &segState{
		path: path,
		url:  rawurl,
		size: p.Size,
		etag: etag,
		segs: p.Segs,
	}
}

func splitRange(size int64, count int) [][3]int64 {
	if count < 1 {
		count = 1
	}
	if int64(count) > size {
		count = int(size)
	}
	if count < 1 {
		count = 1
	}
	step := size / int64(count)
	out := make([][3]int64, 0, count)
	pos := int64(0)
	for i := 0; i < count; i++ {
		var end int64
		if i == count-1 {
			end = size - 1
		} else {
			end = pos + step - 1
		}
		out = append(out, [3]int64{pos, end, 0})
		pos = end + 1
	}
	return out
}

func preallocate(path string, size int64) error {
	if fi, err := os.Stat(path); err == nil && fi.Size() == size {
		return nil
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if size > 0 {
		return f.Truncate(size)
	}
	return nil
}

// --------------------------------------------------------------------------
// 分段下载
// --------------------------------------------------------------------------

func fetchSegment(ctx context.Context, sess *Session, rawurl, part string, idx int, st *segState, c *Counters) error {
	start, end, done := st.segInfo(idx)
	pos := start + done
	if pos > end {
		return nil
	}
	hdr := map[string]string{"Range": fmt.Sprintf("bytes=%d-%d", pos, end)}
	resp, err := sess.request(ctx, http.MethodGet, rawurl, hdr)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		return errRangeUnsupported
	}
	if resp.StatusCode >= 400 {
		return statusError(resp)
	}
	if resp.StatusCode != http.StatusPartialContent {
		return fmt.Errorf("意外的响应状态：%d", resp.StatusCode)
	}

	fh, err := os.OpenFile(part, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	defer fh.Close()

	reader := io.LimitReader(resp.Body, end-pos+1)
	buf := make([]byte, chunkSize)
	for {
		n, rerr := reader.Read(buf)
		if n > 0 {
			if _, werr := fh.WriteAt(buf[:n], pos); werr != nil {
				return werr
			}
			pos += int64(n)
			st.addDone(idx, int64(n))
			c.addFetched(int64(n))
			st.save(false)
		}
		if rerr != nil {
			if rerr == io.EOF {
				break
			}
			return rerr
		}
	}
	if pos != end+1 {
		return fmt.Errorf("分段不完整：收到 %d / %d 字节", pos-start, end-start+1)
	}
	st.save(true)
	return nil
}

func segWorker(ctx context.Context, sess *Session, rawurl, part string, idx int, st *segState, c *Counters, retries int) error {
	if retries < 1 {
		retries = 1
	}
	var last error
	for attempt := 1; attempt <= retries; attempt++ {
		err := fetchSegment(ctx, sess, rawurl, part, idx, st, c)
		if err == nil {
			return nil
		}
		if errors.Is(err, errRangeUnsupported) {
			return err
		}
		last = err
		if ctx.Err() != nil {
			return err
		}
		if attempt < retries {
			if e := sleepCtx(ctx, time.Duration(min(1<<attempt, 10))*time.Second); e != nil {
				return err
			}
		}
	}
	if last == nil {
		last = errors.New("分段下载失败（未知原因）")
	}
	return last
}

func downloadSegmented(ctx context.Context, sess *Session, rawurl, dest string, size int64, etag string, c *Counters, segCount, retries int, minSeg int64) (string, string) {
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return "fail", err.Error()
	}
	part := dest + ".part"
	statePath := part + ".json"

	nseg := segCount
	if nseg < 1 {
		nseg = 1
	}
	maxSeg := size / minSeg
	if maxSeg < 1 {
		maxSeg = 1
	}
	if int64(nseg) > maxSeg {
		nseg = int(maxSeg)
	}

	st := loadSegState(statePath, rawurl, size, etag)
	if st == nil {
		st = &segState{path: statePath, url: rawurl, size: size, etag: etag, segs: splitRange(size, nseg)}
		if fi, err := os.Stat(part); err == nil && fi.Size() != size {
			_ = os.Remove(part) // 旧 .part 体积对不上，作废重来
		}
	} else if len(st.segs) != nseg {
		// 段数变了（连接数调整），保守起见从头开始
		st = &segState{path: statePath, url: rawurl, size: size, etag: etag, segs: splitRange(size, nseg)}
		_ = os.Remove(part)
	}

	if err := preallocate(part, size); err != nil {
		return "fail", err.Error()
	}
	st.save(true)
	if d := st.done(); d > 0 {
		// 断点续传：上一轮已完成的段计入进度基线
		c.addPrior(d)
	}

	st.mu.Lock()
	var remaining []int
	for i, s := range st.segs {
		if s[2] < s[1]-s[0]+1 {
			remaining = append(remaining, i)
		}
	}
	st.mu.Unlock()

	var wg sync.WaitGroup
	var mu sync.Mutex
	var lastErr error
	var rangeUnsup atomic.Bool
	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	for _, idx := range remaining {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			err := segWorker(subCtx, sess, rawurl, part, i, st, c, retries)
			if err == nil {
				return
			}
			if errors.Is(err, errRangeUnsupported) {
				rangeUnsup.Store(true)
				cancel()
				return
			}
			mu.Lock()
			lastErr = err
			mu.Unlock()
		}(idx)
	}
	wg.Wait()

	if rangeUnsup.Load() {
		return "fallback", errRangeUnsupported.Error()
	}
	if st.done() < size {
		msg := "分段下载失败（未知原因）"
		if lastErr != nil {
			msg = lastErr.Error()
		} else if ctx.Err() != nil {
			msg = ctx.Err().Error()
		}
		return "fail", msg
	}
	if err := os.Rename(part, dest); err != nil {
		return "fail", err.Error()
	}
	_ = os.Remove(statePath)
	c.fileDone()
	return "ok", strconv.FormatInt(size, 10)
}

// --------------------------------------------------------------------------
// 单流下载（小文件 / 不支持 Range 时的降级路径），带续传
// --------------------------------------------------------------------------

func streamOnce(ctx context.Context, sess *Session, rawurl, tmp, dest string, c *Counters, expected *int64) error {
	pos := int64(0)
	if fi, err := os.Stat(tmp); err == nil {
		pos = fi.Size()
	}
	var hdr map[string]string
	if pos > 0 {
		hdr = map[string]string{"Range": fmt.Sprintf("bytes=%d-", pos)}
	}
	resp, err := sess.request(ctx, http.MethodGet, rawurl, hdr)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return statusError(resp)
	}

	mode := os.O_CREATE | os.O_WRONLY | os.O_TRUNC
	if pos > 0 && resp.StatusCode == http.StatusPartialContent {
		mode = os.O_CREATE | os.O_WRONLY | os.O_APPEND
	} else {
		pos = 0
	}
	_ = pos

	fh, err := os.OpenFile(tmp, mode, 0o644)
	if err != nil {
		return err
	}
	buf := make([]byte, chunkSize)
	var werr error
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			if _, e := fh.Write(buf[:n]); e != nil {
				werr = e
				break
			}
			c.addFetched(int64(n))
		}
		if rerr != nil {
			if rerr == io.EOF {
				break
			}
			werr = rerr
			break
		}
	}
	if cerr := fh.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		return werr
	}
	if expected != nil {
		fi, err := os.Stat(tmp)
		if err != nil {
			return err
		}
		if fi.Size() != *expected {
			return fmt.Errorf("体积不符：本地 %d != 远端 %d", fi.Size(), *expected)
		}
	}
	return os.Rename(tmp, dest)
}

func downloadStream(ctx context.Context, sess *Session, rawurl, dest string, c *Counters, retries int, force bool, expected *int64) (string, string) {
	if !force {
		if fi, err := os.Stat(dest); err == nil && fi.Size() > 0 {
			if expected == nil || fi.Size() == *expected {
				removeStalePart(dest)
				c.fileDone()
				c.addPrior(fi.Size())
				return "skip", strconv.FormatInt(fi.Size(), 10)
			}
		}
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return "fail", err.Error()
	}
	if retries < 1 {
		retries = 1
	}
	tmp := dest + ".part"
	if fi, err := os.Stat(tmp); err == nil && fi.Size() > 0 {
		c.addPrior(fi.Size()) // 续传基线只记一次，防进度条卡住
	}
	var lastErr error
	for attempt := 1; attempt <= retries; attempt++ {
		if ctx.Err() != nil {
			lastErr = ctx.Err()
			break
		}
		err := streamOnce(ctx, sess, rawurl, tmp, dest, c, expected)
		if err == nil {
			var n int64
			if fi, e := os.Stat(dest); e == nil {
				n = fi.Size()
			}
			c.fileDone()
			return "ok", strconv.FormatInt(n, 10)
		}
		lastErr = err
		if attempt < retries {
			if e := sleepCtx(ctx, time.Duration(min(1<<attempt, 10))*time.Second); e != nil {
				break
			}
		}
	}
	if lastErr == nil {
		lastErr = errors.New("下载失败（未知原因）")
	}
	return "fail", lastErr.Error()
}

// --------------------------------------------------------------------------
// 落盘校验
// --------------------------------------------------------------------------

func streamGzipOK(path string) (bool, string) {
	f, err := os.Open(path)
	if err != nil {
		return false, "gzip 损坏：" + err.Error()
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		return false, "gzip 损坏：" + err.Error()
	}
	defer zr.Close()
	buf := make([]byte, 1<<20)
	var n int64
	for {
		m, rerr := zr.Read(buf)
		n += int64(m)
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return false, "gzip 损坏：" + rerr.Error()
		}
	}
	return true, fmt.Sprintf("gzip 完整（解压 %s）", fmtSize(float64(n)))
}

func verifyFile(path string, expected *int64, mode string) (bool, string) {
	if mode == "off" {
		return true, "已跳过校验"
	}
	fi, err := os.Stat(path)
	if err != nil {
		return false, "无法读取文件：" + err.Error()
	}
	size := fi.Size()
	if expected != nil && size != *expected {
		return false, fmt.Sprintf("体积不符：本地 %sB != 远端 %sB", commaInt(size), commaInt(*expected))
	}
	if mode == "size" {
		return true, fmt.Sprintf("体积一致 %s", fmtSize(float64(size)))
	}
	low := strings.ToLower(path)
	if strings.HasSuffix(low, ".gz") || strings.HasSuffix(low, ".tgz") {
		if mode == "deep" || size <= deepVerifyLimit {
			return streamGzipOK(path)
		}
		return true, fmt.Sprintf("体积一致 %s（过大，未做深度校验）", fmtSize(float64(size)))
	}
	return true, fmt.Sprintf("体积一致 %s", fmtSize(float64(size)))
}

// --------------------------------------------------------------------------
// 单文件 https 调度：能分段就分段，否则降级单流
// --------------------------------------------------------------------------

// removeStalePart 清理已完成文件旁边遗留的 .part / .part.json
func removeStalePart(dest string) {
	_ = os.Remove(dest + ".part")
	_ = os.Remove(dest + ".part.json")
}

func downloadOneHTTPS(ctx context.Context, sess *Session, t *fileTask, dest string, c *Counters, o *options, minSeg int64) (string, string) {
	// 已完成且校验通过 -> 跳过（不输出 [FILE_DONE]，与原版一致）
	if !o.force {
		if fi, err := os.Stat(dest); err == nil {
			if ok, _ := verifyFile(dest, t.size, o.verify); ok {
				removeStalePart(dest)
				c.fileDone()
				c.addPrior(fi.Size())
				return "skip", strconv.FormatInt(fi.Size(), 10)
			}
		}
	}

	wantSeg := t.ranges && t.size != nil && *t.size >= minSeg && o.segments > 1
	var status, info string
	if wantSeg {
		status, info = downloadSegmented(ctx, sess, t.url, dest, *t.size, t.etag, c, o.segments, o.retries, minSeg)
		if status == "fallback" {
			status, info = downloadStream(ctx, sess, t.url, dest, c, o.retries, true, t.size)
		}
	} else {
		status, info = downloadStream(ctx, sess, t.url, dest, c, o.retries, o.force, t.size)
	}

	if status == "ok" || status == "skip" {
		ok, msg := verifyFile(dest, t.size, o.verify)
		if !ok {
			fmt.Printf("  [FAIL-verify] %s: %s\n", filepath.Base(dest), msg)
			return "fail", msg
		}
		var fsize int64
		if fi, err := os.Stat(dest); err == nil {
			fsize = fi.Size()
		}
		if status == "ok" {
			fmt.Printf("  [OK] %s  %s  %s\n", filepath.Base(dest), fmtSize(float64(fsize)), msg)
		}
		fmt.Printf("[FILE_DONE] %s %d\n", filepath.Base(dest), fsize)
		return status, info
	}
	return status, info
}

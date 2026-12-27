package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	ftpBase         = "https://ftp.ncbi.nlm.nih.gov/geo/series/"
	userAgent       = "Mozilla/5.0 (compatible; GEO-Downloader/2.0; +https://www.ncbi.nlm.nih.gov/geo/)"
	chunkSize       = 32 << 10
	saveInterval    = time.Second
	deepVerifyLimit = 256 << 20
	stateVersion    = 2
)

var errRangeUnsupported = errors.New("服务器忽略 Range（返回 200）")

// --------------------------------------------------------------------------
// HTTP 会话（带重试）
// --------------------------------------------------------------------------

type Session struct {
	client     *http.Client
	headers    map[string]string
	maxRetries int
}

func buildSession(insecure bool) *Session {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = 64
	tr.ResponseHeaderTimeout = 120 * time.Second
	tr.TLSHandshakeTimeout = 20 * time.Second
	if insecure {
		tr.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec
		fmt.Println("  [warn] 已关闭 TLS 证书校验（--insecure），存在安全风险！")
	}
	return &Session{
		client:     &http.Client{Transport: tr},
		headers:    map[string]string{"User-Agent": userAgent},
		maxRetries: 4,
	}
}

func retryableStatus(code int) bool {
	switch code {
	case 429, 500, 502, 503, 504:
		return true
	}
	return false
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// request 发起请求并处理瞬时错误/可重试状态码；返回的响应由调用方关闭。
func (s *Session) request(ctx context.Context, method, rawurl string, hdr map[string]string) (*http.Response, error) {
	var lastErr error
	for attempt := 1; attempt <= s.maxRetries; attempt++ {
		req, err := http.NewRequestWithContext(ctx, method, rawurl, nil)
		if err != nil {
			return nil, err
		}
		for k, v := range s.headers {
			req.Header.Set(k, v)
		}
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		resp, err := s.client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			lastErr = err
			if attempt < s.maxRetries {
				if e := sleepCtx(ctx, time.Duration(min(1<<attempt, 8))*time.Second); e != nil {
					return nil, e
				}
			}
			continue
		}
		if retryableStatus(resp.StatusCode) && attempt < s.maxRetries {
			io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10)) //nolint:errcheck
			resp.Body.Close()
			lastErr = fmt.Errorf("HTTP %d", resp.StatusCode)
			if e := sleepCtx(ctx, time.Duration(min(1<<attempt, 8))*time.Second); e != nil {
				return nil, e
			}
			continue
		}
		return resp, nil
	}
	return nil, fmt.Errorf("请求失败：%s  (%v)", rawurl, lastErr)
}

func statusError(resp *http.Response) error {
	u := ""
	if resp.Request != nil && resp.Request.URL != nil {
		u = resp.Request.URL.String()
	}
	return fmt.Errorf("%d Error for url: %s (%s)", resp.StatusCode, u, http.StatusText(resp.StatusCode))
}

func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func urlJoin(base, ref string) string {
	b, err := url.Parse(base)
	if err != nil {
		return ref
	}
	r, err := url.Parse(ref)
	if err != nil {
		return strings.TrimRight(base, "/") + "/" + ref
	}
	return b.ResolveReference(r).String()
}

// --------------------------------------------------------------------------
// GSE 编号与目录解析
// --------------------------------------------------------------------------

var digitsRe = regexp.MustCompile(`(\d+)`)

func normalizeGSE(text string) (string, error) {
	m := digitsRe.FindString(strings.ToUpper(strings.TrimSpace(text)))
	if m == "" {
		return "", fmt.Errorf("无法识别的 GSE 编号：'%s'", text)
	}
	return "GSE" + m, nil
}

func seriesRootURL(gse string) string {
	num := gse[3:]
	prefix := "GSEnnn"
	if len(num) > 3 {
		prefix = "GSE" + num[:len(num)-3] + "nnn"
	}
	return urlJoin(ftpBase, prefix+"/"+gse+"/")
}

type dirItem struct {
	name  string
	full  string
	isDir bool
	size  int64
}

var (
	preRe  = regexp.MustCompile(`(?is)<pre>(.*?)</pre>`)
	hrefRe = regexp.MustCompile(`(?i)<a href="([^"]+)"`)
	sizeRe = regexp.MustCompile(`([\d.]+)\s*([KMG]?)\s*$`)
)

func listDir(ctx context.Context, sess *Session, rawurl string, timeout time.Duration, retries int) ([]dirItem, error) {
	var last error
	for attempt := 1; attempt <= retries; attempt++ {
		items, err := listDirOnce(ctx, sess, rawurl, timeout)
		if err == nil && len(items) > 0 {
			return items, nil
		}
		if err == nil {
			err = errors.New("目录页解析为空（可能是瞬断）")
		}
		last = err
		if attempt < retries {
			if e := sleepCtx(ctx, time.Duration(float64(attempt)*1.5*float64(time.Second))); e != nil {
				return nil, e
			}
		}
	}
	if last == nil {
		last = errors.New("目录列表失败")
	}
	return nil, last
}

func listDirOnce(ctx context.Context, sess *Session, rawurl string, timeout time.Duration) ([]dirItem, error) {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	resp, err := sess.request(cctx, http.MethodGet, rawurl, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return nil, statusError(resp)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, err
	}
	html := string(data)
	body := html
	if m := preRe.FindStringSubmatch(html); m != nil {
		body = m[1]
	}

	var items []dirItem
	for _, line := range strings.Split(body, "\n") {
		hm := hrefRe.FindStringSubmatch(line)
		if hm == nil {
			continue
		}
		href := hm[1]
		if strings.HasPrefix(href, "/") || strings.HasPrefix(href, "http") ||
			strings.HasPrefix(href, "../") || strings.HasPrefix(href, "?") ||
			strings.HasPrefix(href, "#") {
			continue
		}
		name, err := url.PathUnescape(href)
		if err != nil {
			name = href
		}
		name = strings.TrimRight(name, "/")
		if name == "" {
			continue
		}
		isDir := strings.HasSuffix(href, "/")

		var size int64
		if !isDir {
			rline := strings.TrimRight(line, " \t\r\n")
			if sm := sizeRe.FindStringSubmatch(rline); sm != nil {
				if f, e := strconv.ParseFloat(sm[1], 64); e == nil {
					unit := float64(1)
					switch sm[2] {
					case "K":
						unit = 1 << 10
					case "M":
						unit = 1 << 20
					case "G":
						unit = 1 << 30
					}
					size = int64(f * unit)
				}
			}
		}
		items = append(items, dirItem{
			name:  name,
			full:  urlJoin(rawurl, href),
			isDir: isDir,
			size:  size,
		})
	}
	return items, nil
}

type rawFile struct {
	rel   string
	url   string
	rough int64
}

func walkDataset(ctx context.Context, sess *Session, rootURL string, parts map[string]bool, timeout time.Duration) []rawFile {
	type entry struct{ url, rel string }
	stack := []entry{{rootURL, ""}}
	seen := map[string]bool{}
	var files []rawFile

	for len(stack) > 0 {
		e := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if seen[e.url] {
			continue
		}
		seen[e.url] = true

		items, err := listDir(ctx, sess, e.url, timeout, 3)
		if err != nil {
			fmt.Printf("  [warn] 无法列出目录：%s  (%v)\n", e.url, err)
			continue
		}
		for _, it := range items {
			childRel := it.name
			if e.rel != "" {
				childRel = e.rel + "/" + it.name
			}
			if it.isDir {
				top := childRel
				if k := strings.IndexByte(childRel, '/'); k >= 0 {
					top = childRel[:k]
				}
				if parts != nil && !parts[top] {
					continue
				}
				stack = append(stack, entry{it.full, childRel})
			} else {
				files = append(files, rawFile{rel: childRel, url: it.full, rough: it.size})
			}
		}
	}
	sort.Slice(files, func(i, j int) bool { return files[i].rel < files[j].rel })
	return files
}

// --------------------------------------------------------------------------
// 远端探测：精确体积 / ETag / 是否支持 Range
// --------------------------------------------------------------------------

func probe(sess *Session, rawurl string, timeout time.Duration) (size *int64, etag string, ranges bool) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	resp, err := sess.request(ctx, http.MethodHead, rawurl, nil)
	if err == nil {
		if resp.StatusCode < 400 {
			if cl := resp.Header.Get("Content-Length"); isDigits(cl) {
				if v, e := strconv.ParseInt(cl, 10, 64); e == nil {
					size = &v
				}
			}
			etag = resp.Header.Get("ETag")
			ranges = strings.Contains(strings.ToLower(resp.Header.Get("Accept-Ranges")), "bytes")
		}
		io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10)) //nolint:errcheck
		resp.Body.Close()
	}
	cancel()

	if size == nil {
		ctx2, cancel2 := context.WithTimeout(context.Background(), timeout)
		resp2, err2 := sess.request(ctx2, http.MethodGet, rawurl, map[string]string{"Range": "bytes=0-0"})
		if err2 == nil {
			if cr := resp2.Header.Get("Content-Range"); cr != "" && strings.Contains(cr, "/") {
				total := cr[strings.LastIndex(cr, "/")+1:]
				if isDigits(total) {
					if v, e := strconv.ParseInt(total, 10, 64); e == nil {
						size = &v
					}
				}
				ranges = true
			} else if resp2.StatusCode == http.StatusOK {
				if cl := resp2.Header.Get("Content-Length"); isDigits(cl) {
					if v, e := strconv.ParseInt(cl, 10, 64); e == nil {
						size = &v
					}
				}
			}
			if etag == "" {
				etag = resp2.Header.Get("ETag")
			}
			resp2.Body.Close()
		}
		cancel2()
	}
	return size, etag, ranges
}

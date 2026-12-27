package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// --------------------------------------------------------------------------
// FTP 后端（匿名 FTP，最小实现：USER/PASS/TYPE I/REST/EPSV|PASV/RETR）
// --------------------------------------------------------------------------

type ftpConn struct {
	c       net.Conn
	r       *bufio.Reader
	host    string
	timeout time.Duration
}

func dialFTP(host string, port int, timeout time.Duration) (*ftpConn, error) {
	addr := net.JoinHostPort(host, strconv.Itoa(port))
	c, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, err
	}
	f := &ftpConn{c: c, r: bufio.NewReader(c), host: host, timeout: timeout}
	code, msg, err := f.readReply()
	if err != nil {
		c.Close()
		return nil, err
	}
	if code != 220 {
		c.Close()
		return nil, fmt.Errorf("FTP 欢迎信息异常: %s", msg)
	}
	return f, nil
}

func (f *ftpConn) readReply() (int, string, error) {
	if err := f.c.SetReadDeadline(time.Now().Add(f.timeout)); err != nil {
		return 0, "", err
	}
	line, err := f.r.ReadString('\n')
	if err != nil {
		return 0, "", err
	}
	line = strings.TrimRight(line, "\r\n")
	if len(line) < 3 {
		return 0, "", fmt.Errorf("FTP 响应异常: %q", line)
	}
	code, err := strconv.Atoi(line[:3])
	if err != nil {
		return 0, "", fmt.Errorf("FTP 响应异常: %q", line)
	}
	msg := line
	if len(line) > 3 && line[3] == '-' {
		prefix := line[:3] + " "
		for {
			l, e := f.r.ReadString('\n')
			if e != nil {
				return 0, "", e
			}
			l = strings.TrimRight(l, "\r\n")
			msg += "\n" + l
			if strings.HasPrefix(l, prefix) {
				break
			}
		}
	}
	return code, msg, nil
}

func (f *ftpConn) cmd(format string, a ...any) (int, string, error) {
	if err := f.c.SetWriteDeadline(time.Now().Add(f.timeout)); err != nil {
		return 0, "", err
	}
	if _, err := fmt.Fprintf(f.c, format+"\r\n", a...); err != nil {
		return 0, "", err
	}
	return f.readReply()
}

func (f *ftpConn) passive() (net.Conn, error) {
	// 优先 EPSV（IPv4/IPv6 通用）
	if code, msg, err := f.cmd("EPSV"); err == nil && code == 229 {
		if i := strings.Index(msg, "(|||"); i >= 0 {
			rest := msg[i+4:]
			if j := strings.Index(rest, "|"); j > 0 {
				if p, e := strconv.Atoi(rest[:j]); e == nil && p > 0 {
					if c, e2 := net.DialTimeout("tcp", net.JoinHostPort(f.host, strconv.Itoa(p)), f.timeout); e2 == nil {
						return c, nil
					}
				}
			}
		}
	}

	code, msg, err := f.cmd("PASV")
	if err != nil {
		return nil, err
	}
	if code != 227 {
		return nil, fmt.Errorf("PASV 失败: %s", msg)
	}
	l := strings.IndexByte(msg, '(')
	r := strings.IndexByte(msg, ')')
	if l < 0 || r <= l {
		return nil, fmt.Errorf("PASV 响应无法解析: %s", msg)
	}
	parts := strings.Split(msg[l+1:r], ",")
	if len(parts) != 6 {
		return nil, fmt.Errorf("PASV 响应无法解析: %s", msg)
	}
	nums := make([]int, 6)
	for i, p := range parts {
		n, e := strconv.Atoi(strings.TrimSpace(p))
		if e != nil {
			return nil, fmt.Errorf("PASV 响应无法解析: %s", msg)
		}
		nums[i] = n
	}
	host := fmt.Sprintf("%d.%d.%d.%d", nums[0], nums[1], nums[2], nums[3])
	port := nums[4]*256 + nums[5]
	return net.DialTimeout("tcp", net.JoinHostPort(host, strconv.Itoa(port)), f.timeout)
}

func (f *ftpConn) close() {
	_ = f.c.SetDeadline(time.Now().Add(time.Second))
	_, _, _ = f.cmd("QUIT")
	_ = f.c.Close()
}

func ftpOnce(host string, port int, remotePath, tmp string, c *Counters, timeout time.Duration) error {
	f, err := dialFTP(host, port, timeout)
	if err != nil {
		return err
	}
	defer f.close()

	code, msg, err := f.cmd("USER anonymous")
	if err != nil {
		return err
	}
	if code == 331 {
		code, msg, err = f.cmd("PASS anonymous@geo.user")
		if err != nil {
			return err
		}
	}
	if code != 230 && code != 202 {
		return fmt.Errorf("FTP 登录失败: %s", msg)
	}
	if code, msg, err = f.cmd("TYPE I"); err != nil {
		return err
	}
	if code != 200 {
		return fmt.Errorf("TYPE I 失败: %s", msg)
	}

	pos := int64(0)
	if fi, err := os.Stat(tmp); err == nil {
		pos = fi.Size()
	}
	if pos > 0 {
		code, _, err = f.cmd("REST %d", pos)
		if err != nil || code != 350 {
			pos = 0
		}
	}

	data, err := f.passive()
	if err != nil {
		return err
	}
	code, msg, err = f.cmd("RETR %s", remotePath)
	if err != nil {
		data.Close()
		return err
	}
	if code != 150 && code != 125 {
		data.Close()
		return fmt.Errorf("RETR 失败: %s", msg)
	}

	mode := os.O_CREATE | os.O_WRONLY | os.O_TRUNC
	if pos > 0 {
		mode = os.O_CREATE | os.O_WRONLY | os.O_APPEND
	}
	fh, err := os.OpenFile(tmp, mode, 0o644)
	if err != nil {
		data.Close()
		return err
	}
	buf := make([]byte, 64<<10)
	for {
		n, rerr := data.Read(buf)
		if n > 0 {
			if _, e := fh.Write(buf[:n]); e != nil {
				fh.Close()
				data.Close()
				return e
			}
			c.addFetched(int64(n))
		}
		if rerr != nil {
			if rerr == io.EOF {
				break
			}
			fh.Close()
			data.Close()
			return rerr
		}
	}
	if err := fh.Close(); err != nil {
		data.Close()
		return err
	}
	data.Close()

	code, msg, err = f.readReply()
	if err != nil {
		return err
	}
	if code != 226 && code != 250 {
		return fmt.Errorf("FTP 传输未完成: %s", msg)
	}
	return nil
}

func downloadFTP(host, remotePath, dest string, c *Counters, retries, port int, force bool, timeout time.Duration) (string, string) {
	if !force {
		if fi, err := os.Stat(dest); err == nil && fi.Size() > 0 {
			removeStalePart(dest)
			c.fileDone()
			c.addPrior(fi.Size())
			return "skip", strconv.FormatInt(fi.Size(), 10)
		}
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return "fail", err.Error()
	}
	if retries < 1 {
		retries = 1
	}
	tmp := dest + ".part"
	var lastErr error
	for attempt := 1; attempt <= retries; attempt++ {
		err := ftpOnce(host, port, remotePath, tmp, c, timeout)
		if err == nil {
			if e := os.Rename(tmp, dest); e != nil {
				lastErr = e
			} else {
				var n int64
				if fi, e := os.Stat(dest); e == nil {
					n = fi.Size()
				}
				c.fileDone()
				return "ok", strconv.FormatInt(n, 10)
			}
		} else {
			lastErr = err
		}
		if attempt < retries {
			time.Sleep(time.Duration(min(1<<attempt, 10)) * time.Second)
		}
	}
	if lastErr == nil {
		lastErr = errors.New("FTP 下载失败")
	}
	return "fail", lastErr.Error()
}

// --------------------------------------------------------------------------
// Aspera (ascp) 后端
// --------------------------------------------------------------------------

const asperaKeyURL = "http://ftp.ncbi.nlm.nih.gov/entrez/entrezdirect/asperaweb_id_dsa.openssh"

func ensureAscpKey(explicit string) (string, error) {
	var cands []string
	if explicit != "" {
		cands = append(cands, explicit)
	}
	home, _ := os.UserHomeDir()
	cands = append(cands,
		filepath.Join(home, ".aspera", "asperaweb_id_dsa.openssh"),
		filepath.Join(home, ".ssh", "asperaweb_id_dsa.openssh"),
		"/opt/aspera/connect/etc/asperaweb_id_dsa.openssh",
	)
	for _, c := range cands {
		if c == "" {
			continue
		}
		if _, err := os.Stat(c); err == nil {
			return c, nil
		}
	}
	cacheDir := filepath.Join(home, ".cache", "geo_downloader")
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		return "", err
	}
	keyPath := filepath.Join(cacheDir, "asperaweb_id_dsa.openssh")
	if _, err := os.Stat(keyPath); err == nil {
		return keyPath, nil
	}
	fmt.Println("  [info] 未找到 Aspera 密钥，正在从 NCBI 下载 ...")
	sess := buildSession(false)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	resp, err := sess.request(ctx, "GET", asperaKeyURL, nil)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return "", statusError(resp)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(keyPath, data, 0o600); err != nil {
		return "", err
	}
	return keyPath, nil
}

func downloadAscp(remotePath, dest string, c *Counters, ascpBin, key string, retries int, force bool) (string, string) {
	if !force {
		if fi, err := os.Stat(dest); err == nil && fi.Size() > 0 {
			removeStalePart(dest)
			c.fileDone()
			c.addPrior(fi.Size())
			return "skip", strconv.FormatInt(fi.Size(), 10)
		}
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return "fail", err.Error()
	}
	if retries < 1 {
		retries = 1
	}
	src := "anonftp@ftp.ncbi.nlm.nih.gov:" + remotePath
	var lastErr error
	for attempt := 1; attempt <= retries; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 600*time.Second)
		cmd := exec.CommandContext(ctx, ascpBin, "-i", key, "-k", "1", "-T", "-l", "300m", src, dest)
		var stderr strings.Builder
		cmd.Stderr = &stderr
		err := cmd.Run()
		cancel()
		if err == nil {
			var n int64
			if fi, e := os.Stat(dest); e == nil {
				n = fi.Size()
			}
			c.fileDone()
			c.addFetched(n)
			return "ok", strconv.FormatInt(n, 10)
		}
		msg := err.Error()
		lines := strings.Split(strings.TrimSpace(stderr.String()), "\n")
		if last := strings.TrimSpace(lines[len(lines)-1]); last != "" {
			msg = last
		}
		lastErr = errors.New(msg)
		if attempt < retries {
			time.Sleep(time.Duration(min(1<<attempt, 10)) * time.Second)
		}
	}
	if lastErr == nil {
		lastErr = errors.New("ascp 下载失败")
	}
	return "fail", lastErr.Error()
}

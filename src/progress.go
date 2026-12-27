package main

import (
	"context"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

func fmtSize(n float64) string {
	if math.IsNaN(n) || math.IsInf(n, 0) || n < 0 {
		return "?"
	}
	units := []string{"B", "KB", "MB", "GB", "TB"}
	for _, unit := range units {
		if n < 1024 || unit == "TB" {
			if unit == "B" {
				return fmt.Sprintf("%dB", int64(n))
			}
			return fmt.Sprintf("%.1f%s", n, unit)
		}
		n /= 1024
	}
	return fmt.Sprintf("%.1fTB", n)
}

func fmtSpeed(bps float64) string {
	if bps > 0 {
		return fmtSize(bps) + "/s"
	}
	return "-"
}

// fmtEta 把秒数格式化成 5s / 2m05s / 1h02m；seconds <= 0 或非法值返回 "-"。
func fmtEta(seconds float64) string {
	if math.IsNaN(seconds) || math.IsInf(seconds, 0) || seconds <= 0 {
		return "-"
	}
	s := int(seconds)
	if s < 60 {
		return fmt.Sprintf("%ds", s)
	}
	if s < 3600 {
		return fmt.Sprintf("%dm%02ds", s/60, s%60)
	}
	return fmt.Sprintf("%dh%02dm", s/3600, (s%3600)/60)
}

// commaInt 千分位：5657 -> "5,657"
func commaInt(n int64) string {
	s := strconv.FormatInt(n, 10)
	neg := strings.HasPrefix(s, "-")
	if neg {
		s = s[1:]
	}
	var b strings.Builder
	if neg {
		b.WriteByte('-')
	}
	for i := 0; i < len(s); i++ {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func isTTY(f *os.File) bool {
	fi, err := f.Stat()
	if err != nil {
		return false
	}
	return fi.Mode()&os.ModeCharDevice != 0
}

func progressPrinter(ctx context.Context, c *Counters, interval time.Duration, lineMode bool) {
	lastBytes := int64(0)
	lastT := time.Now()
	speed := 0.0
	for {
		fetched, prior, done := c.stats()
		b := fetched + prior
		newBytes := fetched
		totalFiles := c.totalFiles
		totalBytes := c.totalBytes

		now := time.Now()
		dt := now.Sub(lastT).Seconds()
		if dt >= math.Min(0.5, interval.Seconds()) && newBytes > lastBytes {
			if dt > 0 {
				speed = float64(newBytes-lastBytes) / dt
			}
			lastBytes, lastT = newBytes, now
		} else if dt >= 3.0 {
			speed = 0
			lastBytes, lastT = newBytes, now
		}

		pct := 0.0
		if totalBytes > 0 {
			pct = float64(b) / float64(totalBytes) * 100
		}
		eta := -1.0
		if speed > 0 && totalBytes > 0 {
			eta = float64(totalBytes-b) / speed
		}
		const barLen = 28
		filled := 0
		if totalBytes > 0 {
			filled = int(float64(barLen) * pct / 100)
		}
		if filled < 0 {
			filled = 0
		}
		if filled > barLen {
			filled = barLen
		}
		bar := strings.Repeat("█", filled) + strings.Repeat("░", barLen-filled)
		line := fmt.Sprintf("  [%s] %5.1f%%  %d/%d files  %s/%s  %s  ETA %s",
			bar, pct, done, totalFiles,
			fmtSize(float64(b)), fmtSize(float64(totalBytes)),
			fmtSpeed(speed), fmtEta(eta))
		if lineMode {
			fmt.Println(line)
		} else {
			fmt.Printf("\r%s   ", line)
		}

		select {
		case <-ctx.Done():
			if !lineMode {
				fmt.Printf("\r%s\r", strings.Repeat(" ", 100))
			}
			return
		case <-time.After(interval):
		}
	}
}

// progressReporter 输出机器可读进度：[PROGRESS] <done_bytes> <done_files>
func progressReporter(ctx context.Context, c *Counters, interval time.Duration) {
	for {
		fetched, prior, done := c.stats()
		fmt.Printf("[PROGRESS] %d %d\n", fetched+prior, done)
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
	}
}

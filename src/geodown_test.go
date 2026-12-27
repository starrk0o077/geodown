package main

import (
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"testing"
)

func TestNormalizeGSE(t *testing.T) {
	cases := map[string]string{
		"GSE1009":   "GSE1009",
		"gse1009":   "GSE1009",
		" 1009 ":    "GSE1009",
		"GSE101974": "GSE101974",
	}
	for in, want := range cases {
		got, err := normalizeGSE(in)
		if err != nil || got != want {
			t.Fatalf("normalizeGSE(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	if _, err := normalizeGSE("abc"); err == nil {
		t.Fatal("normalizeGSE(abc) should fail")
	}
}

func TestSeriesRootURL(t *testing.T) {
	cases := map[string]string{
		"GSE1009":   "https://ftp.ncbi.nlm.nih.gov/geo/series/GSE1nnn/GSE1009/",
		"GSE99":     "https://ftp.ncbi.nlm.nih.gov/geo/series/GSEnnn/GSE99/",
		"GSE101974": "https://ftp.ncbi.nlm.nih.gov/geo/series/GSE101nnn/GSE101974/",
	}
	for in, want := range cases {
		if got := seriesRootURL(in); got != want {
			t.Fatalf("seriesRootURL(%q) = %q; want %q", in, got, want)
		}
	}
}

func TestSplitRange(t *testing.T) {
	segs := splitRange(100, 4)
	if len(segs) != 4 {
		t.Fatalf("len=%d", len(segs))
	}
	var pos int64
	for i, s := range segs {
		if s[0] != pos || s[2] != 0 {
			t.Fatalf("seg %d = %v, pos=%d", i, s, pos)
		}
		pos = s[1] + 1
	}
	if pos != 100 || segs[3][1] != 99 {
		t.Fatalf("coverage wrong: pos=%d segs=%v", pos, segs)
	}
	if got := splitRange(3, 8); len(got) != 3 {
		t.Fatalf("count should clamp to size, got %v", got)
	}
}

func TestParseArgs(t *testing.T) {
	o, err := parseArgs([]string{"-c8", "GSE62452", "--parts=suppl,matrix", "-y", "--verify", "deep"})
	if err != nil {
		t.Fatal(err)
	}
	if o.gse != "GSE62452" || o.connections != 8 || o.parts != "suppl,matrix" || !o.yes || o.verify != "deep" {
		t.Fatalf("unexpected options: %+v", o)
	}
	o, err = parseArgs([]string{"GSE1009", "-f", "4", "-s2", "-o", "/tmp/x"})
	if err != nil {
		t.Fatal(err)
	}
	if o.files != 4 || o.segments != 2 || o.outdir != "/tmp/x" {
		t.Fatalf("unexpected options: %+v", o)
	}
	if _, err := parseArgs([]string{"GSE1009", "--bogus"}); err == nil {
		t.Fatal("unknown flag should fail")
	}
	if _, err := parseArgs(nil); err == nil {
		t.Fatal("missing gse should fail")
	}
}

func TestSegStateRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "f.part.json")
	st := &segState{path: path, url: "https://x/f", size: 100, etag: "e", segs: splitRange(100, 2)}
	st.addDone(0, 10)
	st.save(true)

	loaded := loadSegState(path, "https://x/f", 100, "")
	if loaded == nil || loaded.done() != 10 || len(loaded.segs) != 2 {
		t.Fatalf("load failed: %+v", loaded)
	}
	if loadSegState(path, "https://x/other", 100, "") != nil {
		t.Fatal("url mismatch should not load")
	}
	if loadSegState(path, "https://x/f", 101, "") != nil {
		t.Fatal("size mismatch should not load")
	}
}

func TestVerifyFile(t *testing.T) {
	dir := t.TempDir()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	zw.Write(bytes.Repeat([]byte("hello "), 1000))
	zw.Close()

	good := filepath.Join(dir, "good.gz")
	os.WriteFile(good, buf.Bytes(), 0o644)
	sz := int64(buf.Len())
	if ok, msg := verifyFile(good, &sz, "auto"); !ok {
		t.Fatalf("good gz rejected: %s", msg)
	}
	if ok, _ := verifyFile(good, &sz, "size"); !ok {
		t.Fatal("size check failed")
	}
	if ok, _ := verifyFile(good, nil, "off"); !ok {
		t.Fatal("off should pass")
	}

	bad := filepath.Join(dir, "bad.gz")
	os.WriteFile(bad, buf.Bytes()[:buf.Len()/2], 0o644)
	if ok, _ := verifyFile(bad, nil, "auto"); ok {
		t.Fatal("truncated gz should fail deep verify")
	}
	if ok, _ := verifyFile(bad, nil, "size"); !ok {
		t.Fatal("size mode should not decompress")
	}
	wrong := sz + 1
	if ok, _ := verifyFile(good, &wrong, "auto"); ok {
		t.Fatal("size mismatch should fail")
	}
}

func TestFormatHelpers(t *testing.T) {
	if got := fmtSize(1536); got != "1.5KB" {
		t.Fatalf("fmtSize=%s", got)
	}
	if got := commaInt(5657); got != "5,657" {
		t.Fatalf("commaInt=%s", got)
	}
	if got := fmtEta(125); got != "2m05s" {
		t.Fatalf("fmtEta=%s", got)
	}
	if got := fmtEta(0); got != "-" {
		t.Fatalf("fmtEta(0)=%s", got)
	}
}

package updater

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func buildTarGzArchive(t *testing.T, name string, payload []byte, asSymlink bool) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	if asSymlink {
		if err := tw.WriteHeader(&tar.Header{
			Name:     name,
			Typeflag: tar.TypeSymlink,
			Linkname: "/etc/passwd",
		}); err != nil {
			t.Fatal(err)
		}
	} else {
		if err := tw.WriteHeader(&tar.Header{
			Name: name,
			Mode: 0o755,
			Size: int64(len(payload)),
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(payload); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(buf.Bytes())
	return buf.Bytes(), hex.EncodeToString(sum[:])
}

func buildZipArchive(t *testing.T, name string, payload []byte) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	fw, err := zw.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fw.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(buf.Bytes())
	return buf.Bytes(), hex.EncodeToString(sum[:])
}

func TestUpdater_CheckApplyAndSecurityGuards(t *testing.T) {
	ctx := context.Background()
	newBinContent := []byte("#!/bin/sh\necho douyin-engine 0.0.2\n")
	tarBytes, tarSHA := buildTarGzArchive(t, "douyin-engine", newBinContent, false)
	symlinkTarBytes, symlinkSHA := buildTarGzArchive(t, "douyin-engine", nil, true)
	zipBytes, zipSHA := buildZipArchive(t, "douyin-engine.exe", []byte("MZ-fake-windows-bin"))

	var manifest EngineManifest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/manifest.json":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(manifest)
		case "/asset.tar.gz":
			_, _ = w.Write(tarBytes)
		case "/symlink.tar.gz":
			_, _ = w.Write(symlinkTarBytes)
		case "/asset.zip":
			_, _ = w.Write(zipBytes)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	manifest = EngineManifest{
		SchemaVersion: 1,
		Channels:      map[string]string{"latest": "0.0.2"},
		Versions: map[string]ManifestEntry{
			"0.0.2": {
				PublishedAt: "2026-12-27T12:00:00Z",
				Changelog:   "douyin-engine v0.0.2",
				Assets: map[string]ManifestAsset{
					"darwin/arm64":  {URL: srv.URL + "/asset.tar.gz", SHA256: tarSHA, Size: int64(len(tarBytes))},
					"windows/amd64": {URL: srv.URL + "/asset.zip", SHA256: zipSHA, Size: int64(len(zipBytes))},
				},
			},
		},
	}

	// 1. Check reports update available for older version, false when already current.
	chk, err := Check(ctx, CheckOptions{
		CurrentVersion: "0.0.1",
		ManifestURL:    srv.URL + "/manifest.json",
		Platform:       "darwin/arm64",
	})
	if err != nil || !chk.UpdateAvailable || chk.LatestVersion != "0.0.2" {
		t.Fatalf("unexpected Check(0.0.1): %+v err=%v", chk, err)
	}
	chkSame, err := Check(ctx, CheckOptions{
		CurrentVersion: "0.0.2",
		ManifestURL:    srv.URL + "/manifest.json",
		Platform:       "darwin/arm64",
	})
	if err != nil || chkSame.UpdateAvailable {
		t.Fatalf("expected UpdateAvailable=false at 0.0.2, got %+v err=%v", chkSame, err)
	}

	// 2. Apply when already up-to-date is a clean no-op.
	target := filepath.Join(t.TempDir(), "douyin-engine")
	if err := os.WriteFile(target, []byte("old-bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	noopRes, err := Apply(ctx, ApplyOptions{
		CheckOptions: CheckOptions{CurrentVersion: "0.0.2", ManifestURL: srv.URL + "/manifest.json", Platform: "darwin/arm64"},
		TargetPath:   target,
	})
	if err != nil || noopRes.Updated {
		t.Fatalf("expected no-op Apply when current, got %+v err=%v", noopRes, err)
	}

	// 3. Successful Apply replaces target atomically and returns Updated=true.
	applyRes, err := Apply(ctx, ApplyOptions{
		CheckOptions: CheckOptions{CurrentVersion: "0.0.1", ManifestURL: srv.URL + "/manifest.json", Platform: "darwin/arm64"},
		TargetPath:   target,
	})
	if err != nil || !applyRes.Updated || applyRes.Version != "0.0.2" || !applyRes.RestartRequired {
		t.Fatalf("unexpected Apply result: %+v err=%v", applyRes, err)
	}
	gotBin, err := os.ReadFile(target)
	if err != nil || !bytes.Equal(gotBin, newBinContent) {
		t.Fatalf("target binary content mismatch: got %q err=%v", string(gotBin), err)
	}

	// 4. Zip extraction works for windows/amd64 asset.
	winTarget := filepath.Join(t.TempDir(), "douyin-engine.exe")
	winRes, err := Apply(ctx, ApplyOptions{
		CheckOptions: CheckOptions{CurrentVersion: "0.0.1", ManifestURL: srv.URL + "/manifest.json", Platform: "windows/amd64"},
		TargetPath:   winTarget,
	})
	if err != nil || !winRes.Updated {
		t.Fatalf("windows zip Apply failed: %+v err=%v", winRes, err)
	}

	// 5. SHA-256 mismatch MUST reject and keep original binary untouched.
	manifest.Versions["0.0.2"].Assets["darwin/arm64"] = ManifestAsset{
		URL:    srv.URL + "/asset.tar.gz",
		SHA256: strings.Repeat("a", 64),
	}
	_, err = Apply(ctx, ApplyOptions{
		CheckOptions: CheckOptions{CurrentVersion: "0.0.1", ManifestURL: srv.URL + "/manifest.json", Platform: "darwin/arm64"},
		TargetPath:   target,
	})
	var uerr *Error
	if !errors.As(err, &uerr) || uerr.Code != "checksum_mismatch" {
		t.Fatalf("expected checksum_mismatch error, got %v", err)
	}

	// 6. Symlink binary in archive MUST be rejected.
	manifest.Versions["0.0.2"].Assets["darwin/arm64"] = ManifestAsset{
		URL:    srv.URL + "/symlink.tar.gz",
		SHA256: symlinkSHA,
	}
	_, err = Apply(ctx, ApplyOptions{
		CheckOptions: CheckOptions{CurrentVersion: "0.0.1", ManifestURL: srv.URL + "/manifest.json", Platform: "darwin/arm64"},
		TargetPath:   target,
	})
	if !errors.As(err, &uerr) || uerr.Code != "archive_invalid" {
		t.Fatalf("expected archive_invalid for symlink binary, got %v", err)
	}

	// 7. Non-loopback HTTP URL and URL with userinfo MUST be rejected.
	for _, badURL := range []string{
		"http://example.com/manifest.json",
		"https://user:pass@example.com/manifest.json",
		"file:///etc/passwd",
	} {
		if _, err := Check(ctx, CheckOptions{CurrentVersion: "0.0.1", ManifestURL: badURL}); !errors.As(err, &uerr) || uerr.Code != "invalid_argument" {
			t.Fatalf("expected invalid_argument for %q, got %v", badURL, err)
		}
	}
}

func TestM5_SemVerPrereleaseNumericPrecedence_AndZeroByteArchiveRejected(t *testing.T) {
	// 1. SemVer 2.0.0 §11.4 prerelease precedence checks.
	cases := []struct {
		a, b string
		want int
	}{
		{"0.1.0-beta.10", "0.1.0-beta.2", 1},
		{"0.1.0-beta.2", "0.1.0-beta.10", -1},
		{"0.1.0", "0.1.0-beta.10", 1},
		{"0.1.0-beta.10", "0.1.0", -1},
		{"0.1.0-1", "0.1.0-alpha", -1},
		{"0.1.0-alpha", "0.1.0-alpha.1", -1},
		{"0.1.0-beta.10", "0.1.0-beta.10", 0},
	}
	for _, tc := range cases {
		if got := CompareSemVer(tc.a, tc.b); got != tc.want {
			t.Fatalf("CompareSemVer(%q, %q) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
	}

	ctx := context.Background()
	validBin := []byte("#!/bin/sh\necho douyin-engine\n")
	validTar, validSHA := buildTarGzArchive(t, "douyin-engine", validBin, false)
	emptyTar, emptyTarSHA := buildTarGzArchive(t, "douyin-engine", nil, false)
	emptyZip, emptyZipSHA := buildZipArchive(t, "douyin-engine.exe", nil)

	var manifest EngineManifest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/manifest.json":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(manifest)
		case "/valid.tar.gz":
			_, _ = w.Write(validTar)
		case "/empty.tar.gz":
			_, _ = w.Write(emptyTar)
		case "/empty.zip":
			_, _ = w.Write(emptyZip)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	manifest = EngineManifest{
		SchemaVersion: 1,
		Channels:      map[string]string{"beta": "0.1.0-beta.2"},
		Versions: map[string]ManifestEntry{
			"0.1.0-beta.2": {
				Assets: map[string]ManifestAsset{
					"darwin/arm64": {URL: srv.URL + "/valid.tar.gz", SHA256: validSHA, Size: int64(len(validTar))},
				},
			},
			"0.1.0-beta.10": {
				Assets: map[string]ManifestAsset{
					"darwin/arm64": {URL: srv.URL + "/valid.tar.gz", SHA256: validSHA, Size: int64(len(validTar))},
				},
			},
		},
	}

	target := filepath.Join(t.TempDir(), "douyin-engine")
	orig := []byte("keep-beta-10")
	if err := os.WriteFile(target, orig, 0o755); err != nil {
		t.Fatal(err)
	}

	// 2. beta.10 MUST NOT downgrade to beta.2.
	noDown, err := Apply(ctx, ApplyOptions{
		CheckOptions: CheckOptions{
			CurrentVersion: "0.1.0-beta.10",
			Channel:        "beta",
			ManifestURL:    srv.URL + "/manifest.json",
			Platform:       "darwin/arm64",
		},
		TargetPath: target,
	})
	if err != nil || noDown.Updated {
		t.Fatalf("M5: expected no downgrade from beta.10 to beta.2, got %+v err=%v", noDown, err)
	}
	if got, _ := os.ReadFile(target); !bytes.Equal(got, orig) {
		t.Fatalf("M5: target modified during blocked downgrade: %q", string(got))
	}

	// 3. beta.2 MUST upgrade to beta.10.
	manifest.Channels["beta"] = "0.1.0-beta.10"
	upRes, err := Apply(ctx, ApplyOptions{
		CheckOptions: CheckOptions{
			CurrentVersion: "0.1.0-beta.2",
			Channel:        "beta",
			ManifestURL:    srv.URL + "/manifest.json",
			Platform:       "darwin/arm64",
		},
		TargetPath: target,
	})
	if err != nil || !upRes.Updated || upRes.Version != "0.1.0-beta.10" {
		t.Fatalf("M5: expected upgrade from beta.2 to beta.10, got %+v err=%v", upRes, err)
	}

	// 4. 0-byte extracted tar.gz and zip entries MUST be rejected with archive_invalid and leave target intact.
	manifest.Channels["latest"] = "0.2.0"
	manifest.Versions["0.2.0"] = ManifestEntry{
		Assets: map[string]ManifestAsset{
			"darwin/arm64":  {URL: srv.URL + "/empty.tar.gz", SHA256: emptyTarSHA, Size: int64(len(emptyTar))},
			"windows/amd64": {URL: srv.URL + "/empty.zip", SHA256: emptyZipSHA, Size: int64(len(emptyZip))},
		},
	}
	var uerr *Error
	if _, err := Apply(ctx, ApplyOptions{
		CheckOptions: CheckOptions{CurrentVersion: "0.1.0", ManifestURL: srv.URL + "/manifest.json", Platform: "darwin/arm64"},
		TargetPath:   target,
	}); !errors.As(err, &uerr) || uerr.Code != "archive_invalid" {
		t.Fatalf("M5: expected archive_invalid for 0-byte tar binary, got %v", err)
	}
	if got, _ := os.ReadFile(target); !bytes.Equal(got, validBin) {
		t.Fatalf("M5: target overwritten by 0-byte tar binary: %q", string(got))
	}
	if _, err := Apply(ctx, ApplyOptions{
		CheckOptions: CheckOptions{CurrentVersion: "0.1.0", ManifestURL: srv.URL + "/manifest.json", Platform: "windows/amd64"},
		TargetPath:   filepath.Join(t.TempDir(), "douyin-engine.exe"),
	}); !errors.As(err, &uerr) || uerr.Code != "archive_invalid" {
		t.Fatalf("M5: expected archive_invalid for 0-byte zip binary, got %v", err)
	}
}

func TestFetchManifest_404RetryAndCancel(t *testing.T) {
	if DefaultManifestURL != "https://github.com/vibeidle/morning-plugin-douyin/releases/download/engine-latest/engine-manifest.json" {
		t.Fatalf("unexpected DefaultManifestURL: %q", DefaultManifestURL)
	}

	origDelay := manifest404RetryDelay
	t.Cleanup(func() { manifest404RetryDelay = origDelay })

	validManifest := EngineManifest{
		SchemaVersion: 1,
		Channels:      map[string]string{"latest": "0.0.1"},
		Versions: map[string]ManifestEntry{
			"0.0.1": {
				Assets: map[string]ManifestAsset{
					"darwin/arm64": {URL: "https://example.com/a.tar.gz", SHA256: strings.Repeat("a", 64)},
				},
			},
		},
	}

	t.Run("404_then_200_succeeds", func(t *testing.T) {
		manifest404RetryDelay = 10 * time.Millisecond
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if attempts.Add(1) == 1 {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(validManifest)
		}))
		defer srv.Close()

		m, err := FetchManifest(context.Background(), srv.Client(), srv.URL+"/engine-manifest.json")
		if err != nil {
			t.Fatalf("expected retry on 404 to succeed, got err=%v", err)
		}
		if m.Channels["latest"] != "0.0.1" {
			t.Fatalf("unexpected manifest: %+v", m)
		}
		if got := attempts.Load(); got != 2 {
			t.Fatalf("expected 2 HTTP attempts, got %d", got)
		}
	})

	t.Run("404_then_404_returns_manifest_fetch_failed", func(t *testing.T) {
		manifest404RetryDelay = 10 * time.Millisecond
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			http.NotFound(w, r)
		}))
		defer srv.Close()

		_, err := FetchManifest(context.Background(), srv.Client(), srv.URL+"/engine-manifest.json")
		var uerr *Error
		if !errors.As(err, &uerr) || uerr.Code != "manifest_fetch_failed" {
			t.Fatalf("expected manifest_fetch_failed, got %v", err)
		}
		if got := attempts.Load(); got != 2 {
			t.Fatalf("expected 2 HTTP attempts (initial + 1 retry), got %d", got)
		}
	})

	t.Run("ctx_cancel_aborts_retry_wait_immediately", func(t *testing.T) {
		manifest404RetryDelay = 5 * time.Second
		var attempts atomic.Int32
		firstSeen := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if attempts.Add(1) == 1 {
				close(firstSeen)
			}
			http.NotFound(w, r)
		}))
		defer srv.Close()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() {
			<-firstSeen
			time.Sleep(20 * time.Millisecond)
			cancel()
		}()

		start := time.Now()
		_, err := FetchManifest(ctx, srv.Client(), srv.URL+"/engine-manifest.json")
		elapsed := time.Since(start)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("retry wait did not abort immediately on ctx cancel: elapsed=%v", elapsed)
		}
		if got := attempts.Load(); got != 1 {
			t.Fatalf("expected only 1 HTTP attempt when canceled during retry wait, got %d", got)
		}
	})
}

package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/vibeidle/morning-plugin-douyin/internal/accounts"
	"github.com/vibeidle/morning-plugin-douyin/internal/channel"
	"github.com/vibeidle/morning-plugin-douyin/internal/control"
	"github.com/vibeidle/morning-plugin-douyin/internal/store"
	synceng "github.com/vibeidle/morning-plugin-douyin/internal/sync"
)

// BenchmarkWave1_Status5x50k measures daemon `/v1/status` over 5 accounts × 50k messages + 2000 media files each.
func BenchmarkWave1_Status5x50k(b *testing.B) {
	ctx := context.Background()
	dataDir := b.TempDir()
	layout := accounts.NewLayout(dataDir)

	const (
		numAccounts = 5
		msgsPerAcc  = 50000
		mediaFiles  = 2000
	)

	accs := &accounts.AccountsFile{Accounts: make([]accounts.AccountEntry, 0, numAccounts)}
	sup := NewAccountSupervisor(ctx, globalOpts{
		DataDir:    dataDir,
		MorningURL: "http://127.0.0.1:1",
	})

	oldTime := time.Now().Add(-10 * time.Second)

	for a := 0; a < numAccounts; a++ {
		accID := fmt.Sprintf("dy_%04d", 1000+a)
		accs.Accounts = append(accs.Accounts, accounts.AccountEntry{
			ID:       accID,
			UID:      fmt.Sprintf("%d", 1000+a),
			Nickname: fmt.Sprintf("BenchUser%d", a),
			Enabled:  true,
		})
		if _, err := layout.EnsureAccountDirs(accID); err != nil {
			b.Fatalf("ensure dirs %s: %v", accID, err)
		}
		dbPath, err := layout.DBPath(accID)
		if err != nil {
			b.Fatal(err)
		}
		st, err := store.Open(dbPath)
		if err != nil {
			b.Fatalf("open db %s: %v", accID, err)
		}
		b.Cleanup(func() { _ = st.Close() })

		// Bulk insert 50,000 messages in a single transaction for fast benchmark setup.
		tx, err := st.DB().BeginTx(ctx, nil)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO conversations (conv_id, short_id, conv_type, peer_uid, last_message_time, updated_at) VALUES ('0:1:1000:2000', 100, 1, '2000', 1700000000000, 1700000000000)`); err != nil {
			_ = tx.Rollback()
			b.Fatal(err)
		}
		stmt, err := tx.PrepareContext(ctx, `
			INSERT INTO messages (server_id, conv_id, sender_uid, sender_sec_uid, created_at_us, timestamp_ms, version_ms, msg_type, visible, content, media_json)
			VALUES (?, '0:1:1000:2000', '2000', 'sec_2000', ?, ?, ?, 'text', 1, 'hello', '[]')
		`)
		if err != nil {
			_ = tx.Rollback()
			b.Fatal(err)
		}
		for m := 0; m < msgsPerAcc; m++ {
			ts := int64(1700000000000 + m)
			if _, err := stmt.ExecContext(ctx, fmt.Sprintf("m_%d_%06d", a, m), ts*1000, ts, ts); err != nil {
				_ = stmt.Close()
				_ = tx.Rollback()
				b.Fatal(err)
			}
		}
		_ = stmt.Close()
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}

		// Create 2,000 media files in mediaDir with mtime 10s in the past (steady-state daemon).
		mediaDir, err := layout.MediaDir(accID)
		if err != nil {
			b.Fatal(err)
		}
		payload := []byte("0123456789abcdef")
		for f := 0; f < mediaFiles; f++ {
			p := filepath.Join(mediaDir, fmt.Sprintf("file_%05d.jpg", f))
			if err := os.WriteFile(p, payload, 0o600); err != nil {
				b.Fatal(err)
			}
		}
		_ = os.Chtimes(mediaDir, oldTime, oldTime)

		app, err := channel.New(channel.Config{
			MorningURL: "http://127.0.0.1:1",
			AccountID:  accID,
			Store:      st,
			StateDir:   filepath.Join(dataDir, "accounts", accID),
			DataDir:    dataDir,
		})
		if err != nil {
			b.Fatal(err)
		}
		eng := synceng.NewEngine(synceng.Config{Store: st})
		sup.mu.Lock()
		sup.acctLocked(accID).runtime = &accountRuntime{
			entry: accs.Accounts[a],
			store: st,
			sync:  eng,
			app:   app,
		}
		sup.mu.Unlock()
	}

	if err := layout.SaveAccounts(0, accs); err != nil {
		b.Fatalf("save accounts: %v", err)
	}

	srv, err := control.StartServer(ctx, dataDir, sup)
	if err != nil {
		b.Fatalf("start control server: %v", err)
	}
	b.Cleanup(func() { _ = srv.Close() })
	client := control.NewClient(dataDir)

	// Warm up one call so caches are populated for steady-state measurement.
	if resp, err := client.Status(ctx); err != nil || resp.TotalMessages != numAccounts*msgsPerAcc {
		b.Fatalf("warmup status failed: resp=%+v err=%v", resp, err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp, err := client.Status(ctx)
		if err != nil {
			b.Fatal(err)
		}
		if resp.TotalMessages != numAccounts*msgsPerAcc {
			b.Fatalf("unexpected total messages: %d", resp.TotalMessages)
		}
	}
}

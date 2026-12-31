package accounts

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/vibeidle/morning-plugin-douyin/internal/auth"
	"github.com/vibeidle/morning-plugin-douyin/internal/fsutil"
)

const (
	AccountsFileName = "accounts.json"
	AccountsDirName  = "accounts"
	DirPerm          = 0o700
	FilePerm         = 0o600
)

var (
	ErrInvalidAccountID   = errors.New("accounts: invalid account ID")
	ErrAccountNotFound    = errors.New("accounts: account not found")
	ErrGenerationConflict = errors.New("accounts: accounts.json generation conflict")

	accountIDPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
)

// ValidateAccountID checks that id matches ^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$.
func ValidateAccountID(id string) error {
	if !accountIDPattern.MatchString(id) {
		return fmt.Errorf("%w: %q", ErrInvalidAccountID, id)
	}
	return nil
}

// AccountIDFromUID derives the canonical multi-account ID ("dy_" + uid).
func AccountIDFromUID(uid string) (string, error) {
	uid = strings.TrimSpace(uid)
	if uid == "" {
		return "", fmt.Errorf("%w: empty uid", ErrInvalidAccountID)
	}
	id := "dy_" + uid
	if err := ValidateAccountID(id); err != nil {
		return "", err
	}
	return id, nil
}

// DisplayName formats the canonical channel display name:
// label (if label != ""), else nickname (if nickname != ""), else "抖音".
func DisplayName(label, nickname string) string {
	if l := strings.TrimSpace(label); l != "" {
		return l
	}
	if n := strings.TrimSpace(nickname); n != "" {
		return n
	}
	return "抖音"
}

// AccountEntry represents one registered Douyin account in accounts.json.
type AccountEntry struct {
	ID        string    `json:"id"`
	UID       string    `json:"uid,omitempty"`
	SecUID    string    `json:"secUid,omitempty"`
	Nickname  string    `json:"nickname,omitempty"`
	UniqueID  string    `json:"uniqueId,omitempty"`
	Label     string    `json:"label,omitempty"`
	Enabled   bool      `json:"enabled"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// DisplayName returns the formatted display name for this account entry.
func (e AccountEntry) DisplayName() string {
	return DisplayName(e.Label, e.Nickname)
}

// AccountsFile is persisted atomically at <dataDir>/accounts.json (0600).
type AccountsFile struct {
	Generation int64          `json:"generation"`
	Accounts   []AccountEntry `json:"accounts"`
}

// FindByID locates an account entry by ID.
func (f *AccountsFile) FindByID(id string) (AccountEntry, int, bool) {
	if f == nil {
		return AccountEntry{}, -1, false
	}
	for i, a := range f.Accounts {
		if a.ID == id {
			return a, i, true
		}
	}
	return AccountEntry{}, -1, false
}

// FindByUID locates an account entry by bound Douyin UID.
func (f *AccountsFile) FindByUID(uid string) (AccountEntry, int, bool) {
	uid = strings.TrimSpace(uid)
	if f == nil || uid == "" {
		return AccountEntry{}, -1, false
	}
	for i, a := range f.Accounts {
		if a.UID != "" && a.UID == uid {
			return a, i, true
		}
	}
	return AccountEntry{}, -1, false
}

// Layout resolves all filesystem paths for the pure multi-account data directory layout.
type Layout struct {
	DataDir string
}

// NewLayout constructs a Layout rooted at dataDir.
func NewLayout(dataDir string) Layout {
	return Layout{DataDir: dataDir}
}

func (l Layout) AccountsFilePath() string {
	return filepath.Join(l.DataDir, AccountsFileName)
}

func (l Layout) AccountsDir() string {
	return filepath.Join(l.DataDir, AccountsDirName)
}

func (l Layout) AccountDir(accountID string) (string, error) {
	if err := ValidateAccountID(accountID); err != nil {
		return "", err
	}
	return filepath.Join(l.DataDir, AccountsDirName, accountID), nil
}

func (l Layout) CredentialsPath(accountID string) (string, error) {
	dir, err := l.AccountDir(accountID)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, auth.CredentialsFileName), nil
}

func (l Layout) DBPath(accountID string) (string, error) {
	dir, err := l.AccountDir(accountID)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "db", "douyin.db"), nil
}

func (l Layout) MediaDir(accountID string) (string, error) {
	dir, err := l.AccountDir(accountID)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "media"), nil
}

func (l Layout) StateDir(accountID string) (string, error) {
	dir, err := l.AccountDir(accountID)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "state"), nil
}

// EnsureRootDir creates <dataDir> and <dataDir>/accounts with 0700 permissions.
func (l Layout) EnsureRootDir() error {
	if err := auth.EnsureDataDir(l.DataDir); err != nil {
		return err
	}
	return auth.EnsureDataDir(l.AccountsDir())
}

// EnsureAccountDirs creates <dataDir>/accounts/<accountID>/{db,media,state} with 0700 permissions.
func (l Layout) EnsureAccountDirs(accountID string) (string, error) {
	dir, err := l.AccountDir(accountID)
	if err != nil {
		return "", err
	}
	if err := l.EnsureRootDir(); err != nil {
		return "", err
	}
	if err := auth.EnsureDataDir(dir); err != nil {
		return "", err
	}
	for _, sub := range []string{"db", "media", "state"} {
		if err := auth.EnsureDataDir(filepath.Join(dir, sub)); err != nil {
			return "", err
		}
	}
	return dir, nil
}

// AcquireAccountLock acquires the non-blocking exclusive <accountDir>/account.lock (0600).
func (l Layout) AcquireAccountLock(accountID string) (*auth.FileLock, error) {
	dir, err := l.EnsureAccountDirs(accountID)
	if err != nil {
		return nil, err
	}
	return auth.AcquireAccountLock(dir)
}

// LoadAccounts reads <dataDir>/accounts.json in strict read-only mode.
// Returns a zero-generation empty AccountsFile if accounts.json does not exist.
func (l Layout) LoadAccounts() (*AccountsFile, error) {
	raw, err := os.ReadFile(l.AccountsFilePath())
	if errors.Is(err, os.ErrNotExist) {
		return &AccountsFile{
			Generation: 0,
			Accounts:   []AccountEntry{},
		}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("accounts: read accounts.json: %w", err)
	}
	var cfg AccountsFile
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return nil, fmt.Errorf("accounts: decode accounts.json: %w", err)
	}
	if cfg.Accounts == nil {
		cfg.Accounts = []AccountEntry{}
	}
	return &cfg, nil
}

// SaveAccounts checks expectedGeneration against disk, increments generation by 1,
// and writes accounts.json atomically (0600 + fsync + rename + dir fsync).
func (l Layout) SaveAccounts(expectedGeneration int64, cfg *AccountsFile) error {
	if cfg == nil {
		return errors.New("accounts: nil accounts config")
	}
	current, err := l.LoadAccounts()
	if err != nil {
		return err
	}
	if current.Generation != expectedGeneration {
		return fmt.Errorf("%w: expected %d, found %d", ErrGenerationConflict, expectedGeneration, current.Generation)
	}
	if cfg.Accounts == nil {
		cfg.Accounts = []AccountEntry{}
	}
	cfg.Generation = expectedGeneration + 1
	raw, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return fmt.Errorf("accounts: encode accounts.json: %w", err)
	}
	raw = append(raw, '\n')
	return WriteAtomic(l.AccountsFilePath(), raw, FilePerm)
}

// WriteAtomic writes data to a temporary file in the target directory with perm,
// fsyncs it, atomically renames it onto path, and fsyncs the parent directory.
func WriteAtomic(path string, data []byte, perm os.FileMode) error {
	if err := fsutil.WriteFileAtomic(path, data, perm, "."+filepath.Base(path)+".tmp-*", true); err != nil {
		return fmt.Errorf("accounts: %w", err)
	}
	return nil
}

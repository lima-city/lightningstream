package config

import (
	"strings"
	"testing"
	"time"

	"github.com/PowerDNS/lightningstream/config/logger"
)

func TestEncryptionConfig_Validation(t *testing.T) {
	tests := []struct {
		name        string
		config      *Encryption
		enabled     bool
		wantErr     bool
		errContains string
	}{
		{
			name:    "nil encryption config",
			config:  nil,
			enabled: false,
			wantErr: false,
		},
		{
			name: "disabled encryption",
			config: &Encryption{
				Enabled: false,
			},
			enabled: false,
			wantErr: false,
		},
		{
			name: "enabled with valid passphrase",
			config: &Encryption{
				Enabled:          true,
				Passphrase:       "this-is-a-valid-passphrase-16+",
				AllowUnencrypted: boolPtr(true),
			},
			enabled: true,
			wantErr: false,
		},
		{
			name: "enabled without passphrase",
			config: &Encryption{
				Enabled:    true,
				Passphrase: "",
			},
			enabled:     true,
			wantErr:     true,
			errContains: "passphrase required",
		},
		{
			name: "enabled with short passphrase",
			config: &Encryption{
				Enabled:    true,
				Passphrase: "short",
			},
			enabled:     true,
			wantErr:     true,
			errContains: "at least 16 characters",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create minimal valid config with all required fields
			cfg := Config{
				Instance: "test",
				LMDBs: map[string]LMDB{
					"test": {
						Path: "/tmp/test.lmdb",
					},
				},
				Storage: Storage{
					Type:       "memory",
					Encryption: tt.config,
				},
				Log: logger.Config{
					Level:  "info",
					Format: "human",
				},
				LMDBPollInterval:            1 * time.Second,
				StoragePollInterval:         1 * time.Second,
				StorageRetryInterval:        1 * time.Second,
				StorageRetryCount:           1,
				MemoryDownloadedSnapshots:   1,
				MemoryDecompressedSnapshots: 1,
			}

			err := cfg.Check()
			if tt.wantErr {
				if err == nil {
					t.Errorf("Check() should return error")
				} else if !strings.Contains(err.Error(), tt.errContains) {
					t.Errorf("error should contain %q, got: %v", tt.errContains, err)
				}
			} else {
				if err != nil {
					t.Errorf("Check() unexpected error: %v", err)
				}
			}
		})
	}
}

func TestEncryptionConfig_String_MasksPassphrase(t *testing.T) {
	cfg := Config{
		Instance: "test",
		LMDBs: map[string]LMDB{
			"test": {
				Path: "/tmp/test.lmdb",
			},
		},
		Storage: Storage{
			Type: "memory",
			Encryption: &Encryption{
				Enabled:          true,
				Passphrase:       "super-secret-passphrase-32-chars!",
				AllowUnencrypted: boolPtr(true),
			},
		},
		Log: logger.Config{
			Level:  "info",
			Format: "human",
		},
		LMDBPollInterval:            1 * time.Second,
		StoragePollInterval:         1 * time.Second,
		StorageRetryInterval:        1 * time.Second,
		StorageRetryCount:           1,
		MemoryDownloadedSnapshots:   1,
		MemoryDecompressedSnapshots: 1,
	}

	str := cfg.String()
	if strings.Contains(str, "super-secret-passphrase") {
		t.Error("String() should mask the passphrase, but it appears in the output")
	}
	if !strings.Contains(str, "***") {
		t.Error("String() should replace passphrase with ***")
	}
}

func TestEncryptionConfig_GetAllowUnencrypted(t *testing.T) {
	tests := []struct {
		name   string
		enc    *Encryption
		want   bool
	}{
		{
			name: "nil encryption",
			enc:  nil,
			want: true,
		},
		{
			name: "nil AllowUnencrypted",
			enc:  &Encryption{},
			want: true,
		},
		{
			name: "explicit true",
			enc:  &Encryption{AllowUnencrypted: boolPtr(true)},
			want: true,
		},
		{
			name: "explicit false",
			enc:  &Encryption{AllowUnencrypted: boolPtr(false)},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.enc.GetAllowUnencrypted(); got != tt.want {
				t.Errorf("GetAllowUnencrypted() = %v, want %v", got, tt.want)
			}
		})
	}
}

func boolPtr(b bool) *bool {
	return &b
}

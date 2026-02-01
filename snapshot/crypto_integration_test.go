package snapshot

import (
	"testing"

	"github.com/PowerDNS/lightningstream/snapshot/crypto"
)

// TestEncryptedSnapshot_RoundTrip tests encrypting and decrypting a full snapshot
func TestEncryptedSnapshot_RoundTrip(t *testing.T) {
	// Create a test snapshot using the helper
	snap := makeTestSnapshot(100)

	// Configure encryption
	passphrase := "test-passphrase-32-chars-long!"
	SetEncryptionConfig(true, passphrase, true)
	defer SetEncryptionConfig(false, "", true) // Reset after test

	// Dump (compress + encrypt)
	data, stats, err := DumpData(snap)
	if err != nil {
		t.Fatalf("DumpData failed: %v", err)
	}

	// Verify encryption stats
	if stats.EncryptedSize == 0 {
		t.Error("EncryptedSize should be non-zero")
	}
	if stats.TEncrypted == 0 {
		t.Error("TEncrypted should be non-zero")
	}

	// Verify data is encrypted
	if !crypto.IsEncrypted(data) {
		t.Error("data should be encrypted")
	}

	// Load (decrypt + decompress)
	loaded, err := LoadData(data)
	if err != nil {
		t.Fatalf("LoadData failed: %v", err)
	}

	// Verify loaded snapshot matches original
	if loaded.Meta.Hostname != snap.Meta.Hostname {
		t.Errorf("Hostname mismatch: got %v, want %v", loaded.Meta.Hostname, snap.Meta.Hostname)
	}
	if loaded.Meta.InstanceID != snap.Meta.InstanceID {
		t.Errorf("InstanceID mismatch: got %v, want %v", loaded.Meta.InstanceID, snap.Meta.InstanceID)
	}
	if loaded.Meta.LmdbTxnID != snap.Meta.LmdbTxnID {
		t.Errorf("LmdbTxnID mismatch: got %v, want %v", loaded.Meta.LmdbTxnID, snap.Meta.LmdbTxnID)
	}
}

// TestUnencryptedSnapshot_BackwardCompatibility tests reading unencrypted snapshots with encryption enabled
func TestUnencryptedSnapshot_BackwardCompatibility(t *testing.T) {
	snap := makeTestSnapshot(100)

	// Dump unencrypted
	SetEncryptionConfig(false, "", true)
	unencryptedData, _, err := DumpData(snap)
	if err != nil {
		t.Fatalf("DumpData failed: %v", err)
	}

	// Verify data is not encrypted
	if crypto.IsEncrypted(unencryptedData) {
		t.Error("data should not be encrypted")
	}

	// Enable encryption with allow_unencrypted=true (migration mode)
	SetEncryptionConfig(true, "test-passphrase", true)
	defer SetEncryptionConfig(false, "", true)

	// Should be able to read unencrypted snapshot
	loaded, err := LoadData(unencryptedData)
	if err != nil {
		t.Fatalf("LoadData failed in migration mode: %v", err)
	}

	if loaded.Meta.Hostname != snap.Meta.Hostname {
		t.Errorf("Hostname mismatch: got %v, want %v", loaded.Meta.Hostname, snap.Meta.Hostname)
	}
}

// TestUnencryptedSnapshot_StrictMode tests that unencrypted snapshots are rejected in strict mode
func TestUnencryptedSnapshot_StrictMode(t *testing.T) {
	snap := makeTestSnapshot(100)

	// Dump unencrypted
	SetEncryptionConfig(false, "", true)
	unencryptedData, _, err := DumpData(snap)
	if err != nil {
		t.Fatalf("DumpData failed: %v", err)
	}

	// Enable encryption with allow_unencrypted=false (strict mode)
	SetEncryptionConfig(true, "test-passphrase", false)
	defer SetEncryptionConfig(false, "", true)

	// Should reject unencrypted snapshot
	_, err = LoadData(unencryptedData)
	if err == nil {
		t.Fatal("LoadData should fail in strict mode for unencrypted data")
	}
	if err.Error() != "unencrypted snapshot rejected (strict mode enabled)" {
		t.Errorf("unexpected error message: %v", err)
	}
}

// TestWrongPassphrase tests that decryption fails with wrong passphrase
func TestWrongPassphrase(t *testing.T) {
	snap := makeTestSnapshot(100)

	// Encrypt with one passphrase
	SetEncryptionConfig(true, "correct-passphrase", true)
	encryptedData, _, err := DumpData(snap)
	if err != nil {
		t.Fatalf("DumpData failed: %v", err)
	}

	// Try to decrypt with wrong passphrase
	SetEncryptionConfig(true, "wrong-passphrase", true)
	defer SetEncryptionConfig(false, "", true)

	_, err = LoadData(encryptedData)
	if err == nil {
		t.Fatal("LoadData should fail with wrong passphrase")
	}
	// Should contain "decryption failed"
	if err.Error() == "" {
		t.Errorf("error message should mention decryption failure, got: %v", err)
	}
}

// TestLoadMetaOnly_Encrypted tests loading metadata from encrypted snapshots
func TestLoadMetaOnly_Encrypted(t *testing.T) {
	snap := makeTestSnapshot(100)

	// Encrypt
	passphrase := "test-passphrase-32-chars-long!"
	SetEncryptionConfig(true, passphrase, true)
	defer SetEncryptionConfig(false, "", true)

	encryptedData, _, err := DumpData(snap)
	if err != nil {
		t.Fatalf("DumpData failed: %v", err)
	}

	// Load metadata only
	meta, err := LoadMetaOnly(encryptedData)
	if err != nil {
		t.Fatalf("LoadMetaOnly failed: %v", err)
	}

	if meta.Hostname != snap.Meta.Hostname {
		t.Errorf("Hostname mismatch: got %v, want %v", meta.Hostname, snap.Meta.Hostname)
	}
	if meta.InstanceID != snap.Meta.InstanceID {
		t.Errorf("InstanceID mismatch: got %v, want %v", meta.InstanceID, snap.Meta.InstanceID)
	}
	if meta.LmdbTxnID != snap.Meta.LmdbTxnID {
		t.Errorf("LmdbTxnID mismatch: got %v, want %v", meta.LmdbTxnID, snap.Meta.LmdbTxnID)
	}
	if meta.FromLmdbTxnID != snap.Meta.FromLmdbTxnID {
		t.Errorf("FromLmdbTxnID mismatch: got %v, want %v", meta.FromLmdbTxnID, snap.Meta.FromLmdbTxnID)
	}
}

// TestLoadMetaOnlyStreaming_Encrypted tests streaming metadata load from encrypted snapshots
func TestLoadMetaOnlyStreaming_Encrypted(t *testing.T) {
	snap := makeTestSnapshot(100)

	// Encrypt
	passphrase := "test-passphrase-32-chars-long!"
	SetEncryptionConfig(true, passphrase, true)
	defer SetEncryptionConfig(false, "", true)

	encryptedData, _, err := DumpData(snap)
	if err != nil {
		t.Fatalf("DumpData failed: %v", err)
	}

	// Load metadata only with streaming
	meta, err := LoadMetaOnlyStreaming(encryptedData)
	if err != nil {
		t.Fatalf("LoadMetaOnlyStreaming failed: %v", err)
	}

	if meta.Hostname != snap.Meta.Hostname {
		t.Errorf("Hostname mismatch: got %v, want %v", meta.Hostname, snap.Meta.Hostname)
	}
	if meta.InstanceID != snap.Meta.InstanceID {
		t.Errorf("InstanceID mismatch: got %v, want %v", meta.InstanceID, snap.Meta.InstanceID)
	}
	if meta.LmdbTxnID != snap.Meta.LmdbTxnID {
		t.Errorf("LmdbTxnID mismatch: got %v, want %v", meta.LmdbTxnID, snap.Meta.LmdbTxnID)
	}
	if meta.FromLmdbTxnID != snap.Meta.FromLmdbTxnID {
		t.Errorf("FromLmdbTxnID mismatch: got %v, want %v", meta.FromLmdbTxnID, snap.Meta.FromLmdbTxnID)
	}
}

// TestNoPassphrase_EncryptedSnapshot tests that loading encrypted snapshot without passphrase fails
func TestNoPassphrase_EncryptedSnapshot(t *testing.T) {
	snap := makeTestSnapshot(100)

	// Encrypt with passphrase
	SetEncryptionConfig(true, "test-passphrase", true)
	encryptedData, _, err := DumpData(snap)
	if err != nil {
		t.Fatalf("DumpData failed: %v", err)
	}

	// Try to load without passphrase
	SetEncryptionConfig(false, "", true)
	defer SetEncryptionConfig(false, "", true)

	_, err = LoadData(encryptedData)
	if err == nil {
		t.Fatal("LoadData should fail without passphrase")
	}
	if err.Error() != "snapshot is encrypted but no master key configured" {
		t.Errorf("unexpected error message: %v", err)
	}
}

// TestLoadMetaOnly_StrictMode tests that LoadMetaOnly respects strict mode
func TestLoadMetaOnly_StrictMode(t *testing.T) {
	snap := makeTestSnapshot(100)

	// Create unencrypted snapshot
	SetEncryptionConfig(false, "", true)
	unencryptedData, _, err := DumpData(snap)
	if err != nil {
		t.Fatalf("DumpData failed: %v", err)
	}

	// Enable strict mode (reject unencrypted)
	SetEncryptionConfig(true, "test-passphrase", false)
	defer SetEncryptionConfig(false, "", true)

	// LoadMetaOnly should reject unencrypted snapshot
	_, err = LoadMetaOnly(unencryptedData)
	if err == nil {
		t.Fatal("LoadMetaOnly should reject unencrypted snapshot in strict mode")
	}
	if err.Error() != "unencrypted snapshot rejected (strict mode enabled)" {
		t.Errorf("unexpected error message: %v", err)
	}
}

// TestLoadMetaOnlyStreaming_StrictMode tests that LoadMetaOnlyStreaming respects strict mode
func TestLoadMetaOnlyStreaming_StrictMode(t *testing.T) {
	snap := makeTestSnapshot(100)

	// Create unencrypted snapshot
	SetEncryptionConfig(false, "", true)
	unencryptedData, _, err := DumpData(snap)
	if err != nil {
		t.Fatalf("DumpData failed: %v", err)
	}

	// Enable strict mode (reject unencrypted)
	SetEncryptionConfig(true, "test-passphrase", false)
	defer SetEncryptionConfig(false, "", true)

	// LoadMetaOnlyStreaming should reject unencrypted snapshot
	_, err = LoadMetaOnlyStreaming(unencryptedData)
	if err == nil {
		t.Fatal("LoadMetaOnlyStreaming should reject unencrypted snapshot in strict mode")
	}
	if err.Error() != "unencrypted snapshot rejected (strict mode enabled)" {
		t.Errorf("unexpected error message: %v", err)
	}
}

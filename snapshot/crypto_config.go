package snapshot

import (
	"fmt"

	"github.com/PowerDNS/lightningstream/snapshot/crypto"
)

// CryptoConfig holds encryption configuration for snapshots
type CryptoConfig struct {
	// EncryptionEnabled determines if new snapshots should be encrypted
	EncryptionEnabled bool

	// MasterKey is the derived encryption key used for key wrapping
	// Derive this once at startup using crypto.DeriveKey(passphrase)
	MasterKey []byte

	// AllowUnencrypted determines if unencrypted snapshots can be read
	AllowUnencrypted bool
}

// DefaultCryptoConfig returns a config that allows reading all snapshots (encrypted and unencrypted)
// but doesn't encrypt new snapshots
func DefaultCryptoConfig() *CryptoConfig {
	return &CryptoConfig{
		EncryptionEnabled: false,
		MasterKey:         nil,
		AllowUnencrypted:  true,
	}
}

// NewCryptoConfig creates a new CryptoConfig with a pre-derived master key
// The master key should be derived once at startup using crypto.DeriveKey()
func NewCryptoConfig(encryptionEnabled bool, masterKey []byte, allowUnencrypted bool) (*CryptoConfig, error) {
	if encryptionEnabled && masterKey != nil && len(masterKey) != crypto.Argon2KeyLength {
		return nil, fmt.Errorf("master key must be %d bytes", crypto.Argon2KeyLength)
	}
	return &CryptoConfig{
		EncryptionEnabled: encryptionEnabled,
		MasterKey:         masterKey,
		AllowUnencrypted:  allowUnencrypted,
	}, nil
}

// NewCryptoConfigFromPassphrase creates a CryptoConfig and derives the master key from a passphrase
// This performs the expensive Argon2id derivation, so it should only be called once at startup
func NewCryptoConfigFromPassphrase(encryptionEnabled bool, passphrase string, allowUnencrypted bool) (*CryptoConfig, error) {
	if !encryptionEnabled {
		// Encryption disabled for writes, but we can still decrypt if passphrase is provided
		var masterKey []byte
		if passphrase != "" {
			var err error
			masterKey, err = crypto.DeriveKey(passphrase)
			if err != nil {
				return nil, fmt.Errorf("failed to derive master key: %w", err)
			}
		}
		return &CryptoConfig{
			EncryptionEnabled: false,
			MasterKey:         masterKey,
			AllowUnencrypted:  allowUnencrypted,
		}, nil
	}

	if passphrase == "" {
		return nil, fmt.Errorf("passphrase required when encryption is enabled")
	}

	// Derive master key from passphrase (expensive operation - only done once)
	masterKey, err := crypto.DeriveKey(passphrase)
	if err != nil {
		return nil, fmt.Errorf("failed to derive master key: %w", err)
	}

	return &CryptoConfig{
		EncryptionEnabled: encryptionEnabled,
		MasterKey:         masterKey,
		AllowUnencrypted:  allowUnencrypted,
	}, nil
}


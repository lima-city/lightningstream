package crypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/subtle"
	"encoding/binary"
	"fmt"

	"golang.org/x/crypto/argon2"
)

const (
	// MagicHeader identifies encrypted snapshots
	MagicHeader = "LSENC"
	// Version is the encryption format version (for backward compatibility - single encrypted block)
	Version byte = 1
	// VersionSplit is the version for split encryption (metadata + body)
	VersionSplit byte = 2
	// ReservedSize is space reserved for future use
	ReservedSize = 2

	// SaltSize is the size of the Argon2id salt
	SaltSize = 32
	// NonceSize is the size of the AES-GCM nonce
	NonceSize = 12

	// Argon2id parameters (OWASP recommended for memory-hard KDF)
	Argon2Time      = 3         // Number of iterations
	Argon2Memory    = 64 * 1024 // 64 MB memory cost
	Argon2Threads   = 4         // Number of threads
	Argon2KeyLength = 32        // AES-256 requires 32-byte key

	// WrappedKeySize is the size of the wrapped file key (32 byte key + 12 byte nonce + 16 byte auth tag)
	WrappedKeySize = 32 + NonceSize + 16

	// MetaSizeFieldSize is the size of the metadata size field (uint32)
	MetaSizeFieldSize = 4
)

// DeriveKey derives a 256-bit master key from a passphrase using Argon2id.
// This should be called once at startup and the result stored for reuse.
// Uses a fixed salt because:
// 1. The derived key is only used to wrap randomly-generated file keys
// 2. Each file key is unique and provides the actual encryption randomness
// 3. The passphrase should be strong enough on its own
func DeriveKey(passphrase string) ([]byte, error) {
	if passphrase == "" {
		return nil, fmt.Errorf("passphrase cannot be empty")
	}

	// Use a fixed salt for master key derivation
	// This is acceptable because the master key only wraps randomly-generated file keys
	salt := []byte("LightningStream-Master-Key-Salt-v1")
	if len(salt) < SaltSize {
		// Pad to SaltSize
		paddedSalt := make([]byte, SaltSize)
		copy(paddedSalt, salt)
		salt = paddedSalt
	}

	// Derive the master key using Argon2id
	// This is the expensive operation that we only want to do once
	key := argon2.IDKey([]byte(passphrase), salt, Argon2Time, Argon2Memory, Argon2Threads, Argon2KeyLength)
	return key, nil
}

// Encrypt encrypts data using a randomly generated file key,
// which is then encrypted with the provided master key.
// Format: [Magic][Version][Reserved][Wrapped File Key][Nonce][Ciphertext + Auth Tag]
func Encrypt(data []byte, masterKey []byte) ([]byte, error) {
	if len(masterKey) != Argon2KeyLength {
		return nil, fmt.Errorf("master key must be %d bytes", Argon2KeyLength)
	}

	// Generate a random file key for this specific snapshot
	fileKey := make([]byte, Argon2KeyLength)
	if _, err := rand.Read(fileKey); err != nil {
		return nil, fmt.Errorf("failed to generate file key: %w", err)
	}

	// Wrap (encrypt) the file key with the master key
	wrappedKey, err := wrapKey(fileKey, masterKey)
	if err != nil {
		return nil, fmt.Errorf("failed to wrap file key: %w", err)
	}

	// Encrypt the data with the file key
	ciphertext, nonce, err := encryptWithKey(data, fileKey)
	if err != nil {
		return nil, fmt.Errorf("failed to encrypt data: %w", err)
	}

	// Build encrypted file format
	result := make([]byte, 0, len(MagicHeader)+1+ReservedSize+len(wrappedKey)+NonceSize+len(ciphertext))
	result = append(result, []byte(MagicHeader)...)
	result = append(result, Version)
	result = append(result, make([]byte, ReservedSize)...)
	result = append(result, wrappedKey...)
	result = append(result, nonce...)
	result = append(result, ciphertext...)

	return result, nil
}

// Decrypt decrypts data that was encrypted with Encrypt or EncryptSplit.
// Automatically handles both Version 1 (single block) and Version 2 (split) formats.
// For Version 2, returns the concatenated metadata + body (caller must handle separation).
func Decrypt(encryptedData []byte, masterKey []byte) ([]byte, error) {
	if len(masterKey) != Argon2KeyLength {
		return nil, fmt.Errorf("master key must be %d bytes", Argon2KeyLength)
	}

	// Validate minimum size
	minSize := len(MagicHeader) + 1 + ReservedSize + WrappedKeySize + NonceSize
	if len(encryptedData) < minSize {
		return nil, fmt.Errorf("encrypted data too short: %d bytes (minimum %d)", len(encryptedData), minSize)
	}

	// Validate magic header
	if !IsEncrypted(encryptedData) {
		return nil, fmt.Errorf("invalid magic header")
	}

	// Check version
	version := encryptedData[len(MagicHeader)]

	switch version {
	case Version:
		// Version 1: Single encrypted block
		return decryptV1(encryptedData, masterKey)
	case VersionSplit:
		// Version 2: Split encryption - decrypt both parts and concatenate
		// Note: The caller (load.go) will handle separating and processing
		metadata, body, err := DecryptSplit(encryptedData, masterKey)
		if err != nil {
			return nil, err
		}
		// For backward compatibility with existing code, return concatenated data
		// The caller will need to handle this appropriately
		result := make([]byte, 0, len(metadata)+len(body))
		result = append(result, metadata...)
		result = append(result, body...)
		return result, nil
	default:
		return nil, fmt.Errorf("unsupported encryption version: %d", version)
	}
}

// decryptV1 decrypts Version 1 format (single encrypted block)
func decryptV1(encryptedData []byte, masterKey []byte) ([]byte, error) {
	// Parse header
	offset := len(MagicHeader)
	offset += 1 + ReservedSize // Skip version and reserved

	// Extract wrapped key
	wrappedKey := encryptedData[offset : offset+WrappedKeySize]
	offset += WrappedKeySize

	// Extract nonce
	nonce := encryptedData[offset : offset+NonceSize]
	offset += NonceSize

	// Extract ciphertext
	ciphertext := encryptedData[offset:]

	// Unwrap the file key
	fileKey, err := unwrapKey(wrappedKey, masterKey)
	if err != nil {
		return nil, fmt.Errorf("failed to unwrap file key - wrong passphrase or corrupted data: %w", err)
	}

	// Decrypt the data with the file key
	plaintext, err := decryptWithKey(ciphertext, fileKey, nonce)
	if err != nil {
		return nil, fmt.Errorf("decryption failed - corrupted data: %w", err)
	}

	return plaintext, nil
}

// IsEncrypted checks if data appears to be encrypted by checking the magic header.
// This is a constant-time comparison to prevent timing attacks.
func IsEncrypted(data []byte) bool {
	if len(data) < len(MagicHeader) {
		return false
	}
	return subtle.ConstantTimeCompare(data[:len(MagicHeader)], []byte(MagicHeader)) == 1
}

// wrapKey encrypts a key with a master key using AES-GCM
// Returns: encrypted key (with nonce prepended)
func wrapKey(key []byte, masterKey []byte) ([]byte, error) {
	block, err := aes.NewCipher(masterKey)
	if err != nil {
		return nil, fmt.Errorf("failed to create cipher: %w", err)
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("failed to create GCM: %w", err)
	}

	// Generate random nonce for key wrapping
	nonce := make([]byte, NonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("failed to generate nonce: %w", err)
	}

	// Encrypt the key
	ciphertext := gcm.Seal(nil, nonce, key, nil)

	// Prepend nonce to ciphertext
	result := make([]byte, 0, NonceSize+len(ciphertext))
	result = append(result, nonce...)
	result = append(result, ciphertext...)

	return result, nil
}

// unwrapKey decrypts a key that was encrypted with wrapKey
func unwrapKey(wrappedKey []byte, masterKey []byte) ([]byte, error) {
	if len(wrappedKey) < NonceSize {
		return nil, fmt.Errorf("wrapped key too short")
	}

	block, err := aes.NewCipher(masterKey)
	if err != nil {
		return nil, fmt.Errorf("failed to create cipher: %w", err)
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("failed to create GCM: %w", err)
	}

	// Extract nonce and ciphertext
	nonce := wrappedKey[:NonceSize]
	ciphertext := wrappedKey[NonceSize:]

	// Decrypt the key
	key, err := gcm.Open(nil, nonce, ciphertext, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to decrypt key: %w", err)
	}

	return key, nil
}

// encryptWithKey encrypts data with a given key using AES-GCM
// Returns ciphertext (without nonce) and nonce separately
func encryptWithKey(data []byte, key []byte) ([]byte, []byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create cipher: %w", err)
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create GCM: %w", err)
	}

	// Generate random nonce
	nonce := make([]byte, NonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return nil, nil, fmt.Errorf("failed to generate nonce: %w", err)
	}

	// Encrypt data
	ciphertext := gcm.Seal(nil, nonce, data, nil)

	return ciphertext, nonce, nil
}

// decryptWithKey decrypts data with a given key using AES-GCM
func decryptWithKey(ciphertext []byte, key []byte, nonce []byte) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("failed to create cipher: %w", err)
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("failed to create GCM: %w", err)
	}

	// Decrypt and verify auth tag
	plaintext, err := gcm.Open(nil, nonce, ciphertext, nil)
	if err != nil {
		return nil, fmt.Errorf("decryption failed: %w", err)
	}

	return plaintext, nil
}

// EncryptSplit encrypts metadata and body separately using different file keys.
// This enables efficient streaming by allowing metadata to be decrypted independently.
// Format (Version 2): [Magic][Version][Reserved][Wrapped Meta Key][Meta Size][Meta Nonce][Encrypted Meta + Auth][Wrapped Body Key][Body Nonce][Encrypted Body + Auth]
func EncryptSplit(metadata []byte, body []byte, masterKey []byte) ([]byte, error) {
	if len(masterKey) != Argon2KeyLength {
		return nil, fmt.Errorf("master key must be %d bytes", Argon2KeyLength)
	}

	// Generate random file keys for metadata and body
	metaKey := make([]byte, Argon2KeyLength)
	if _, err := rand.Read(metaKey); err != nil {
		return nil, fmt.Errorf("failed to generate meta key: %w", err)
	}
	bodyKey := make([]byte, Argon2KeyLength)
	if _, err := rand.Read(bodyKey); err != nil {
		return nil, fmt.Errorf("failed to generate body key: %w", err)
	}

	// Wrap both keys with the master key
	wrappedMetaKey, err := wrapKey(metaKey, masterKey)
	if err != nil {
		return nil, fmt.Errorf("failed to wrap meta key: %w", err)
	}
	wrappedBodyKey, err := wrapKey(bodyKey, masterKey)
	if err != nil {
		return nil, fmt.Errorf("failed to wrap body key: %w", err)
	}

	// Encrypt metadata and body
	metaCiphertext, metaNonce, err := encryptWithKey(metadata, metaKey)
	if err != nil {
		return nil, fmt.Errorf("failed to encrypt metadata: %w", err)
	}
	bodyCiphertext, bodyNonce, err := encryptWithKey(body, bodyKey)
	if err != nil {
		return nil, fmt.Errorf("failed to encrypt body: %w", err)
	}

	// Build encrypted file format
	// Header: Magic(5) + Version(1) + Reserved(2) = 8 bytes
	// Meta block: WrappedKey(60) + Size(4) + Nonce(12) + Ciphertext(variable)
	// Body block: WrappedKey(60) + Nonce(12) + Ciphertext(variable)
	totalSize := len(MagicHeader) + 1 + ReservedSize +
		WrappedKeySize + MetaSizeFieldSize + NonceSize + len(metaCiphertext) +
		WrappedKeySize + NonceSize + len(bodyCiphertext)

	result := make([]byte, 0, totalSize)

	// Write header
	result = append(result, []byte(MagicHeader)...)
	result = append(result, VersionSplit)
	result = append(result, make([]byte, ReservedSize)...)

	// Write metadata block
	result = append(result, wrappedMetaKey...)
	metaSize := make([]byte, MetaSizeFieldSize)
	binary.LittleEndian.PutUint32(metaSize, uint32(len(metaCiphertext)))
	result = append(result, metaSize...)
	result = append(result, metaNonce...)
	result = append(result, metaCiphertext...)

	// Write body block
	result = append(result, wrappedBodyKey...)
	result = append(result, bodyNonce...)
	result = append(result, bodyCiphertext...)

	return result, nil
}

// DecryptMetadataOnly decrypts only the metadata block from a split-encrypted snapshot.
// This is efficient for streaming scenarios where you only need metadata.
// Returns an error if the data is not Version 2 (split encryption).
func DecryptMetadataOnly(encryptedData []byte, masterKey []byte) ([]byte, error) {
	if len(masterKey) != Argon2KeyLength {
		return nil, fmt.Errorf("master key must be %d bytes", Argon2KeyLength)
	}

	// Validate minimum size for header + meta block
	minSize := len(MagicHeader) + 1 + ReservedSize + WrappedKeySize + MetaSizeFieldSize + NonceSize
	if len(encryptedData) < minSize {
		return nil, fmt.Errorf("encrypted data too short: %d bytes (minimum %d)", len(encryptedData), minSize)
	}

	// Validate magic header
	if !IsEncrypted(encryptedData) {
		return nil, fmt.Errorf("invalid magic header")
	}

	// Parse header
	offset := len(MagicHeader)
	version := encryptedData[offset]
	offset += 1 + ReservedSize

	if version != VersionSplit {
		return nil, fmt.Errorf("DecryptMetadataOnly requires version %d (split encryption), got version %d", VersionSplit, version)
	}

	// Extract wrapped meta key
	wrappedMetaKey := encryptedData[offset : offset+WrappedKeySize]
	offset += WrappedKeySize

	// Extract metadata size
	metaSize := binary.LittleEndian.Uint32(encryptedData[offset : offset+MetaSizeFieldSize])
	offset += MetaSizeFieldSize

	// Extract meta nonce
	metaNonce := encryptedData[offset : offset+NonceSize]
	offset += NonceSize

	// Validate we have enough data for the metadata ciphertext
	if len(encryptedData) < offset+int(metaSize) {
		return nil, fmt.Errorf("encrypted data truncated: expected %d bytes for metadata", metaSize)
	}

	// Extract meta ciphertext
	metaCiphertext := encryptedData[offset : offset+int(metaSize)]

	// Unwrap the meta key
	metaKey, err := unwrapKey(wrappedMetaKey, masterKey)
	if err != nil {
		return nil, fmt.Errorf("failed to unwrap meta key - wrong passphrase or corrupted data: %w", err)
	}

	// Decrypt the metadata
	metadata, err := decryptWithKey(metaCiphertext, metaKey, metaNonce)
	if err != nil {
		return nil, fmt.Errorf("failed to decrypt metadata: %w", err)
	}

	return metadata, nil
}

// DecryptSplit decrypts both metadata and body from a split-encrypted snapshot.
// Returns (metadata, body, error).
func DecryptSplit(encryptedData []byte, masterKey []byte) ([]byte, []byte, error) {
	if len(masterKey) != Argon2KeyLength {
		return nil, nil, fmt.Errorf("master key must be %d bytes", Argon2KeyLength)
	}

	// Validate minimum size
	minSize := len(MagicHeader) + 1 + ReservedSize +
		WrappedKeySize + MetaSizeFieldSize + NonceSize +
		WrappedKeySize + NonceSize
	if len(encryptedData) < minSize {
		return nil, nil, fmt.Errorf("encrypted data too short: %d bytes (minimum %d)", len(encryptedData), minSize)
	}

	// Validate magic header
	if !IsEncrypted(encryptedData) {
		return nil, nil, fmt.Errorf("invalid magic header")
	}

	// Parse header
	offset := len(MagicHeader)
	version := encryptedData[offset]
	offset += 1 + ReservedSize

	if version != VersionSplit {
		return nil, nil, fmt.Errorf("unsupported encryption version: %d", version)
	}

	// Extract wrapped meta key
	wrappedMetaKey := encryptedData[offset : offset+WrappedKeySize]
	offset += WrappedKeySize

	// Extract metadata size
	metaSize := binary.LittleEndian.Uint32(encryptedData[offset : offset+MetaSizeFieldSize])
	offset += MetaSizeFieldSize

	// Extract meta nonce
	metaNonce := encryptedData[offset : offset+NonceSize]
	offset += NonceSize

	// Extract meta ciphertext
	if len(encryptedData) < offset+int(metaSize) {
		return nil, nil, fmt.Errorf("encrypted data truncated: expected %d bytes for metadata", metaSize)
	}
	metaCiphertext := encryptedData[offset : offset+int(metaSize)]
	offset += int(metaSize)

	// Extract wrapped body key
	if len(encryptedData) < offset+WrappedKeySize {
		return nil, nil, fmt.Errorf("encrypted data truncated: missing body key")
	}
	wrappedBodyKey := encryptedData[offset : offset+WrappedKeySize]
	offset += WrappedKeySize

	// Extract body nonce
	if len(encryptedData) < offset+NonceSize {
		return nil, nil, fmt.Errorf("encrypted data truncated: missing body nonce")
	}
	bodyNonce := encryptedData[offset : offset+NonceSize]
	offset += NonceSize

	// Extract body ciphertext
	bodyCiphertext := encryptedData[offset:]

	// Unwrap both keys
	metaKey, err := unwrapKey(wrappedMetaKey, masterKey)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to unwrap meta key - wrong passphrase or corrupted data: %w", err)
	}
	bodyKey, err := unwrapKey(wrappedBodyKey, masterKey)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to unwrap body key - wrong passphrase or corrupted data: %w", err)
	}

	// Decrypt metadata and body
	metadata, err := decryptWithKey(metaCiphertext, metaKey, metaNonce)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to decrypt metadata: %w", err)
	}
	body, err := decryptWithKey(bodyCiphertext, bodyKey, bodyNonce)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to decrypt body: %w", err)
	}

	return metadata, body, nil
}

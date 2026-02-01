package crypto

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"strings"
	"testing"
)

func TestEncryptDecrypt_RoundTrip(t *testing.T) {
	tests := []struct {
		name       string
		data       []byte
		passphrase string
	}{
		{
			name:       "small data",
			data:       []byte("Hello, World!"),
			passphrase: "test-passphrase-16ch",
		},
		{
			name:       "empty data",
			data:       []byte{},
			passphrase: "test-passphrase-16ch",
		},
		{
			name:       "large data",
			data:       make([]byte, 10*1024*1024), // 10 MB
			passphrase: "test-passphrase-16ch",
		},
		{
			name:       "long passphrase",
			data:       []byte("test data"),
			passphrase: strings.Repeat("a", 128),
		},
		{
			name:       "special characters in passphrase",
			data:       []byte("test data"),
			passphrase: "p@$$w0rd!#$%^&*()",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Fill large data with random content
			if len(tt.data) > 1024 {
				if _, err := rand.Read(tt.data); err != nil {
					t.Fatalf("failed to generate random data: %v", err)
				}
			}

			// Derive master key from passphrase
			masterKey, err := DeriveKey(tt.passphrase)
			if err != nil {
				t.Fatalf("DeriveKey() error = %v", err)
			}

			// Encrypt
			encrypted, err := Encrypt(tt.data, masterKey)
			if err != nil {
				t.Fatalf("Encrypt() error = %v", err)
			}

			// Verify magic header
			if !IsEncrypted(encrypted) {
				t.Error("IsEncrypted() = false, want true")
			}

			// Decrypt
			decrypted, err := Decrypt(encrypted, masterKey)
			if err != nil {
				t.Fatalf("Decrypt() error = %v", err)
			}

			// Verify decrypted data matches original
			if !bytes.Equal(decrypted, tt.data) {
				t.Errorf("decrypted data does not match original")
			}
		})
	}
}

func TestDecrypt_WrongPassphrase(t *testing.T) {
	data := []byte("secret data")
	correctPass := "correct-passphrase-16"
	wrongPass := "wrong-passphrase-16ch"

	correctKey, err := DeriveKey(correctPass)
	if err != nil {
		t.Fatalf("DeriveKey() error = %v", err)
	}
	wrongKey, err := DeriveKey(wrongPass)
	if err != nil {
		t.Fatalf("DeriveKey() error = %v", err)
	}

	encrypted, err := Encrypt(data, correctKey)
	if err != nil {
		t.Fatalf("Encrypt() error = %v", err)
	}

	_, err = Decrypt(encrypted, wrongKey)
	if err == nil {
		t.Error("Decrypt() with wrong key should fail")
	}
}

func TestDeriveKey_EmptyPassphrase(t *testing.T) {
	_, err := DeriveKey("")
	if err == nil {
		t.Error("DeriveKey() with empty passphrase should fail")
	}
}

func TestEncrypt_InvalidKey(t *testing.T) {
	data := []byte("test data")
	invalidKey := []byte("short")
	_, err := Encrypt(data, invalidKey)
	if err == nil {
		t.Error("Encrypt() with invalid key length should fail")
	}
}

func TestDecrypt_InvalidData(t *testing.T) {
	passphrase := "test-passphrase-16ch"
	masterKey, err := DeriveKey(passphrase)
	if err != nil {
		t.Fatalf("DeriveKey() error = %v", err)
	}

	tests := []struct {
		name string
		data []byte
	}{
		{
			name: "too short",
			data: []byte("short"),
		},
		{
			name: "wrong magic header",
			data: append([]byte("WRONG"), make([]byte, 100)...),
		},
		{
			name: "corrupted data",
			data: func() []byte {
				encrypted, _ := Encrypt([]byte("test"), masterKey)
				// Corrupt some bytes in the middle
				if len(encrypted) > 70 {
					encrypted[70] ^= 0xFF
				}
				return encrypted
			}(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Decrypt(tt.data, masterKey)
			if err == nil {
				t.Error("Decrypt() should fail for invalid data")
			}
		})
	}
}

func TestIsEncrypted(t *testing.T) {
	masterKey, _ := DeriveKey("test-passphrase")

	tests := []struct {
		name string
		data []byte
		want bool
	}{
		{
			name: "encrypted data",
			data: func() []byte {
				encrypted, _ := Encrypt([]byte("test"), masterKey)
				return encrypted
			}(),
			want: true,
		},
		{
			name: "unencrypted data",
			data: []byte("plain text data"),
			want: false,
		},
		{
			name: "empty data",
			data: []byte{},
			want: false,
		},
		{
			name: "too short",
			data: []byte("LSE"),
			want: false,
		},
		{
			name: "wrong magic",
			data: []byte("WRONG header"),
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsEncrypted(tt.data); got != tt.want {
				t.Errorf("IsEncrypted() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestEncrypt_Randomness(t *testing.T) {
	// Verify that encrypting the same data twice produces different ciphertexts
	// (due to random file keys and nonces)
	data := []byte("test data")
	passphrase := "test-passphrase-16ch"

	masterKey, err := DeriveKey(passphrase)
	if err != nil {
		t.Fatalf("DeriveKey() error = %v", err)
	}

	encrypted1, err := Encrypt(data, masterKey)
	if err != nil {
		t.Fatalf("Encrypt() error = %v", err)
	}

	encrypted2, err := Encrypt(data, masterKey)
	if err != nil {
		t.Fatalf("Encrypt() error = %v", err)
	}

	if bytes.Equal(encrypted1, encrypted2) {
		t.Error("encrypting same data twice should produce different ciphertexts")
	}

	// Both should decrypt correctly
	decrypted1, err := Decrypt(encrypted1, masterKey)
	if err != nil {
		t.Fatalf("Decrypt() encrypted1 error = %v", err)
	}
	if !bytes.Equal(decrypted1, data) {
		t.Error("decrypted1 does not match original")
	}

	decrypted2, err := Decrypt(encrypted2, masterKey)
	if err != nil {
		t.Fatalf("Decrypt() encrypted2 error = %v", err)
	}
	if !bytes.Equal(decrypted2, data) {
		t.Error("decrypted2 does not match original")
	}
}

func TestDecrypt_UnsupportedVersion(t *testing.T) {
	data := []byte("test data")
	passphrase := "test-passphrase-16ch"

	masterKey, err := DeriveKey(passphrase)
	if err != nil {
		t.Fatalf("DeriveKey() error = %v", err)
	}

	encrypted, err := Encrypt(data, masterKey)
	if err != nil {
		t.Fatalf("Encrypt() error = %v", err)
	}

	// Change version to unsupported value
	encrypted[len(MagicHeader)] = 99

	_, err = Decrypt(encrypted, masterKey)
	if err == nil {
		t.Error("Decrypt() should fail for unsupported version")
	}
	if !strings.Contains(err.Error(), "unsupported encryption version") {
		t.Errorf("error should mention unsupported version, got: %v", err)
	}
}

func BenchmarkEncrypt(b *testing.B) {
	sizes := []int{
		1024,             // 1 KB
		1024 * 1024,      // 1 MB
		10 * 1024 * 1024, // 10 MB
	}

	for _, size := range sizes {
		b.Run(formatSize(size), func(b *testing.B) {
			data := make([]byte, size)
			if _, err := rand.Read(data); err != nil {
				b.Fatal(err)
			}
			passphrase := "benchmark-passphrase-32-chars!!"
			masterKey, err := DeriveKey(passphrase)
			if err != nil {
				b.Fatal(err)
			}

			b.ResetTimer()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_, err := Encrypt(data, masterKey)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.SetBytes(int64(size))
		})
	}
}

func BenchmarkDecrypt(b *testing.B) {
	sizes := []int{
		1024,             // 1 KB
		1024 * 1024,      // 1 MB
		10 * 1024 * 1024, // 10 MB
	}

	for _, size := range sizes {
		b.Run(formatSize(size), func(b *testing.B) {
			data := make([]byte, size)
			if _, err := rand.Read(data); err != nil {
				b.Fatal(err)
			}
			passphrase := "benchmark-passphrase-32-chars!!"
			masterKey, err := DeriveKey(passphrase)
			if err != nil {
				b.Fatal(err)
			}

			encrypted, err := Encrypt(data, masterKey)
			if err != nil {
				b.Fatal(err)
			}

			b.ResetTimer()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_, err := Decrypt(encrypted, masterKey)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.SetBytes(int64(size))
		})
	}
}

func formatSize(bytes int) string {
	const (
		KB = 1024
		MB = KB * 1024
	)
	switch {
	case bytes >= MB:
		return fmt.Sprintf("%dMB", bytes/MB)
	case bytes >= KB:
		return fmt.Sprintf("%dKB", bytes/KB)
	default:
		return fmt.Sprintf("%dB", bytes)
	}
}

func TestEncryptSplit_DecryptMetadataOnly(t *testing.T) {
	passphrase := "test-passphrase-32-chars-long!!"
	masterKey, err := DeriveKey(passphrase)
	if err != nil {
		t.Fatalf("DeriveKey() error = %v", err)
	}

	metadata := []byte("This is metadata content")
	body := []byte("This is the large body content that we don't want to load when only reading metadata")

	// Encrypt with split format
	encrypted, err := EncryptSplit(metadata, body, masterKey)
	if err != nil {
		t.Fatalf("EncryptSplit() error = %v", err)
	}

	// Verify it's encrypted
	if !IsEncrypted(encrypted) {
		t.Error("IsEncrypted() = false, want true")
	}

	// Decrypt metadata only (should not load body)
	decryptedMeta, err := DecryptMetadataOnly(encrypted, masterKey)
	if err != nil {
		t.Fatalf("DecryptMetadataOnly() error = %v", err)
	}

	if !bytes.Equal(decryptedMeta, metadata) {
		t.Errorf("decrypted metadata does not match original")
	}

	// Decrypt full (both metadata and body)
	decryptedMeta2, decryptedBody, err := DecryptSplit(encrypted, masterKey)
	if err != nil {
		t.Fatalf("DecryptSplit() error = %v", err)
	}

	if !bytes.Equal(decryptedMeta2, metadata) {
		t.Errorf("DecryptSplit metadata does not match original")
	}
	if !bytes.Equal(decryptedBody, body) {
		t.Errorf("DecryptSplit body does not match original")
	}
}

func TestEncryptSplit_WrongPassphrase(t *testing.T) {
	correctPass := "correct-passphrase-32-chars-!"
	wrongPass := "wrong-passphrase-32-chars-!!"

	correctKey, err := DeriveKey(correctPass)
	if err != nil {
		t.Fatalf("DeriveKey() error = %v", err)
	}
	wrongKey, err := DeriveKey(wrongPass)
	if err != nil {
		t.Fatalf("DeriveKey() error = %v", err)
	}

	metadata := []byte("metadata")
	body := []byte("body")

	encrypted, err := EncryptSplit(metadata, body, correctKey)
	if err != nil {
		t.Fatalf("EncryptSplit() error = %v", err)
	}

	// Try to decrypt with wrong key
	_, err = DecryptMetadataOnly(encrypted, wrongKey)
	if err == nil {
		t.Error("DecryptMetadataOnly() with wrong key should fail")
	}

	_, _, err = DecryptSplit(encrypted, wrongKey)
	if err == nil {
		t.Error("DecryptSplit() with wrong key should fail")
	}
}

func TestDecryptMetadataOnly_RequiresVersion2(t *testing.T) {
	passphrase := "test-passphrase-32-chars-long!!"
	masterKey, err := DeriveKey(passphrase)
	if err != nil {
		t.Fatalf("DeriveKey() error = %v", err)
	}

	data := []byte("test data")

	// Encrypt with Version 1 (single block)
	encryptedV1, err := Encrypt(data, masterKey)
	if err != nil {
		t.Fatalf("Encrypt() error = %v", err)
	}

	// Try to decrypt metadata only from V1 - should fail
	_, err = DecryptMetadataOnly(encryptedV1, masterKey)
	if err == nil {
		t.Error("DecryptMetadataOnly() on V1 data should fail")
	}
	if !strings.Contains(err.Error(), "requires version 2") {
		t.Errorf("error should mention version requirement, got: %v", err)
	}
}

func TestEncryptSplit_LargeData(t *testing.T) {
	passphrase := "test-passphrase-32-chars-long!!"
	masterKey, err := DeriveKey(passphrase)
	if err != nil {
		t.Fatalf("DeriveKey() error = %v", err)
	}

	// Small metadata, large body (simulating real snapshot scenario)
	metadata := make([]byte, 1024)        // 1 KB metadata
	body := make([]byte, 10*1024*1024)   // 10 MB body
	if _, err := rand.Read(metadata); err != nil {
		t.Fatal(err)
	}
	if _, err := rand.Read(body); err != nil {
		t.Fatal(err)
	}

	// Encrypt
	encrypted, err := EncryptSplit(metadata, body, masterKey)
	if err != nil {
		t.Fatalf("EncryptSplit() error = %v", err)
	}

	// Decrypt metadata only - should be fast and memory-efficient
	decryptedMeta, err := DecryptMetadataOnly(encrypted, masterKey)
	if err != nil {
		t.Fatalf("DecryptMetadataOnly() error = %v", err)
	}

	if !bytes.Equal(decryptedMeta, metadata) {
		t.Errorf("decrypted metadata does not match original")
	}

	// Full decrypt
	decryptedMeta2, decryptedBody, err := DecryptSplit(encrypted, masterKey)
	if err != nil {
		t.Fatalf("DecryptSplit() error = %v", err)
	}

	if !bytes.Equal(decryptedMeta2, metadata) {
		t.Errorf("DecryptSplit metadata does not match original")
	}
	if !bytes.Equal(decryptedBody, body) {
		t.Errorf("DecryptSplit body does not match original")
	}
}

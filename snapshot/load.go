package snapshot

import (
	"bytes"
	"fmt"
	"io"
	"time"

	"github.com/CrowdStrike/csproto"
	"github.com/PowerDNS/lightningstream/snapshot/crypto"
	"github.com/c2h5oh/datasize"
	"github.com/klauspost/compress/gzip"
)

// Global encryption configuration (set by main command)
// Deprecated: Use CryptoConfig passed to functions instead
var (
	globalCryptoConfig *CryptoConfig = DefaultCryptoConfig()
)

// SetEncryptionConfig configures snapshot encryption globally.
// Deprecated: This uses global mutable state. Prefer passing CryptoConfig to functions directly.
// This function is maintained for backward compatibility with existing code.
// The passphrase is immediately derived into a master key (expensive operation).
func SetEncryptionConfig(enabled bool, passphrase string, allowUnenc bool) {
	var err error
	globalCryptoConfig, err = NewCryptoConfigFromPassphrase(enabled, passphrase, allowUnenc)
	if err != nil {
		// This shouldn't happen in practice, but if it does, fall back to default
		globalCryptoConfig = DefaultCryptoConfig()
	}
}

// GetGlobalCryptoConfig returns a CryptoConfig based on the current global state
func GetGlobalCryptoConfig() *CryptoConfig {
	return globalCryptoConfig
}

// LoadData loads snapshot file contents that are gzipped protobufs.
// If encryption is configured, it will decrypt the data first.
// Uses global encryption configuration set by SetEncryptionConfig.
func LoadData(data []byte) (*Snapshot, error) {
	return LoadDataWithConfig(data, GetGlobalCryptoConfig())
}

// LoadDataWithConfig loads snapshot file contents that are gzipped protobufs.
// If encryption is configured in the provided config, it will decrypt the data first.
// Supports both Version 1 (single block) and Version 2 (split metadata/body) encryption.
func LoadDataWithConfig(data []byte, cfg *CryptoConfig) (*Snapshot, error) {
	if cfg == nil {
		cfg = DefaultCryptoConfig()
	}

	var err error

	// Check if data is encrypted
	isEnc := crypto.IsEncrypted(data)

	if isEnc {
		// Decrypt if encrypted
		if cfg.MasterKey == nil {
			return nil, fmt.Errorf("snapshot is encrypted but no master key configured")
		}

		// Check version to determine which decryption method to use
		if len(data) > len(crypto.MagicHeader) {
			version := data[len(crypto.MagicHeader)]
			if version == crypto.VersionSplit {
				// Version 2: Split encryption - decrypt and decompress separately
				return loadDataSplit(data, cfg)
			}
		}

		// Version 1: Single block encryption
		data, err = crypto.Decrypt(data, cfg.MasterKey)
		if err != nil {
			return nil, fmt.Errorf("failed to decrypt snapshot: %w", err)
		}
	} else {
		// Unencrypted snapshot
		if !cfg.AllowUnencrypted {
			return nil, fmt.Errorf("unencrypted snapshot rejected (strict mode enabled)")
		}
	}

	// Uncompress (for unencrypted or V1 encrypted)
	dataReader := bytes.NewReader(data)
	g, err := gzip.NewReader(dataReader)
	if err != nil {
		return nil, err
	}
	// For buffer sizing, assume 1:10 best case compression. Better to overestimate
	// than to underestimate the size needed, because reallocs are expensive.
	pbBuf := bytes.NewBuffer(make([]byte, 0, 10*len(data)))
	//pbData, err := io.ReadAll(g)
	_, err = io.Copy(pbBuf, g)
	if err != nil {
		return nil, err
	}
	pbData := pbBuf.Bytes()
	if err := g.Close(); err != nil {
		return nil, err
	}

	// Load protobuf
	msg := new(Snapshot)
	if err := msg.Unmarshal(pbData); err != nil {
		return nil, err
	}

	return msg, nil
}

// loadDataSplit loads a Version 2 split-encrypted snapshot
func loadDataSplit(data []byte, cfg *CryptoConfig) (*Snapshot, error) {
	// Decrypt both metadata and body
	compressedMeta, compressedBody, err := crypto.DecryptSplit(data, cfg.MasterKey)
	if err != nil {
		return nil, fmt.Errorf("failed to decrypt split snapshot: %w", err)
	}

	// Decompress metadata
	metaReader := bytes.NewReader(compressedMeta)
	metaGz, err := gzip.NewReader(metaReader)
	if err != nil {
		return nil, fmt.Errorf("failed to decompress metadata: %w", err)
	}
	metaPbBuf := bytes.NewBuffer(make([]byte, 0, 10*len(compressedMeta)))
	if _, err = io.Copy(metaPbBuf, metaGz); err != nil {
		return nil, fmt.Errorf("failed to read metadata: %w", err)
	}
	if err = metaGz.Close(); err != nil {
		return nil, fmt.Errorf("failed to close metadata reader: %w", err)
	}

	// Decompress body
	bodyReader := bytes.NewReader(compressedBody)
	bodyGz, err := gzip.NewReader(bodyReader)
	if err != nil {
		return nil, fmt.Errorf("failed to decompress body: %w", err)
	}
	bodyPbBuf := bytes.NewBuffer(make([]byte, 0, 10*len(compressedBody)))
	if _, err = io.Copy(bodyPbBuf, bodyGz); err != nil {
		return nil, fmt.Errorf("failed to read body: %w", err)
	}
	if err = bodyGz.Close(); err != nil {
		return nil, fmt.Errorf("failed to close body reader: %w", err)
	}

	// Parse metadata snapshot
	metaSnapshot := new(Snapshot)
	if err := metaSnapshot.Unmarshal(metaPbBuf.Bytes()); err != nil {
		return nil, fmt.Errorf("failed to unmarshal metadata: %w", err)
	}

	// Parse body snapshot
	bodySnapshot := new(Snapshot)
	if err := bodySnapshot.Unmarshal(bodyPbBuf.Bytes()); err != nil {
		return nil, fmt.Errorf("failed to unmarshal body: %w", err)
	}

	// Merge: metadata fields from metaSnapshot, Databases from bodySnapshot
	result := &Snapshot{
		FormatVersion: metaSnapshot.FormatVersion,
		Meta:          metaSnapshot.Meta,
		Databases:     bodySnapshot.Databases,
		CompatVersion: metaSnapshot.CompatVersion,
	}

	return result, nil
}

// DumpData returns a compressed Snapshot.
// If encryption is enabled, it will encrypt the compressed data.
// Uses global encryption configuration set by SetEncryptionConfig.
func DumpData(msg *Snapshot) ([]byte, DumpDataStats, error) {
	return DumpDataWithConfig(msg, GetGlobalCryptoConfig())
}

// DumpDataWithConfig returns a compressed Snapshot.
// If encryption is enabled in the provided config, it will use split encryption
// (separate metadata and body) to enable efficient streaming during reads.
func DumpDataWithConfig(msg *Snapshot, cfg *CryptoConfig) ([]byte, DumpDataStats, error) {
	if cfg == nil {
		cfg = DefaultCryptoConfig()
	}

	var stat DumpDataStats
	t0 := time.Now()

	// If encryption is enabled, use split encryption for efficient streaming
	if cfg.EncryptionEnabled {
		if cfg.MasterKey == nil {
			return nil, stat, fmt.Errorf("encryption enabled but no master key configured")
		}
		return dumpDataSplit(msg, cfg, &stat, t0)
	}

	// No encryption: use single compressed block (backward compatible)
	return dumpDataSingle(msg, cfg, &stat, t0)
}

// dumpDataSingle compresses the entire snapshot as a single block (no encryption)
func dumpDataSingle(msg *Snapshot, cfg *CryptoConfig, stat *DumpDataStats, t0 time.Time) ([]byte, DumpDataStats, error) {
	// Streaming compression
	// For buffer sizing, assume 1:2 worst case compression. Better to overestimate
	// than to underestimate the size needed, because reallocs are expensive.
	var estimatedSize int
	for _, d := range msg.Databases {
		estimatedSize += d.Size()
	}
	out := bytes.NewBuffer(make([]byte, 0, estimatedSize/2))
	gw, err := gzip.NewWriterLevel(out, gzip.BestSpeed)
	if err != nil {
		return nil, *stat, err
	}

	// Marshal and write to gzip writer
	// The marshalling itself takes almost no time, since all the DBI data is
	// already marshaled.
	pbSize, err := msg.WriteTo(gw)
	if err != nil {
		return nil, *stat, err
	}
	stat.ProtobufSize = datasize.ByteSize(pbSize)

	if err = gw.Close(); err != nil {
		return nil, *stat, err
	}
	tCompressed := time.Now()
	stat.TCompressed = tCompressed.Sub(t0)

	compressedData := out.Bytes()
	stat.CompressedSize = datasize.ByteSize(len(compressedData))

	return compressedData, *stat, nil
}

// dumpDataSplit compresses and encrypts metadata and body separately for efficient streaming
func dumpDataSplit(msg *Snapshot, cfg *CryptoConfig, stat *DumpDataStats, t0 time.Time) ([]byte, DumpDataStats, error) {
	// Create metadata snapshot (without databases)
	metaSnapshot := &Snapshot{
		FormatVersion: msg.FormatVersion,
		Meta:          msg.Meta,
		CompatVersion: msg.CompatVersion,
		// Databases field intentionally left nil
	}

	// Compress metadata
	metaBuf := &bytes.Buffer{}
	metaGw, err := gzip.NewWriterLevel(metaBuf, gzip.BestSpeed)
	if err != nil {
		return nil, *stat, err
	}
	metaPbSize, err := metaSnapshot.WriteTo(metaGw)
	if err != nil {
		return nil, *stat, err
	}
	if err = metaGw.Close(); err != nil {
		return nil, *stat, err
	}
	compressedMeta := metaBuf.Bytes()

	// Create body snapshot (only databases)
	bodySnapshot := &Snapshot{
		Databases: msg.Databases,
	}

	// Compress body
	var estimatedSize int
	for _, d := range msg.Databases {
		estimatedSize += d.Size()
	}
	bodyBuf := bytes.NewBuffer(make([]byte, 0, estimatedSize/2))
	bodyGw, err := gzip.NewWriterLevel(bodyBuf, gzip.BestSpeed)
	if err != nil {
		return nil, *stat, err
	}
	bodyPbSize, err := bodySnapshot.WriteTo(bodyGw)
	if err != nil {
		return nil, *stat, err
	}
	if err = bodyGw.Close(); err != nil {
		return nil, *stat, err
	}
	compressedBody := bodyBuf.Bytes()

	tCompressed := time.Now()
	stat.TCompressed = tCompressed.Sub(t0)
	stat.ProtobufSize = datasize.ByteSize(metaPbSize + bodyPbSize)
	stat.CompressedSize = datasize.ByteSize(len(compressedMeta) + len(compressedBody))

	// Encrypt using split encryption
	tEncStart := time.Now()
	encryptedData, err := crypto.EncryptSplit(compressedMeta, compressedBody, cfg.MasterKey)
	if err != nil {
		return nil, *stat, fmt.Errorf("failed to encrypt snapshot: %w", err)
	}
	stat.TEncrypted = time.Since(tEncStart)
	stat.EncryptedSize = datasize.ByteSize(len(encryptedData))

	return encryptedData, *stat, nil
}

type DumpDataStats struct {
	TCompressed    time.Duration     // time it took to marshal (near 0) and compress
	ProtobufSize   datasize.ByteSize // uncompressed protobuf size
	CompressedSize datasize.ByteSize // compressed protobuf size
	EncryptedSize  datasize.ByteSize // encrypted size (0 if not encrypted)
	TEncrypted     time.Duration     // time it took to encrypt (0 if not encrypted)
}

// LoadMetaOnly loads only the metadata from a snapshot without fully parsing the DBIs.
// This is more efficient when you only need to check if a snapshot is a delta.
// Note: This function still decompresses the full snapshot. For memory-constrained
// scenarios (e.g., scanning many snapshots), use LoadMetaOnlyStreaming instead.
// Uses global encryption configuration set by SetEncryptionConfig.
func LoadMetaOnly(data []byte) (*Meta, error) {
	return LoadMetaOnlyWithConfig(data, GetGlobalCryptoConfig())
}

// LoadMetaOnlyWithConfig loads only the metadata from a snapshot without fully parsing the DBIs.
// Uses the provided CryptoConfig for decryption.
// For Version 2 (split) encryption, this only decrypts the metadata block for efficiency.
func LoadMetaOnlyWithConfig(data []byte, cfg *CryptoConfig) (*Meta, error) {
	if cfg == nil {
		cfg = DefaultCryptoConfig()
	}

	var err error
	var compressedData []byte

	// Check if data is encrypted
	isEnc := crypto.IsEncrypted(data)

	if isEnc {
		// Decrypt if encrypted
		if cfg.MasterKey == nil {
			return nil, fmt.Errorf("snapshot is encrypted but no master key configured")
		}

		// Check version to optimize decryption
		if len(data) > len(crypto.MagicHeader) {
			version := data[len(crypto.MagicHeader)]
			if version == crypto.VersionSplit {
				// Version 2: Only decrypt metadata block
				compressedData, err = crypto.DecryptMetadataOnly(data, cfg.MasterKey)
				if err != nil {
					return nil, fmt.Errorf("failed to decrypt metadata: %w", err)
				}
			} else {
				// Version 1: Decrypt entire file
				compressedData, err = crypto.Decrypt(data, cfg.MasterKey)
				if err != nil {
					return nil, fmt.Errorf("failed to decrypt snapshot: %w", err)
				}
			}
		} else {
			return nil, fmt.Errorf("encrypted data too short")
		}
	} else {
		// Unencrypted snapshot - check if allowed
		if !cfg.AllowUnencrypted {
			return nil, fmt.Errorf("unencrypted snapshot rejected (strict mode enabled)")
		}
		compressedData = data
	}

	// Uncompress
	dataReader := bytes.NewReader(compressedData)
	g, err := gzip.NewReader(dataReader)
	if err != nil {
		return nil, err
	}
	defer g.Close()

	// Read decompressed data
	pbBuf := bytes.NewBuffer(make([]byte, 0, 10*len(compressedData)))
	_, err = io.Copy(pbBuf, g)
	if err != nil {
		return nil, err
	}
	pbData := pbBuf.Bytes()

	// Parse just enough to get the Meta
	meta, err := parseMetaOnly(pbData)
	if err != nil {
		return nil, err
	}

	return meta, nil
}


// maxMetaSize is the maximum size we expect the metadata portion to be.
// The Meta protobuf contains small fields (timestamps, IDs, strings),
// so 64KB should be more than sufficient. The snapshot format writes fields
// in order: formatVersion (field 1), meta (field 2), compatVersion (field 4),
// databases (field 3), so Meta appears early in the stream.
const maxMetaSize = 64 * 1024

// ErrMetaNotFound is returned when metadata could not be found within the
// read limit. This typically indicates a corrupted snapshot or unexpectedly
// large metadata fields.
var ErrMetaNotFound = fmt.Errorf("metadata not found within first %d bytes", maxMetaSize)

// LoadMetaOnlyStreaming loads only the metadata from compressed snapshot data
// using streaming decompression with a limited buffer. This prevents OOM when
// scanning many large snapshots for metadata.
//
// Unlike LoadMetaOnly, this function:
// - Uses a fixed-size buffer (64KB) instead of allocating 10x the compressed size
// - Stops reading as soon as the Meta field is found
// - Is safe to call concurrently without memory token coordination
//
// Returns ErrMetaNotFound if the Meta field is not found within the buffer limit.
// Uses global encryption configuration set by SetEncryptionConfig.
func LoadMetaOnlyStreaming(data []byte) (*Meta, error) {
	return LoadMetaOnlyStreamingWithConfig(data, GetGlobalCryptoConfig())
}

// LoadMetaOnlyStreamingWithConfig loads only the metadata from compressed snapshot data.
// Uses the provided CryptoConfig for decryption.
// For Version 2 (split) encryption, this is highly efficient as it only decrypts the small metadata block.
func LoadMetaOnlyStreamingWithConfig(data []byte, cfg *CryptoConfig) (*Meta, error) {
	if cfg == nil {
		cfg = DefaultCryptoConfig()
	}

	var err error
	var compressedData []byte

	// Check if data is encrypted
	isEnc := crypto.IsEncrypted(data)

	if isEnc {
		// Decrypt if encrypted
		if cfg.MasterKey == nil {
			return nil, fmt.Errorf("snapshot is encrypted but no master key configured")
		}

		// Check version to optimize decryption
		if len(data) > len(crypto.MagicHeader) {
			version := data[len(crypto.MagicHeader)]
			if version == crypto.VersionSplit {
				// Version 2: Split encryption - ONLY decrypt the small metadata block!
				// This is the key optimization that fixes issue #2
				compressedData, err = crypto.DecryptMetadataOnly(data, cfg.MasterKey)
				if err != nil {
					return nil, fmt.Errorf("failed to decrypt metadata: %w", err)
				}
			} else {
				// Version 1: Must decrypt entire file (backward compatibility)
				compressedData, err = crypto.Decrypt(data, cfg.MasterKey)
				if err != nil {
					return nil, fmt.Errorf("failed to decrypt snapshot: %w", err)
				}
			}
		} else {
			return nil, fmt.Errorf("encrypted data too short")
		}
	} else {
		// Unencrypted snapshot - check if allowed
		if !cfg.AllowUnencrypted {
			return nil, fmt.Errorf("unencrypted snapshot rejected (strict mode enabled)")
		}
		compressedData = data
	}

	dataReader := bytes.NewReader(compressedData)
	g, err := gzip.NewReader(dataReader)
	if err != nil {
		return nil, err
	}
	defer g.Close()

	// Read only enough data to get the metadata.
	// The Meta field is early in the protobuf, so we don't need to read much.
	// We use a limited reader to prevent allocating huge buffers for large snapshots.
	limitedReader := io.LimitReader(g, maxMetaSize)
	pbData, err := io.ReadAll(limitedReader)
	if err != nil {
		return nil, err
	}

	// Parse just enough to get the Meta
	meta, found, err := parseMetaOnlyWithFlag(pbData)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, ErrMetaNotFound
	}

	return meta, nil
}


// parseMetaOnly parses only the Meta field from snapshot protobuf data.
// Returns an empty Meta if not found (for backward compatibility with LoadMetaOnly).
func parseMetaOnly(data []byte) (*Meta, error) {
	meta, _, err := parseMetaOnlyWithFlag(data)
	if err != nil {
		return nil, err
	}
	if meta == nil {
		return &Meta{}, nil
	}
	return meta, nil
}

// parseMetaOnlyWithFlag parses only the Meta field from snapshot protobuf data.
// Returns the meta, a boolean indicating if it was found, and any error.
func parseMetaOnlyWithFlag(data []byte) (*Meta, bool, error) {
	d := csproto.NewDecoder(data)
	d.SetMode(csproto.DecoderModeFast)
	d.SetMaxFieldLength(MaxFieldLength)

	for d.More() {
		tag, wireType, err := d.DecodeTag()
		if err != nil {
			return nil, false, err
		}
		switch tag {
		case FieldSnapshotMeta:
			msg, err := getBytes(d, tag, wireType)
			if err != nil {
				return nil, false, err
			}
			meta := new(Meta)
			if err := meta.Unmarshal(msg); err != nil {
				return nil, false, err
			}
			return meta, true, nil
		default:
			if _, err := d.Skip(tag, wireType); err != nil {
				return nil, false, err
			}
		}
	}

	// No meta found
	return nil, false, nil
}

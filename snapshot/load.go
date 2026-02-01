package snapshot

import (
	"bytes"
	"fmt"
	"io"
	"time"

	"github.com/CrowdStrike/csproto"
	"github.com/c2h5oh/datasize"
	"github.com/klauspost/compress/gzip"
)

// LoadData loads snapshot file contents that are gzipped protobufs
func LoadData(data []byte) (*Snapshot, error) {
	// Uncompress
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

// DumpData returns a compressed Snapshot.
func DumpData(msg *Snapshot) ([]byte, DumpDataStats, error) {
	var stat DumpDataStats
	t0 := time.Now()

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
		return nil, stat, err
	}

	// Marshal and write to gzip writer
	// The marshalling itself takes almost no time, since all the DBI data is
	// already marshaled.
	pbSize, err := msg.WriteTo(gw)
	if err != nil {
		return nil, stat, err
	}
	stat.ProtobufSize = datasize.ByteSize(pbSize)

	if err = gw.Close(); err != nil {
		return nil, stat, err
	}
	tCompressed := time.Now()
	stat.TCompressed = tCompressed.Sub(t0)

	compressedData := out.Bytes()
	stat.CompressedSize = datasize.ByteSize(len(compressedData))
	return compressedData, stat, nil
}

type DumpDataStats struct {
	TCompressed    time.Duration     // time it took to marshal (near 0) and compress
	ProtobufSize   datasize.ByteSize // uncompressed protobuf size
	CompressedSize datasize.ByteSize // uncompressed protobuf size
}

// LoadMetaOnly loads only the metadata from a snapshot without fully parsing the DBIs.
// This is more efficient when you only need to check if a snapshot is a delta.
// Note: This function still decompresses the full snapshot. For memory-constrained
// scenarios (e.g., scanning many snapshots), use LoadMetaOnlyStreaming instead.
func LoadMetaOnly(data []byte) (*Meta, error) {
	// Uncompress
	dataReader := bytes.NewReader(data)
	g, err := gzip.NewReader(dataReader)
	if err != nil {
		return nil, err
	}
	defer g.Close()

	// Read decompressed data
	pbBuf := bytes.NewBuffer(make([]byte, 0, 10*len(data)))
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
func LoadMetaOnlyStreaming(data []byte) (*Meta, error) {
	dataReader := bytes.NewReader(data)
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

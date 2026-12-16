package parquetio

import (
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/klauspost/compress/zstd"
)

// Arrow's codec registry is process-wide. Preserve its decoders, streaming
// methods, default encoding and all other levels. GraphDB uses level 1 for
// small S3 objects and for the independent data pages in index packs.
type pageZstdCodec struct {
	compress.Codec
	compress.StreamingCodec
	pages *zstd.Encoder
}

func (c pageZstdCodec) EncodeLevel(dst, src []byte, level int) []byte {
	if level != 1 {
		return c.Codec.EncodeLevel(dst, src, level)
	}
	return c.pages.EncodeAll(src, dst[:0])
}

func init() {
	original, err := compress.GetCodec(compress.Codecs.Zstd)
	if err != nil {
		return
	}
	stream, ok := original.(compress.StreamingCodec)
	if !ok {
		return
	}
	// An Arrow data page larger than a single Zstd block can otherwise
	// allocate several MiB of history per pooled encoder. Share a bounded
	// set of stateless encoders across the four parallel index file slots.
	pages, err := zstd.NewWriter(nil, zstd.WithZeroFrames(true), zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithEncoderConcurrency(4), zstd.WithLowerEncoderMem(true), zstd.WithWindowSize(256<<10))
	if err != nil {
		panic(err)
	}
	compress.RegisterCodec(compress.Codecs.Zstd, pageZstdCodec{Codec: original, StreamingCodec: stream, pages: pages})
}

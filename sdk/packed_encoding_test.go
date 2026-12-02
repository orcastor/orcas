package sdk

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/orcastor/orcas/core"
)

type packedWriteRecorder struct {
	core.Handler
	writes [][]byte
}

func (h *packedWriteRecorder) PutData(_ core.Ctx, _, _ int64, _ int, p []byte) (int64, error) {
	h.writes = append(h.writes, bytes.Clone(p))
	return int64(len(h.writes)), nil
}

func TestPackedCompressedEncryptedFilesWriteEachChunkOnce(t *testing.T) {
	ctx := context.Background()
	handler := &packedWriteRecorder{}
	client := &OrcasSDKImpl{h: handler}
	pkg := newDataPkger(10, DEFAULT_CHUNK)
	cfg := core.Config{
		CmprWay:  core.DATA_CMPR_SNAPPY,
		CmprQlty: 1,
		EndecWay: core.DATA_ENDEC_AES256,
		EndecKey: "orcas synthetic regression test key",
	}
	payloads := [][]byte{
		bytes.Repeat([]byte{'a'}, 4<<10),
		bytes.Repeat([]byte{'b'}, 4<<10),
	}
	infos := make([]*core.DataInfo, len(payloads))
	dir := t.TempDir()
	for i, payload := range payloads {
		path := filepath.Join(dir, string(rune('a'+i)))
		if err := os.WriteFile(path, payload, 0o600); err != nil {
			t.Fatal(err)
		}
		infos[i] = &core.DataInfo{OrigSize: int64(len(payload))}
		l := newListener(1, infos[i], cfg, UPLOAD_DATA, DEFAULT_CHUNK)
		if err := client.readFile(ctx, path, pkg, l); err != nil {
			t.Fatal(err)
		}
	}
	if err := pkg.Flush(ctx, handler, 1); err != nil {
		t.Fatal(err)
	}
	if len(handler.writes) != 1 {
		t.Fatalf("stored %d buffers, want one package", len(handler.writes))
	}
	stored := handler.writes[0]
	for i, info := range infos {
		if info.PkgID != 1 || info.Kind&core.DATA_CMPR_MASK != core.DATA_CMPR_SNAPPY ||
			info.Kind&core.DATA_ENDEC_MASK != core.DATA_ENDEC_AES256 {
			t.Fatalf("wrong metadata for object %d: %+v", i, info)
		}
		start := int(info.PkgOffset)
		end := start + int(info.Size)
		if end > len(stored) || (i+1 < len(infos) && end != int(infos[i+1].PkgOffset)) {
			t.Fatalf("wrong stored range for object %d: [%d,%d)", i, start, end)
		}
		decrypted, err := core.DecryptData(stored[start:end], info.Kind, cfg.EndecKey)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := core.DecompressData(decrypted, core.CreateDecompressor(info.Kind))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(decoded, payloads[i]) {
			t.Fatalf("decoded data differs for object %d", i)
		}
	}
}

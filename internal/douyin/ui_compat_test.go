package douyin

import (
	"testing"

	"github.com/vibeidle/morning/pkg/channel/model"
)

// M24: normalizeFile must retain "[文件] <name>" in SQLite for filename search and session previews
// (and fall back to "[文件]" when unnamed), while the Channel output boundary normalizes redundant
// filename captions to bare "[文件]".
func TestUICompat_NormalizeFileRetainsFilenameForSearchAndPreview(t *testing.T) {
	nm := NormalizeMessageWithSelf(RawMessage{
		ServerID:   "77001",
		ConvID:     "0:1:1001:2002",
		TypeCode:   150,
		RawContent: `{"aweType":15001,"name":"douyin-audit-test.txt","data_size":32,"md5":"deadbeef","skey":"` + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" + `","uri":"tos-cn-o-18249/audit.txt","format":"txt"}`,
		Visible:    true,
	}, "1001", nil)

	if nm.Type != model.MessageTypeFile {
		t.Fatalf("Type=%q, want %q", nm.Type, model.MessageTypeFile)
	}
	if nm.Content != "[文件] douyin-audit-test.txt" {
		t.Fatalf("Content=%q, want %q", nm.Content, "[文件] douyin-audit-test.txt")
	}
	if len(nm.Media) != 1 || nm.Media[0].Name != "douyin-audit-test.txt" {
		t.Fatalf("Media[0].Name must retain filename, got %+v", nm.Media)
	}
}

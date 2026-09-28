package record

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/fxamacker/cbor/v2"
)

var update = flag.Bool("update", false, "rewrite the golden vectors under testdata")

// goldenDescription is the JSON that sits beside the hex vector and says, in
// plain fields, what the vector encodes.
type goldenDescription struct {
	Description string            `json:"description"`
	Generator   string            `json:"generator"`
	Size        int               `json:"size"`
	SHA256      string            `json:"sha256"`
	Fields      map[string]any    `json:"fields"`
	Unknown     map[string]string `json:"unknown_keys_hex"`
}

// goldenRecord is the fixed record behind testdata/batch-v1.hex.
func goldenRecord(t testing.TB) *Record {
	r := validRecord(t)
	r.Seq = 1
	r.Mode = ModeEither
	r.Created = 1_790_000_000_123_456
	r.Salt = [SaltSize]byte{0xde, 0xad, 0xbe, 0xef, 0x00, 0x01, 0x02, 0x03}
	r.Unknown = map[uint64]cbor.RawMessage{8: mustCBOR(t, "reserved-for-later")}
	return r
}

func TestGolden(t *testing.T) {
	r := goldenRecord(t)
	b, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	hexPath := filepath.Join("testdata", "batch-v1.hex")
	jsonPath := filepath.Join("testdata", "batch-v1.json")
	if *update {
		writeGolden(t, r, b, hexPath, jsonPath)
	}
	want, err := os.ReadFile(hexPath)
	if err != nil {
		t.Fatalf("%v (generate with: GOWORK=off go test ./internal/record -run TestGolden -update)", err)
	}
	wantBytes, err := hex.DecodeString(strings.TrimSpace(string(want)))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(b, wantBytes) {
		t.Fatalf("encoding drifted from the golden vector:\n got %x\nwant %x", b, wantBytes)
	}
	got, err := Decode(wantBytes)
	if err != nil {
		t.Fatalf("golden vector does not decode: %v", err)
	}
	if got.Seq != r.Seq || got.Topic != r.Topic || len(got.Unknown) != 1 {
		t.Fatalf("golden vector decodes to the wrong record: %+v", got)
	}
}

func writeGolden(t *testing.T, r *Record, b []byte, hexPath, jsonPath string) {
	t.Helper()
	sum := sha256.Sum256(b)
	packets := make([]string, len(r.Packets))
	for i, p := range r.Packets {
		packets[i] = hex.EncodeToString(p)
	}
	d := goldenDescription{
		Description: "bgateway batch record v1: two IPv6/UDP packets (2001:db8::1 to 2001:db8::2), mode 3, one unknown key 8 that readers ignore and encoders re-emit",
		Generator:   "GOWORK=off go test ./internal/record -run TestGolden -update",
		Size:        len(b),
		SHA256:      hex.EncodeToString(sum[:]),
		Fields: map[string]any{
			"0_magic":     hex.EncodeToString([]byte(Magic)),
			"1_publisher": hex.EncodeToString(r.Publisher[:]),
			"2_topic":     r.Topic,
			"3_seq":       r.Seq,
			"4_mode":      r.Mode,
			"5_packets":   packets,
			"6_created":   r.Created,
			"7_salt":      hex.EncodeToString(r.Salt[:]),
		},
		Unknown: map[string]string{"8": hex.EncodeToString(r.Unknown[8])},
	}
	j, err := json.MarshalIndent(d, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(hexPath, []byte(hex.EncodeToString(b)+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(jsonPath, append(j, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}

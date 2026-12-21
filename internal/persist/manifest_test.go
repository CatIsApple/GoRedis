package persist

import (
	"os"
	"path/filepath"
	"testing"
)

func TestManifestFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof.manifest")
	for _, extra := range []string{"FILE other.aof", "Seq 2", "type b"} {
		t.Run(extra, func(t *testing.T) {
			if err := os.WriteFile(path, []byte("file x.aof seq 1 type i "+extra+"\n"), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := readManifest(path); err == nil {
				t.Errorf("accepted duplicate manifest field %q", extra)
			}
		})
	}

	data := "file \"first part.aof\" seq 1 type i startoffset 0\nfile next.aof seq 2 type i startoffset 42\n"
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	m, err := readManifest(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.tails) != 2 || m.tails[0].name != "first part.aof" || m.tails[1].name != "next.aof" {
		t.Fatalf("unexpected increments: %+v", m.tails)
	}
}

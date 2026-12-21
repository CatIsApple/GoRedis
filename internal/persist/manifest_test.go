package persist

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/CatIsApple/GoRedis/internal/store"
)

func TestOpenRejectsJoinedManifestRecordsBeforeCleanup(t *testing.T) {
	dir := t.TempDir()
	parts := filepath.Join(dir, "appendonlydir")
	if err := os.Mkdir(parts, 0700); err != nil {
		t.Fatal(err)
	}
	// 두 증분 파일의 manifest 행 사이에서 줄바꿈이 공백으로 바뀐 경우다.
	files := map[string]string{
		"appendonly.aof.1.incr.aof": "*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n",
		"appendonly.aof.2.incr.aof": "*3\r\n$3\r\nSET\r\n$1\r\nb\r\n$1\r\n2\r\n",
		"appendonly.aof.manifest": "file appendonly.aof.1.incr.aof seq 1 type i " +
			"file appendonly.aof.2.incr.aof seq 2 type i\n",
	}
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(parts, name), []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}

	aof, err := Open(filepath.Join(dir, "appendonly.aof"), store.New())
	if err == nil {
		aof.Close()
		t.Error("opened an ambiguous manifest")
	}
	for name, want := range files {
		got, err := os.ReadFile(filepath.Join(parts, name))
		if err != nil {
			t.Error(err)
		} else if string(got) != want {
			t.Errorf("%s changed during failed recovery", name)
		}
	}
}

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

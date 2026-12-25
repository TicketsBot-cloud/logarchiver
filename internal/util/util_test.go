package util

import (
	"archive/zip"
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"testing"
)

func TestZipFiles(t *testing.T) {
	tests := []struct {
		name          string
		files         map[string]string
		missingSource bool
		target        string
		wantErr       error
	}{
		{
			name: "nested directory round trip",
			files: map[string]string{
				"1.json":             `{"id":1}`,
				"empty.json":         "",
				"nested/deep/2.json": `{"id":2}`,
			},
			target: "out.zip",
		},
		{name: "empty directory", target: "out.zip"},
		{name: "missing source", missingSource: true, target: "out.zip", wantErr: fs.ErrNotExist},
		{name: "uncreatable target", target: "missing/out.zip", wantErr: fs.ErrNotExist},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			source := t.TempDir()
			if tt.missingSource {
				source = filepath.Join(source, "missing")
			}

			for name, content := range tt.files {
				path := filepath.Join(source, filepath.FromSlash(name))
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
					t.Fatal(err)
				}
			}

			target := filepath.Join(t.TempDir(), filepath.FromSlash(tt.target))
			if err := ZipFiles(source, target); !errors.Is(err, tt.wantErr) {
				t.Fatalf("ZipFiles() error = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr != nil {
				return
			}

			if got := readZip(t, target); !maps.Equal(got, tt.files) {
				t.Errorf("archive contents = %v, want %v", got, tt.files)
			}
		})
	}
}

func readZip(t *testing.T, path string) map[string]string {
	t.Helper()

	reader, err := zip.OpenReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Close() }()

	contents := make(map[string]string)
	for _, file := range reader.File {
		rc, err := file.Open()
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			t.Fatal(err)
		}
		contents[file.Name] = string(data)
	}
	return contents
}

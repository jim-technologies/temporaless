package storage_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/opendal-go-services/fs"
	opendal "github.com/jim-technologies/temporaless/third_party/opendal-go"
)

func TestOpenDALFilesystemListingMetadata(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "runs"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "record"), []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	operator, err := opendal.NewOperator(fs.Scheme, opendal.OperatorOptions{"root": root})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(operator.Close)

	lister, err := operator.List("/")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := lister.Close(); err != nil {
			t.Error(err)
		}
	})
	seen := make(map[string]bool)
	for lister.Next() {
		entry := lister.Entry()
		metadata := entry.Metadata()
		if metadata == nil {
			t.Fatalf("missing metadata for %q", entry.Path())
		}
		switch entry.Path() {
		case "/", "runs/":
			if !metadata.IsDir() || metadata.IsFile() {
				t.Fatalf("unexpected directory metadata for %q", entry.Path())
			}
		case "record":
			if !metadata.IsFile() || metadata.IsDir() || metadata.ContentLength() != 4 {
				t.Fatalf("unexpected file metadata for %q", entry.Path())
			}
		default:
			t.Fatalf("unexpected entry %q", entry.Path())
		}
		seen[entry.Path()] = true
	}
	if err := lister.Error(); err != nil {
		t.Fatal(err)
	}
	if !seen["runs/"] || !seen["record"] {
		t.Fatalf("incomplete listing: %v", seen)
	}
}

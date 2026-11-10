// Developer-only producer for a local module artifact and outside SDK consumer.
// Not part of the closed public demo CLI; no network or arbitrary execution.
package main

import (
	"archive/zip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const module = "github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger"
const version = "v0.0.0-offlineprobe1"

var excluded = map[string]bool{".git": true, "node_modules": true, "target": true, "dist": true, "build": true, ".build": true, "vendor": true, "__pycache__": true, ".pytest_cache": true, ".mypy_cache": true, ".ruff_cache": true, ".dart_tool": true, ".pub-cache": true, ".gradle": true, "_build": true, "deps": true, "obj": true}

type entry struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

func fail() { fmt.Fprintln(os.Stderr, "package probe failed"); os.Exit(1) }
func copyFile(src, dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	if closeErr := out.Close(); err == nil {
		err = closeErr
	}
	return err
}
func main() {
	if len(os.Args) != 3 {
		fail()
	}
	if err := produce(os.Args[1], os.Args[2]); err != nil {
		fail()
	}
}
func produce(source, output string) error {
	bad := errors.New("invalid owned package tree")
	source, err := filepath.Abs(source)
	if err != nil {
		return err
	}
	root, err := os.Lstat(source)
	if err != nil || !root.IsDir() || root.Mode()&os.ModeSymlink != 0 {
		return bad
	}
	var files []entry
	err = filepath.WalkDir(source, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == source {
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return bad
		}
		if excluded[d.Name()] {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		name := d.Name()
		if strings.HasPrefix(name, ".env") && name != ".env.example" {
			return bad
		}
		if strings.HasPrefix(name, ".git") && name != ".gitignore" && name != ".github" {
			return bad
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil || !info.Mode().IsRegular() || info.Size() > 1000000 {
			return bad
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		before, err := f.Stat()
		if err != nil {
			f.Close()
			return err
		}
		h := sha256.New()
		n, readErr := io.Copy(h, io.LimitReader(f, 1000001))
		after, statErr := f.Stat()
		f.Close()
		if readErr != nil || statErr != nil || !os.SameFile(info, before) || !os.SameFile(before, after) || before.Size() != n || after.Size() != n || n > 1000000 {
			return bad
		}
		rel, err := filepath.Rel(source, path)
		if err != nil {
			return err
		}
		files = append(files, entry{filepath.ToSlash(rel), hex.EncodeToString(h.Sum(nil)), n})
		return nil
	})
	if err != nil {
		return err
	}
	sort.Slice(files, func(i, j int) bool { return files[i].Path < files[j].Path })
	mod, err := os.ReadFile(filepath.Join(source, "go.mod"))
	if err != nil || !strings.HasPrefix(string(mod), "module "+module+"\n") {
		return bad
	}
	// Admit the complete tree before creating the first output. The caller owns
	// the empty scratch output; existing files, symlinks and overwrites fail.
	if err = os.Mkdir(output, 0700); err != nil {
		return err
	}
	proxy := filepath.Join(output, "proxy", filepath.FromSlash(module), "@v")
	if err = os.MkdirAll(proxy, 0700); err != nil {
		return err
	}
	zpath := filepath.Join(proxy, version+".zip")
	zf, err := os.OpenFile(zpath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	z := zip.NewWriter(zf)
	for _, e := range files {
		f, err := os.Open(filepath.Join(source, filepath.FromSlash(e.Path)))
		if err != nil {
			z.Close()
			zf.Close()
			return err
		}
		header := &zip.FileHeader{Name: module + "@" + version + "/" + e.Path, Method: zip.Deflate}
		header.SetMode(0644)
		header.SetModTime(time.Date(1980, 1, 1, 0, 0, 0, 0, time.UTC))
		w, err := z.CreateHeader(header)
		if err != nil {
			f.Close()
			z.Close()
			zf.Close()
			return err
		}
		h := sha256.New()
		n, err := io.Copy(io.MultiWriter(w, h), f)
		f.Close()
		if err != nil || n != e.Size || hex.EncodeToString(h.Sum(nil)) != e.SHA256 {
			z.Close()
			zf.Close()
			return bad
		}
	}
	if err = z.Close(); err != nil {
		zf.Close()
		return err
	}
	if err = zf.Close(); err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(proxy, version+".mod"), mod, 0600); err != nil {
		return err
	}
	info := []byte("{\"Version\":\"" + version + "\",\"Time\":\"2026-11-10T00:00:00Z\"}\n")
	if err = os.WriteFile(filepath.Join(proxy, version+".info"), info, 0600); err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(proxy, "list"), []byte(version+"\n"), 0600); err != nil {
		return err
	}
	consumer := filepath.Join(output, "consumer")
	if err = os.Mkdir(consumer, 0700); err != nil {
		return err
	}
	cm := strings.Replace(string(mod), "module "+module+"\n", "module example.invalid/protocolo-outside-consumer\n", 1) + "\nrequire " + module + " " + version + "\n"
	if err = os.WriteFile(filepath.Join(consumer, "go.mod"), []byte(cm), 0600); err != nil {
		return err
	}
	if err = copyFile(filepath.Join(source, "go.sum"), filepath.Join(consumer, "go.sum")); err != nil {
		return err
	}
	tests := 0
	for _, e := range files {
		if strings.HasPrefix(e.Path, "protocol/") && (strings.HasSuffix(e.Path, "_test.go") || strings.HasSuffix(e.Path, ".json")) {
			if err = copyFile(filepath.Join(source, filepath.FromSlash(e.Path)), filepath.Join(consumer, filepath.Base(e.Path))); err != nil {
				return err
			}
			if strings.HasSuffix(e.Path, "_test.go") {
				tests++
			}
		}
	}
	if tests != 6 {
		return bad
	}
	encoded, err := json.Marshal(files)
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	if err = os.WriteFile(filepath.Join(output, "source-inventory.json"), encoded, 0600); err != nil {
		return err
	}
	// Contents and declared probe version are factual; this is not a release.
	return os.WriteFile(filepath.Join(output, "scope.txt"), []byte("Local offline probe artifact only; no published version/release claim.\n"), 0600)
}

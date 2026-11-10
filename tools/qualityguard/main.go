// Developer-only gate for baked binaries and the exact mounted source snapshot.
// It opens no network connection and never invokes Docker or a shell.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
)

type entry struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

var excluded = map[string]bool{".git": true, "node_modules": true, "target": true, "dist": true, "build": true, ".build": true, "vendor": true, "__pycache__": true, ".pytest_cache": true, ".mypy_cache": true, ".ruff_cache": true, ".dart_tool": true, ".pub-cache": true, ".gradle": true, "_build": true, "deps": true, "obj": true}

func snapshot() error {
	raw, err := os.ReadFile("/opt/qualification/source-inventory.json")
	if err != nil {
		return err
	}
	var want []entry
	if json.Unmarshal(raw, &want) != nil {
		return errors.New("bad manifest")
	}
	var actual []entry
	err = filepath.WalkDir("/work", func(path string, d os.DirEntry, e error) error {
		if e != nil {
			return e
		}
		if path == "/work" {
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return errors.New("symlink")
		}
		if excluded[d.Name()] {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			return nil
		}
		info, e := d.Info()
		if e != nil || !info.Mode().IsRegular() || info.Size() > 1000000 {
			return errors.New("not source")
		}
		f, e := os.Open(path)
		if e != nil {
			return e
		}
		h := sha256.New()
		n, e := io.Copy(h, f)
		f.Close()
		if e != nil {
			return e
		}
		rel, e := filepath.Rel("/work", path)
		if e != nil {
			return e
		}
		actual = append(actual, entry{filepath.ToSlash(rel), hex.EncodeToString(h.Sum(nil)), n})
		return nil
	})
	if err != nil {
		return err
	}
	sort.Slice(actual, func(i, j int) bool { return actual[i].Path < actual[j].Path })
	if !reflect.DeepEqual(actual, want) {
		return errors.New("snapshot mismatch")
	}
	return nil
}
func invoke(path string, args ...string) error {
	c := exec.Command(path, args...)
	c.Stdin = nil
	c.Stdout = os.Stdout
	c.Stderr = os.Stderr
	return c.Run()
}
func execute(mode string) error {
	if mode == "demo" {
		return invoke("/app/protocolo-tramitacao-ledger", "demo", "--assert")
	}
	for _, tool := range []string{"go", "gcc", "cc"} {
		if _, err := exec.LookPath(tool); err == nil {
			return errors.New("unexpected compiler")
		}
	}
	for _, path := range []string{"/build", "/opt/protocolo-source", "/opt/protocolo-cold-mod"} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			return errors.New("unexpected checkout/cache")
		}
	}
	for _, name := range []string{"sdk", "parser", "http", "ownedpg", "cli-stdio", "installed-consumer"} {
		if err := invoke("/checks/"+name+".test", "-test.v", "-test.count=1"); err != nil {
			return err
		}
	}
	return nil
}
func main() {
	if len(os.Args) != 2 || (os.Args[1] != "test" && os.Args[1] != "demo" && os.Args[1] != "runtime-test") {
		fmt.Fprintln(os.Stderr, "invalid gate usage")
		os.Exit(2)
	}
	mode := os.Args[1]
	checked := mode != "runtime-test"
	if checked {
		if snapshot() != nil {
			fmt.Fprintln(os.Stderr, "source snapshot mismatch before gate")
			os.Exit(1)
		}
	}
	err := execute(mode)
	if checked {
		if snapshot() != nil {
			fmt.Fprintln(os.Stderr, "source snapshot mismatch after gate")
			os.Exit(1)
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "native gate failed")
		os.Exit(1)
	}
}

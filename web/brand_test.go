package web

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// Persisted settings and protocol identifiers can retain their original spelling.
var visibleOldBrand = regexp.MustCompile(`AgentFlow([^A-Za-z0-9_]|$)|\bLoopForge\b`)

func TestUserFacingFrontendSaysMantis(t *testing.T) {
	roots := []string{"app", "extensions", "../chatbot/src", "../chatbot/public", "../mantis/web/src"}
	files := []string{"../chatbot/index.html", "../mantis/web/index.html", "../mantis/web/execution.html", "mcp-setup.txt"}
	for _, pattern := range []string{"*.js", "*.html"} {
		matches, err := filepath.Glob(pattern)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, matches...)
	}
	for _, root := range roots {
		err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() && entry.Name() == "node_modules" {
				return filepath.SkipDir
			}
			switch filepath.Ext(path) {
			case ".js", ".jsx", ".ts", ".tsx", ".html", ".json", ".txt":
				files = append(files, path)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, file := range files {
		if strings.HasSuffix(file, "_test.js") || strings.HasSuffix(file, ".test.js") || strings.HasSuffix(file, ".test.jsx") {
			continue
		}
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for number, line := range strings.Split(string(data), "\n") {
			if visibleOldBrand.MatchString(line) {
				t.Errorf("%s:%d still shows the old product name: %s", file, number+1, visibleOldBrand.FindString(line))
			}
		}
	}
}

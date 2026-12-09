package viperblock

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// tlsGuardExempt lists production tls.Config literals that may skip the TLS 1.3
// floor and the pinned curves, keyed by "path:line" relative to the repo root.
var tlsGuardExempt = map[string]string{}

// TestTLSConfigsRequireTLS13 fails on any production tls.Config literal that
// does not set MinVersion: tls.VersionTLS13 and CurvePreferences: tlsconfig.Curves.
func TestTLSConfigsRequireTLS13(t *testing.T) {
	root := ".."
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != root && skipTLSGuardDir(d.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		ast.Inspect(file, func(n ast.Node) bool {
			lit, ok := n.(*ast.CompositeLit)
			if !ok || !isSelector(lit.Type, "tls", "Config") {
				return true
			}
			rel, _ := filepath.Rel(root, path)
			site := filepath.ToSlash(rel) + ":" + itoa(fset.Position(lit.Pos()).Line)
			if _, ok := tlsGuardExempt[site]; ok {
				return true
			}
			if !hasKeyedSelector(lit, "MinVersion", "tls", "VersionTLS13") ||
				!hasKeyedSelector(lit, "CurvePreferences", "tlsconfig", "Curves") {
				t.Errorf("%s: tls.Config must set MinVersion: tls.VersionTLS13 and CurvePreferences: tlsconfig.Curves", site)
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
}

func skipTLSGuardDir(name string) bool {
	switch name {
	case "testdata", "tests", "testkit", "scripts", "vendor":
		return true
	}
	return strings.HasPrefix(name, ".") || strings.HasSuffix(name, "test")
}

func isSelector(e ast.Expr, pkg, name string) bool {
	sel, ok := e.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	id, ok := sel.X.(*ast.Ident)
	return ok && id.Name == pkg && sel.Sel.Name == name
}

func hasKeyedSelector(lit *ast.CompositeLit, key, pkg, name string) bool {
	for _, elt := range lit.Elts {
		kv, ok := elt.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		if k, ok := kv.Key.(*ast.Ident); ok && k.Name == key && isSelector(kv.Value, pkg, name) {
			return true
		}
	}
	return false
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for ; n > 0; n /= 10 {
		b = append([]byte{byte('0' + n%10)}, b...)
	}
	return string(b)
}

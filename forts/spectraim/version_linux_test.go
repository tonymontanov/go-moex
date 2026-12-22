//go:build amd64 && cgo && spectraim

package spectraim

import (
	"strings"
	"testing"
)

func TestNativeVersion(t *testing.T) {
	version := Version()
	if len(version) > 128 || !strings.Contains(version, "9.12") {
		t.Fatal("неожиданная версия SpectraIM")
	}
	t.Log(version)
}

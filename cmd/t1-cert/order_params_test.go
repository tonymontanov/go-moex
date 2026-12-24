package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tonymontanov/go-moex/forts/twimetest"
)

func TestOrdersParameters(t *testing.T) {
	// It is already the 12th in Moscow, even with TZ=UTC.
	now := time.Date(2026, 8, 11, 21, 0, 0, 0, time.UTC)
	const args = "--future-id 123 --future-price 99999999999.99999 --option-id 456 --option-price 1 --replace-price 0.00001 --expire-date 2026-08-13"
	p, err := parseOrders(strings.Fields(args), now)
	if err != nil || p.futurePrice != 9_999_999_999_999_999 || p.optionPrice != 100000 || p.replacePrice != 1 ||
		p.expireDate != uint64(time.Date(2026, 8, 13, 20, 59, 59, 0, time.UTC).UnixNano()) {
		t.Fatal("invalid price or Moscow expiry", err)
	}
	for _, tc := range [][2]string{
		{"123", "0"}, {"123", "2147483647"}, {"123", "2147483648"}, {"456", "123"},
		{"0.00001", "0.000001"}, {"0.00001", "1.00000"}, {"0.00001", "1e2"}, {"0.00001", "0"},
		{"99999999999.99999", "100000000000"}, {"--option-price 1", ""}, {"--option-id 456", "--option-id 456 --option-id 789"},
		{"2026-08-13", "2026-08-12"}, {"2026-08-13", "2026-08-11"}, {"2026-08-13", "2026-02-29"},
		{"2026-08-13", "2500-01-01"}, {"2026-08-13", "2026-08-13 extra"},
		{"2026-08-13", "2026-08-13 --expire-date 2026-08-14"},
	} {
		if _, err := parseOrders(strings.Fields(strings.Replace(args, tc[0], tc[1], 1)), now); err == nil {
			t.Errorf("accepted %q instead of %q", tc[1], tc[0])
		}
	}
}

const selected = t1ProfileA

func testProfile(t *testing.T) (string, string) {
	t.Helper()
	home := t.TempDir()
	dir := filepath.Join(home, ".config/bdpb/moex-spectra-t1")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return home, filepath.Join(dir, selected+".env")
}

func TestOrdersProfile(t *testing.T) {
	home, path := testProfile(t)
	const login = "MOEX_TWIME_LOGIN='TEST'\n"
	const account = "MOEX_TWIME_ACCOUNT=" + selected + "\n"
	for _, tc := range []struct {
		data  string
		valid bool
	}{
		{login + account, true},
		{login + "MOEX_TWIME_ACCOUNT=\"" + selected + "\"\n", true},
		{login, false}, {login + login + account, false}, {login + account + account, false},
		{login + "MOEX_TWIME_LOGIN=\n" + account, false},
		{login + "MOEX_TWIME_ACCOUNT=TEST123\n", false}, {login + "MOEX_TWIME_ACCOUNT=TEST%%%\n", false},
		{login + "MOEX_TWIME_ACCOUNT=BAD\n", false}, {account, false},
	} {
		if err := os.WriteFile(path, []byte(tc.data), 0600); err != nil {
			t.Fatal(err)
		}
		p, err := readProfile(home, "t1", selected, true)
		if tc.valid != (err == nil) || tc.valid && (p.login != "TEST" || p.account != selected) {
			t.Fatal("wrong trading profile validation", err)
		}
	}
	if err := os.WriteFile(path, []byte(login+account), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0640); err != nil {
		t.Fatal(err)
	}
	if _, err := readProfile(home, "t1", selected, true); err == nil {
		t.Fatal("accepted group-readable file")
	}
}

func TestOrdersCommand(t *testing.T) {
	home, profilePath := testProfile(t)
	t.Setenv("HOME", home)
	t.Setenv("MOEX_TWIME_LOGIN", "")
	t.Setenv("MOEX_TWIME_ACCOUNT", "")
	if err := os.WriteFile(profilePath, []byte("MOEX_TWIME_LOGIN='HIDDEN'\nMOEX_TWIME_ACCOUNT='"+selected+"'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(home, "orders.log")
	args := []string{"--t1", selected, "orders", path, "--future-id", "123", "--future-price", "12.34567",
		"--option-id", "456", "--option-price", "0.5", "--replace-price", "0.49",
		"--expire-date", time.Now().UTC().AddDate(0, 0, 2).Format(time.DateOnly)}
	var stdout bytes.Buffer
	dials := 0
	dial := func(_ context.Context, addr string) (net.Conn, error) {
		dials++
		if addr != trade || dials != 1 {
			t.Fatal("unexpected dial")
		}
		g, conn := twimetest.NewPipe(t)
		new(orderModel).setup(g)
		return conn, nil
	}
	for _, invalid := range [][]string{args[2:], append([]string{"--t0"}, args[1:]...)} {
		if err := runCert(invalid, &stdout, dial); err == nil {
			t.Fatal("accepted orders without a T1 profile")
		}
	}
	for _, key := range []string{"MOEX_TWIME_LOGIN", "MOEX_TWIME_ACCOUNT"} {
		t.Setenv(key, "AMBIENT")
		if err := runCert(args, &stdout, dial); err == nil {
			t.Fatal("used ambient profile data")
		}
		t.Setenv(key, "")
	}
	if err := runCert(args, &stdout, dial); err != nil {
		t.Fatal(err)
	}
	var report result
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil || report.Mode != "orders" || report.Journal.Transmitted != 11 || dials != 1 {
		t.Fatal("invalid orders report", err)
	}
	if err := runCert(args, &stdout, dial); err == nil || !strings.Contains(err.Error(), "cannot create new journal") {
		t.Fatal("existing journal accepted")
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("unsafe journal file")
	}
	data, err := os.ReadFile(path)
	if err != nil || bytes.Count(data, []byte("Terminate (")) != 2 || bytes.Count(data, []byte("Account='<redacted>'")) != 8 {
		t.Fatal("incomplete saved transcript")
	}
	for _, value := range []string{selected, "HIDDEN"} {
		if bytes.Contains(data, []byte(value)) || strings.Contains(stdout.String(), value) {
			t.Fatal("profile data in report")
		}
	}
}

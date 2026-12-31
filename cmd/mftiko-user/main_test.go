package main

import (
	"bytes"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/BullionBear/mftiko/internal/api/users"
	"github.com/BullionBear/mftiko/internal/platform/kv/kvtest"
)

func TestMain(m *testing.M) {
	users.PasswordCost = 4 // bcrypt's lowest
	os.Exit(m.Run())
}

func TestUsers(t *testing.T) {
	srv := kvtest.Start(t)
	conn := srv.Conn(t)
	do := func(stdin string, args ...string) (string, error) {
		t.Helper()
		var out bytes.Buffer
		err := run(t.Context(), append([]string{"-database", srv.DSN()}, args...), strings.NewReader(stdin), &out, io.Discard)
		return out.String(), err
	}
	if out, err := do("the first password\nmore\n", "set", "Yite"); err != nil || out != "created Yite\n" {
		t.Fatalf("set: %q %v", out, err)
	}
	if _, err := users.Authenticate(t.Context(), conn, "yite", "the first password"); err != nil {
		t.Fatal(err)
	}
	token, _, err := users.NewSession(t.Context(), conn, "Yite", time.Now())
	if err != nil {
		t.Fatal(err)
	}

	out, err := do("the second password", "set", "YITE")
	if err != nil || out != "Yite has a new password and is signed out everywhere\n" {
		t.Fatalf("set again: %q %v", out, err)
	}
	if _, err := users.Authenticate(t.Context(), conn, "yite", "the first password"); !errors.Is(err, users.ErrWrongPassword) {
		t.Fatalf("the old password: %v", err)
	}
	if _, err := users.Authenticate(t.Context(), conn, "yite", "the second password"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := users.Session(t.Context(), conn, token, time.Now()); !errors.Is(err, users.ErrNotFound) {
		t.Fatalf("the old session: %v", err)
	}
	if _, err := do("short", "set", "yite"); err == nil || !strings.Contains(err.Error(), "at least 8 characters") {
		t.Fatalf("short password: %v", err)
	}
	if _, err := do("eight888", "set", "yite"); err != nil {
		t.Fatalf("a password of 8 characters: %v", err)
	}

	if err := users.Link(t.Context(), conn, "Yite", users.Identity{Provider: "google", Subject: "1", Label: "yite@example.com"}, time.Now()); err != nil {
		t.Fatal(err)
	}
	out, err = do("", "list")
	if err != nil || strings.Count(out, "\n") != 2 || !strings.Contains(out, "Yite") || !strings.Contains(out, "google yite@example.com") {
		t.Fatalf("list: %q %v", out, err)
	}
	if out, err := do("", "delete", "yite"); err != nil || out != "deleted yite\n" {
		t.Fatalf("delete: %q %v", out, err)
	}
	if _, err := do("", "delete", "yite"); err == nil || !strings.Contains(err.Error(), `no account "yite"`) {
		t.Fatalf("delete again: %v", err)
	}
	if any, err := users.Any(t.Context(), conn); err != nil || any {
		t.Fatalf("any %v %v", any, err)
	}

	for _, args := range [][]string{nil, {"nope"}, {"set"}, {"set", " "}, {"list", "x"}, {"delete", "a", "b"}, {"-nope"}} {
		if _, err := do("", args...); !errors.Is(err, errUsage) {
			t.Errorf("%q: %v", args, err)
		}
	}
	bad := "postgres://u:hunter2@[::1"
	if err := run(t.Context(), []string{"-database", bad, "list"}, strings.NewReader(""), io.Discard, io.Discard); err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Errorf("bad URL: %v", err)
	}
}

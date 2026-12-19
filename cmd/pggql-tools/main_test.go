// SPDX-License-Identifier: MIT
package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/cobra"
)

const csvJob = `{"apiVersion":"pggql.tools/v1alpha1","source":{"kind":"csv","dataset":"example","snapshot":"fixed","consistency":"immutable","csv":{"nodes":[{"path":"nodes","keyColumn":"id","keyType":"int64","labels":["Person"]}],"edges":[{"path":"edges","keyColumn":"id","keyType":"int64","fromColumn":"src","fromKeyType":"int64","toColumn":"dst","toKeyType":"int64","label":"KNOWS","directed":true}]}},"target":{"dsnEnv":"TEST_DSN_UNSET","graph":"trial"}}`

func TestRejectOutputAliasingInput(t *testing.T) {
	t.Setenv("PGGQL_TARGET_DSN", "")
	t.Setenv("TEST_DSN_UNSET", "")
	for _, tc := range []struct {
		command func() *cobra.Command
		flag    string
		alias   string
	}{
		{newPlanCmd, "--out", "config"},
		{newLoadCmd, "--report", "nodes"},
		{newResumeCmd, "--report", "edges"},
		{newVerifyCmd, "--report", "nodes"},
		{newPublishCmd, "--report", "edges"},
	} {
		cmd := tc.command()
		t.Run(cmd.Name(), func(t *testing.T) {
			dir := t.TempDir()
			t.Chdir(dir)
			for path, data := range map[string]string{
				"config": csvJob,
				"nodes":  "id\n1\n2\n", "edges": "id,src,dst\n3,1,2\n",
			} {
				if err := os.WriteFile(path, []byte(data), 0600); err != nil {
					t.Fatal(err)
				}
			}
			orig, err := os.ReadFile(tc.alias)
			if err != nil {
				t.Fatal(err)
			}
			if err = os.Link(tc.alias, "output"); err != nil {
				t.Fatal(err)
			}
			cmd.SilenceUsage = true
			cmd.SilenceErrors = true
			cmd.SetArgs([]string{"--config", "config", tc.flag, filepath.Join(dir, "output")})
			if err := cmd.Execute(); err == nil || err.Error() != "output would overwrite input" {
				t.Errorf("expected output conflict, got %v", err)
			}
			if data, err := os.ReadFile(tc.alias); err != nil || string(data) != string(orig) {
				t.Errorf("overwrote %s", tc.alias)
			}
		})
	}
}

func TestVerifyInvalidatesStalePass(t *testing.T) {
	for _, tc := range []string{"missing-plan", "unreadable-csv"} {
		t.Run(tc, func(t *testing.T) {
			t.Chdir(t.TempDir())
			path := "verification.json"
			args := []string{"-p", "missing"}
			if tc == "unreadable-csv" {
				if err := os.WriteFile("config", []byte(csvJob), 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink("nodes", "nodes"); err != nil {
					t.Skip(err)
				}
				args = []string{"-c", "config"}
			}
			if err := os.WriteFile(path, []byte(`{"command":"verify","passed":true,"status":"PASS"}`), 0600); err != nil {
				t.Fatal(err)
			}
			cmd := newVerifyCmd()
			cmd.SilenceErrors = true
			cmd.SilenceUsage = true
			cmd.SetArgs(append(args, "-r", path))
			if err := cmd.Execute(); err == nil {
				t.Fatal("invalid input accepted")
			}
			data, err := os.ReadFile(path)
			var report struct {
				Status string
				Passed bool
			}
			if err != nil || json.Unmarshal(data, &report) != nil || report.Passed || report.Status != "INCOMPLETE" {
				t.Fatalf("invalid report %s: %v", data, err)
			}
		})
	}
}

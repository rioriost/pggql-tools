// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/rioriost/pggql-tools/internal/config"
	"github.com/rioriost/pggql-tools/internal/job"
	"github.com/rioriost/pggql-tools/internal/ledger"
	"github.com/rioriost/pggql-tools/internal/plan"
	"github.com/rioriost/pggql-tools/internal/report"
	"github.com/spf13/cobra"
)

var (
	Version   = "1.0.1"
	Commit    = "unknown"
	BuildDate = "unknown"
)

func main() {
	rootCmd := &cobra.Command{
		Use:           "pggql-tools",
		Short:         "Offline, batch-first, resumable graph migration and verification CLI for PostgreSQL pggql",
		Version:       Version,
		SilenceUsage:  true,
		SilenceErrors: true,
	}

	rootCmd.AddCommand(
		newPlanCmd(),
		newLoadCmd(),
		newStatusCmd(),
		newResumeCmd(),
		newVerifyCmd(),
		newPublishCmd(),
		newVersionCmd(),
	)

	if err := rootCmd.Execute(); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(exitCode(err))
	}
}

type commandError struct {
	code int
	err  error
}

func (e commandError) Error() string { return e.err.Error() }
func (e commandError) Unwrap() error { return e.err }
func exitCode(err error) int {
	if err == nil {
		return config.ExitOK
	}
	var e commandError
	if errors.As(err, &e) {
		return e.code
	}
	var pgErr *pgconn.PgError
	if errors.Is(err, ledger.ErrBusy) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || pgconn.SafeToRetry(err) ||
		(errors.As(err, &pgErr) && (strings.HasPrefix(pgErr.Code, "08") || strings.HasPrefix(pgErr.Code, "40") || pgErr.Code == "57P01")) {
		return config.ExitResumableStop
	}
	return config.ExitInvalidInput
}

func newVersionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print pggql-tools version and build metadata as JSON",
		RunE: func(cmd *cobra.Command, args []string) error {
			info := map[string]string{
				"apiVersion":         config.CurrentAPIVersion,
				"command":            "version",
				"version":            Version,
				"commit":             Commit,
				"buildDate":          BuildDate,
				"numericRuleVersion": config.NumericRuleVersion,
				"goVersion":          runtime.Version(),
				"platform":           fmt.Sprintf("%s/%s", runtime.GOOS, runtime.GOARCH),
			}
			return report.WriteJSON(os.Stdout, info)
		},
	}
}

func loadConfigOrPlan(configPath, planPath string) (*config.JobConfig, *config.PlanDocument, error) {
	if strings.TrimSpace(planPath) != "" {
		doc, err := config.LoadPlanDocument(planPath)
		if err != nil {
			return nil, nil, err
		}
		cfg := doc.Config
		return &cfg, doc, nil
	}
	if strings.TrimSpace(configPath) != "" {
		cfg, err := config.LoadJobConfig(configPath)
		if err != nil {
			return nil, nil, err
		}
		return cfg, nil, nil
	}
	return nil, nil, fmt.Errorf("either --config or --plan must be provided")
}

var errOutputConflict = errors.New("output would overwrite input")

// Check aliases before executing the job. A report error after publication
// would be too late to prevent a conflicting output from destroying input.
func checkOutput(path string, cfg *config.JobConfig, inputs ...string) error {
	if path == "" {
		return nil
	}
	dest, err := os.Stat(path)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	if cfg != nil && cfg.Source.CSV != nil {
		for _, node := range cfg.Source.CSV.Nodes {
			inputs = append(inputs, node.Path)
		}
		for _, edge := range cfg.Source.CSV.Edges {
			inputs = append(inputs, edge.Path)
		}
	}
	out, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	// An unreadable path must not hide a conflict with a later input.
	var inspectErr error
	for _, input := range inputs {
		if input == "" {
			continue
		}
		abs, err := filepath.Abs(input)
		if err != nil {
			inspectErr = err
			continue
		}
		if abs == out {
			return errOutputConflict
		}
		if dest != nil {
			info, err := os.Stat(input)
			if err != nil && !os.IsNotExist(err) {
				inspectErr = err
				continue
			}
			if err == nil && os.SameFile(dest, info) {
				return errOutputConflict
			}
		}
	}
	return inspectErr
}

// If the plan cannot be decoded we cannot enumerate its inputs. Only
// invalidate a recognizable report in that case, never an arbitrary file.
func invalidateVerifyReport(path string, decoded bool) error {
	if path == "" {
		return nil
	}
	if !decoded {
		f, err := os.Open(path)
		if err == nil {
			var old struct{ Command string }
			err = json.NewDecoder(f).Decode(&old)
			f.Close()
			if err != nil || old.Command != "verify" {
				return nil
			}
		} else if !os.IsNotExist(err) {
			return err
		}
	}
	return writeReportFile(path, report.NewVerifyReport(nil))
}

func writeReportFile(path string, v any) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if err := report.WriteJSON(f, v); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}
func writeOutputReport(outPath string, v any) error {
	if outPath != "" {
		if err := writeReportFile(outPath, v); err != nil {
			return err
		}
	}
	return report.WriteJSON(os.Stdout, v)
}

func newPlanCmd() *cobra.Command {
	var configPath string
	var outPath string

	cmd := &cobra.Command{
		Use:   "plan",
		Short: "Inspect source, run target preflight, and write a deterministic migration plan",
		RunE: func(cmd *cobra.Command, args []string) error {
			if strings.TrimSpace(configPath) == "" {
				return fmt.Errorf("--config is required")
			}
			cfg, err := config.LoadJobConfig(configPath)
			if err != nil {
				return err
			}
			if err := checkOutput(outPath, cfg, configPath); err != nil {
				return err
			}
			doc, err := plan.RunPlan(cmd.Context(), cfg, outPath)
			if err != nil {
				return err
			}
			rep := report.NewPlanReport(doc, outPath)
			return report.WriteJSON(os.Stdout, rep)
		},
	}
	cmd.Flags().StringVarP(&configPath, "config", "c", "", "Path to job configuration YAML/JSON")
	cmd.Flags().StringVarP(&outPath, "out", "o", "", "Output path for plan.json")
	return cmd
}

func newLoadCmd() *cobra.Command {
	var configPath string
	var planPath string
	var jobID string
	var targetDSN string
	var outPath string

	cmd := &cobra.Command{
		Use:   "load",
		Short: "Execute or resume a staged migration into a pggql graph",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, doc, err := loadConfigOrPlan(configPath, planPath)
			if err != nil {
				return err
			}
			if err := checkOutput(outPath, cfg, configPath, planPath); err != nil {
				return err
			}
			stats, err := job.ExecuteLoad(cmd.Context(), cfg, doc, jobID, targetDSN)
			if err != nil {
				return err
			}
			planHash := ""
			if doc != nil {
				planHash = doc.PlanHash
			}
			rep := report.NewLoadReport("load", stats, planHash)
			return writeOutputReport(outPath, rep)
		},
	}
	cmd.Flags().StringVarP(&configPath, "config", "c", "", "Path to job configuration YAML/JSON")
	cmd.Flags().StringVarP(&planPath, "plan", "p", "", "Path to plan.json generated by 'pggql-tools plan'")
	cmd.Flags().StringVar(&jobID, "job", "", "Optional explicit job ID or name")
	cmd.Flags().StringVar(&targetDSN, "target-dsn", "", "Optional explicit target PostgreSQL DSN")
	cmd.Flags().StringVarP(&outPath, "report", "r", "", "Optional path to write JSON load report")
	return cmd
}

func newStatusCmd() *cobra.Command {
	var configPath string
	var planPath string
	var jobID string
	var targetDSN string

	cmd := &cobra.Command{
		Use:   "status",
		Short: "Inspect migration job state and last committed cursors in pgt_meta.migration_job",
		RunE: func(cmd *cobra.Command, args []string) error {
			var cfg *config.JobConfig
			var doc *config.PlanDocument
			if strings.TrimSpace(configPath) != "" || strings.TrimSpace(planPath) != "" {
				var err error
				cfg, doc, err = loadConfigOrPlan(configPath, planPath)
				if err != nil {
					return err
				}
				if strings.TrimSpace(jobID) == "" && doc != nil {
					jobID = doc.PlanHash
				}
			}
			rec, err := job.ExecuteStatus(cmd.Context(), cfg, jobID, targetDSN)
			if err != nil {
				return err
			}
			rep := report.NewStatusReport(rec)
			return report.WriteJSON(os.Stdout, rep)
		},
	}
	cmd.Flags().StringVarP(&configPath, "config", "c", "", "Optional path to job configuration YAML/JSON")
	cmd.Flags().StringVarP(&planPath, "plan", "p", "", "Optional path to plan.json")
	cmd.Flags().StringVar(&jobID, "job", "", "Job ID or name to inspect")
	cmd.Flags().StringVar(&targetDSN, "target-dsn", "", "Optional explicit target PostgreSQL DSN")
	return cmd
}

func newResumeCmd() *cobra.Command {
	var configPath string
	var planPath string
	var jobID string
	var targetDSN string
	var outPath string

	cmd := &cobra.Command{
		Use:   "resume",
		Short: "Resume an interrupted migration job from the last committed batch in pgt_meta",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, doc, err := loadConfigOrPlan(configPath, planPath)
			if err != nil {
				return err
			}
			if err := checkOutput(outPath, cfg, configPath, planPath); err != nil {
				return err
			}
			stats, err := job.ExecuteLoad(cmd.Context(), cfg, doc, jobID, targetDSN)
			if err != nil {
				return err
			}
			planHash := ""
			if doc != nil {
				planHash = doc.PlanHash
			}
			rep := report.NewLoadReport("resume", stats, planHash)
			return writeOutputReport(outPath, rep)
		},
	}
	cmd.Flags().StringVarP(&configPath, "config", "c", "", "Path to job configuration YAML/JSON")
	cmd.Flags().StringVarP(&planPath, "plan", "p", "", "Path to plan.json")
	cmd.Flags().StringVar(&jobID, "job", "", "Job ID or name to resume")
	cmd.Flags().StringVar(&targetDSN, "target-dsn", "", "Optional explicit target PostgreSQL DSN")
	cmd.Flags().StringVarP(&outPath, "report", "r", "", "Optional path to write JSON resume report")
	return cmd
}

func newVerifyCmd() *cobra.Command {
	var configPath string
	var planPath string
	var jobID string
	var targetDSN string
	var outPath string

	cmd := &cobra.Command{
		Use:   "verify",
		Short: "Run Tier 1, Tier 2, and Tier 3 equivalence verification between source and target pggql graph",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, doc, inputErr := loadConfigOrPlan(configPath, planPath)
			pathErr := checkOutput(outPath, cfg, configPath, planPath)
			if errors.Is(pathErr, errOutputConflict) {
				return pathErr
			}
			if err := invalidateVerifyReport(outPath, inputErr == nil && pathErr == nil); err != nil {
				return err
			}
			if inputErr != nil || pathErr != nil {
				return errors.Join(inputErr, pathErr)
			}
			res, verifyErr := job.ExecuteVerify(cmd.Context(), cfg, doc, jobID, targetDSN)
			rep := report.NewVerifyReport(res)
			if verifyErr != nil {
				rep.Status = "INCOMPLETE"
				rep.Passed = false
			}
			if err := writeOutputReport(outPath, rep); err != nil {
				return commandError{config.ExitVerifyIncomplete, err}
			}
			if verifyErr != nil {
				return commandError{config.ExitVerifyIncomplete, verifyErr}
			}
			if !rep.Passed {
				return commandError{config.ExitVerifyFailed, fmt.Errorf("verification failed with status %s (%d mismatches)", rep.Status, len(rep.Mismatches))}
			}
			return nil
		},
	}
	cmd.Flags().StringVarP(&configPath, "config", "c", "", "Path to job configuration YAML/JSON")
	cmd.Flags().StringVarP(&planPath, "plan", "p", "", "Path to plan.json")
	cmd.Flags().StringVar(&jobID, "job", "", "Optional explicit job ID or name")
	cmd.Flags().StringVar(&targetDSN, "target-dsn", "", "Optional explicit target PostgreSQL DSN")
	cmd.Flags().StringVarP(&outPath, "report", "r", "", "Optional path to write JSON verify report")
	return cmd
}

func newPublishCmd() *cobra.Command {
	var configPath string
	var planPath string
	var jobID string
	var appRole string
	var targetDSN string
	var outPath string

	cmd := &cobra.Command{
		Use:   "publish",
		Short: "Publish a VERIFIED shadow graph to the target graph name",
		RunE: func(cmd *cobra.Command, args []string) error {
			var cfg *config.JobConfig
			var doc *config.PlanDocument
			if strings.TrimSpace(configPath) != "" || strings.TrimSpace(planPath) != "" {
				var err error
				cfg, doc, err = loadConfigOrPlan(configPath, planPath)
				if err != nil {
					return err
				}
				if strings.TrimSpace(jobID) == "" && doc != nil {
					jobID = doc.PlanHash
				}
			}
			planHash := ""
			if doc != nil {
				planHash = doc.PlanHash
			}
			if err := checkOutput(outPath, cfg, configPath, planPath); err != nil {
				return err
			}
			rec, err := job.ExecutePublish(cmd.Context(), cfg, jobID, appRole, targetDSN, planHash)
			if err != nil {
				return err
			}
			rep := report.NewPublishReport(rec, appRole)
			return writeOutputReport(outPath, rep)
		},
	}
	cmd.Flags().StringVarP(&configPath, "config", "c", "", "Optional path to job configuration YAML/JSON")
	cmd.Flags().StringVarP(&planPath, "plan", "p", "", "Optional path to plan.json")
	cmd.Flags().StringVar(&jobID, "job", "", "Job ID or name to publish")
	cmd.Flags().StringVar(&appRole, "grant-read-role", "", "Optional database role to grant read access on the graph")
	cmd.Flags().StringVar(&targetDSN, "target-dsn", "", "Optional explicit target PostgreSQL DSN")
	cmd.Flags().StringVarP(&outPath, "report", "r", "", "Optional path to write JSON publish report")
	return cmd
}

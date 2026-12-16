package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/schema"
	"github.com/spf13/cobra"
)

// schemaCmd exposes offline and HTTP-admin schema validation, directory audit,
// and registration commands. It overrides PersistentPreRunE/PersistentPostRunE
// so offline commands never dial gRPC.
func schemaCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "schema",
		Short: "Validate, audit, and register topic schemas (JSON Schema, Avro, Protobuf)",
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			return nil
		},
		PersistentPostRunE: func(cmd *cobra.Command, args []string) error {
			return nil
		},
	}

	cmd.AddCommand(
		schemaValidateCmd(),
		schemaCheckDirCmd(),
		schemaRegisterCmd(),
	)
	return cmd
}

func schemaValidateCmd() *cobra.Command {
	var schemaFile string
	var schemaType string
	var payloadFile string
	var payloadInline string

	cmd := &cobra.Command{
		Use:   "validate",
		Short: "Strictly compile a schema file offline and optionally test a sample payload",
		RunE: func(cmd *cobra.Command, args []string) error {
			if schemaFile == "" {
				return fmt.Errorf("--file is required")
			}
			st, err := schema.ParseType(schemaType)
			if err != nil {
				return err
			}
			defBytes, err := os.ReadFile(schemaFile)
			if err != nil {
				return fmt.Errorf("read schema file: %w", err)
			}
			def := string(defBytes)
			if err := schema.ValidateDefinition(st, def); err != nil {
				return fmt.Errorf("schema validation failed: %w", err)
			}
			if payloadFile != "" && payloadInline != "" {
				return fmt.Errorf("pass either --payload-file or --payload, not both")
			}
			var payload []byte
			if payloadFile != "" {
				payload, err = os.ReadFile(payloadFile)
				if err != nil {
					return fmt.Errorf("read payload file: %w", err)
				}
			} else if payloadInline != "" {
				payload = []byte(payloadInline)
			}
			if len(payload) > 0 {
				if err := schema.ValidatePayload(st, def, payload); err != nil {
					return fmt.Errorf("payload validation failed: %w", err)
				}
				fmt.Fprintf(cmd.OutOrStdout(), "valid (%s schema and payload)\n", st)
				return nil
			}
			fmt.Fprintf(cmd.OutOrStdout(), "valid (%s schema)\n", st)
			return nil
		},
	}
	cmd.Flags().StringVarP(&schemaFile, "file", "f", "", "Path to schema definition file")
	cmd.Flags().StringVar(&schemaType, "type", "json", "Schema format: json, avro, or protobuf")
	cmd.Flags().StringVar(&payloadFile, "payload-file", "", "Optional path to sample payload file to validate")
	cmd.Flags().StringVar(&payloadInline, "payload", "", "Optional inline sample payload string to validate")
	return cmd
}

func schemaCheckDirCmd() *cobra.Command {
	var dataDir string
	var strict bool

	cmd := &cobra.Command{
		Use:   "check-dir",
		Short: "Audit stored <data-dir>/schemas files against strict v0.15+ validation",
		Long: "Inspects every stored schema JSON file in <data-dir>/schemas offline and\n" +
			"reports whether it compiles strictly under full Draft-07 / Draft 2020-12\n" +
			"validation, falls back to pre-v0.15.0 legacy validation, or is invalid.",
		RunE: func(cmd *cobra.Command, args []string) error {
			if dataDir == "" {
				return fmt.Errorf("--data-dir is required")
			}
			entries, err := schema.AuditDir(dataDir)
			if err != nil {
				return err
			}
			if len(entries) == 0 {
				fmt.Fprintf(cmd.OutOrStdout(), "no stored schemas found under %s\n", dataDir)
				return nil
			}
			var legacyCount, invalidCount int
			for _, e := range entries {
				switch e.Status {
				case schema.AuditStatusValid:
					fmt.Fprintf(cmd.OutOrStdout(), "OK      %s topic=%s version=%d type=%s\n", e.File, e.Topic, e.Version, e.Type)
				case schema.AuditStatusLegacyFallback:
					legacyCount++
					fmt.Fprintf(cmd.OutOrStdout(), "LEGACY  %s topic=%s version=%d type=%s error=%q\n", e.File, e.Topic, e.Version, e.Type, e.Error)
				default:
					invalidCount++
					fmt.Fprintf(cmd.OutOrStdout(), "INVALID %s topic=%s version=%d type=%s error=%q\n", e.File, e.Topic, e.Version, e.Type, e.Error)
				}
			}
			if invalidCount > 0 {
				return fmt.Errorf("%d invalid schema file(s) found", invalidCount)
			}
			if strict && legacyCount > 0 {
				return fmt.Errorf("%d schema file(s) require legacy fallback (--strict)", legacyCount)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&dataDir, "data-dir", "", "Node data directory containing schemas/")
	cmd.Flags().BoolVar(&strict, "strict", false, "Exit non-zero if any stored schema requires pre-v0.15.0 legacy fallback")
	return cmd
}

func schemaRegisterCmd() *cobra.Command {
	var httpURL string
	var topic string
	var schemaFile string
	var schemaType string
	var compatMode string
	var dryRun bool
	var payloadInline string

	cmd := &cobra.Command{
		Use:   "register",
		Short: "Register (or --dry-run validate) a schema via a node's HTTP admin API",
		Long: "Registers a schema via POST /api/admin/schemas (or validates without\n" +
			"persisting via POST /api/admin/schema/validate when --dry-run is set).\n\n" +
			"In a cluster, any node forwards the change to the Raft leader, commits\n" +
			"it to the cluster metadata log, and mirrors it under <data-dir>/schemas\n" +
			"on every node once all voters support schema-registry/1. In standalone\n" +
			"mode, the schema is stored locally under <data-dir>/schemas.",
		RunE: func(cmd *cobra.Command, args []string) error {
			if topic == "" && !dryRun {
				return fmt.Errorf("--topic is required")
			}
			if schemaFile == "" {
				return fmt.Errorf("--file is required")
			}
			st, err := schema.ParseType(schemaType)
			if err != nil {
				return err
			}
			if compatMode != "" {
				parsedMode, err := schema.ParseCompatibilityMode(compatMode)
				if err != nil {
					return err
				}
				compatMode = string(parsedMode)
			}
			defBytes, err := os.ReadFile(schemaFile)
			if err != nil {
				return fmt.Errorf("read schema file: %w", err)
			}

			httpClient, err := buildAdminHTTPClient()
			if err != nil {
				return err
			}

			endpoint := strings.TrimRight(httpURL, "/") + "/api/admin/schemas"
			body := map[string]string{
				"topic":      topic,
				"type":       string(st),
				"definition": string(defBytes),
			}
			if compatMode != "" {
				body["compatibility_mode"] = compatMode
			}
			if dryRun {
				endpoint = strings.TrimRight(httpURL, "/") + "/api/admin/schema/validate"
				if payloadInline != "" {
					body["payload"] = payloadInline
				}
			}

			rawReq, err := json.Marshal(body)
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(rawReq))
			if err != nil {
				return err
			}
			req.Header.Set("Content-Type", "application/json")
			if jwtToken != "" {
				req.Header.Set("Authorization", "Bearer "+jwtToken)
			}
			resp, err := httpClient.Do(req)
			if err != nil {
				return fmt.Errorf("request %s: %w", endpoint, err)
			}
			defer resp.Body.Close()
			respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
			if resp.StatusCode >= 300 {
				return fmt.Errorf("server returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
			}
			fmt.Fprintln(cmd.OutOrStdout(), strings.TrimSpace(string(respBody)))
			return nil
		},
	}
	cmd.Flags().StringVar(&httpURL, "http-url", "http://localhost:8080", "Target node HTTP admin base URL")
	cmd.Flags().StringVar(&topic, "topic", "", "Topic name")
	cmd.Flags().StringVarP(&schemaFile, "file", "f", "", "Path to schema definition file")
	cmd.Flags().StringVar(&schemaType, "type", "json", "Schema format: json, avro, or protobuf")
	cmd.Flags().StringVar(&compatMode, "compat", "", "Optional compatibility mode: NONE, BACKWARD, FORWARD, or FULL")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Validate against the server without registering")
	cmd.Flags().StringVar(&payloadInline, "payload", "", "Optional inline sample payload (used with --dry-run)")
	return cmd
}

func buildAdminHTTPClient() (*http.Client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if tlsEnabled || tlsCAFile != "" || tlsCertFile != "" || tlsSkipVerify {
		tlsCfg := &tls.Config{
			InsecureSkipVerify: tlsSkipVerify,
			MinVersion:         tls.VersionTLS12,
		}
		if tlsCAFile != "" {
			caPEM, err := os.ReadFile(tlsCAFile)
			if err != nil {
				return nil, fmt.Errorf("read CA cert: %w", err)
			}
			roots := x509.NewCertPool()
			if !roots.AppendCertsFromPEM(caPEM) {
				return nil, fmt.Errorf("parse CA cert: no certificates loaded")
			}
			tlsCfg.RootCAs = roots
		}
		if tlsCertFile != "" && tlsKeyFile != "" {
			cert, err := tls.LoadX509KeyPair(tlsCertFile, tlsKeyFile)
			if err != nil {
				return nil, fmt.Errorf("load client cert/key: %w", err)
			}
			tlsCfg.Certificates = []tls.Certificate{cert}
		}
		transport.TLSClientConfig = tlsCfg
	}
	return &http.Client{Transport: transport, Timeout: 10 * time.Second}, nil
}

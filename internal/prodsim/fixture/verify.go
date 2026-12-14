// SPDX-License-Identifier: MIT

package fixture

import (
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
)

// ResolveManifestPath accepts either a fixture directory or a manifest JSON path.
func ResolveManifestPath(dirOrManifestPath string) (string, error) {
	if strings.TrimSpace(dirOrManifestPath) == "" {
		return "", errors.New("fixture path is required")
	}
	info, err := os.Stat(dirOrManifestPath)
	if err != nil {
		return "", err
	}
	if info.IsDir() {
		return filepath.Join(dirOrManifestPath, "manifest.json"), nil
	}
	return dirOrManifestPath, nil
}

// ReadManifest reads and unmarshals manifest.json without scanning shard files.
func ReadManifest(dirOrManifestPath string) (Manifest, error) {
	manifestPath, err := ResolveManifestPath(dirOrManifestPath)
	if err != nil {
		return Manifest{}, err
	}
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return Manifest{}, err
	}
	var manifest Manifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return Manifest{}, err
	}
	if manifest.Version != ManifestVersion {
		return Manifest{}, fmt.Errorf("unsupported manifest version %d", manifest.Version)
	}
	return manifest, nil
}

// Verify validates manifest.json and every CSV shard on disk against its recorded SHA-256, size, header, and row count.
func Verify(dirOrManifestPath string) (Manifest, error) {
	manifestPath, err := ResolveManifestPath(dirOrManifestPath)
	if err != nil {
		return Manifest{}, err
	}
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return Manifest{}, err
	}
	var manifest Manifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return Manifest{}, err
	}
	if manifest.Version != ManifestVersion {
		return Manifest{}, fmt.Errorf("unsupported manifest version %d", manifest.Version)
	}
	expectedPlan, err := BuildPlan(manifest.Plan.Phase)
	if manifest.Delta != nil {
		if manifest.Delta.Percent != 1 || len(manifest.Delta.BaseRoot) != 64 {
			return Manifest{}, errors.New("manifest delta metadata is invalid")
		}
		if _, err := hex.DecodeString(manifest.Delta.BaseRoot); err != nil {
			return Manifest{}, errors.New("manifest delta base root is not hex")
		}
		expectedPlan, err = deltaPlan(manifest.Delta.BasePhase, manifest.Delta.Kind)
	}
	if err != nil {
		return Manifest{}, err
	}
	if !reflect.DeepEqual(manifest.Plan, expectedPlan) {
		return Manifest{}, errors.New("manifest plan does not match canonical phase plan")
	}

	root := filepath.Dir(manifestPath)
	vertexRows := make(map[string]int64, len(manifest.Plan.VertexSpecs))
	edgeRows := make(map[string]int64, len(manifest.Plan.EdgeSpecs))
	seenPaths := make(map[string]struct{}, len(manifest.Files))
	for index, entry := range manifest.Files {
		if index > 0 && manifest.Files[index-1].Path >= entry.Path {
			return Manifest{}, fmt.Errorf("manifest files are not sorted at %q", entry.Path)
		}
		if !isSafeRelativePath(entry.Path) {
			return Manifest{}, fmt.Errorf("unsafe manifest path %q", entry.Path)
		}
		if _, exists := seenPaths[entry.Path]; exists {
			return Manifest{}, fmt.Errorf("duplicate manifest path %q", entry.Path)
		}
		seenPaths[entry.Path] = struct{}{}

		if err := verifyFile(filepath.Join(root, filepath.FromSlash(entry.Path)), entry); err != nil {
			return Manifest{}, err
		}
		switch entry.Kind {
		case "node":
			vertexRows[entry.Name] += entry.Rows
		case "edge":
			edgeRows[entry.Name] += entry.Rows
		default:
			return Manifest{}, fmt.Errorf("unsupported file kind %q", entry.Kind)
		}
	}

	for _, item := range manifest.Plan.VertexSpecs {
		if vertexRows[item.Label] != item.Count {
			return Manifest{}, fmt.Errorf("vertex %s rows=%d, expected %d", item.Label, vertexRows[item.Label], item.Count)
		}
	}
	for _, item := range manifest.Plan.EdgeSpecs {
		if edgeRows[item.Type] != item.Count {
			return Manifest{}, fmt.Errorf("edge %s rows=%d, expected %d", item.Type, edgeRows[item.Type], item.Count)
		}
	}

	if got := manifestRootWithDelta(manifest.Files, manifest.Delta); got != manifest.RootSHA256 {
		return Manifest{}, fmt.Errorf("manifest root sha256=%s, expected %s", manifest.RootSHA256, got)
	}
	return manifest, nil
}

func verifyFile(path string, entry FileEntry) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()

	hasher := sha256.New()
	counter := &byteCounter{}
	reader := csv.NewReader(io.TeeReader(file, io.MultiWriter(hasher, counter)))

	header, err := reader.Read()
	if err != nil {
		return fmt.Errorf("read header of %s: %w", entry.Path, err)
	}
	expectedHeader := VertexCSVHeader
	if entry.Kind == "edge" {
		expectedHeader = EdgeCSVHeader
	}
	if !slices.Equal(header, expectedHeader) {
		return fmt.Errorf("header mismatch in %s: got %v, expected %v", entry.Path, header, expectedHeader)
	}
	reader.FieldsPerRecord = len(expectedHeader)

	var rows int64
	for {
		_, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("parse csv row in %s: %w", entry.Path, err)
		}
		rows++
	}
	if rows != entry.Rows {
		return fmt.Errorf("file %s rows=%d, expected %d", entry.Path, rows, entry.Rows)
	}
	if counter.count != entry.Bytes {
		return fmt.Errorf("file %s bytes=%d, expected %d", entry.Path, counter.count, entry.Bytes)
	}
	if got := hex.EncodeToString(hasher.Sum(nil)); got != entry.SHA256 {
		return fmt.Errorf("file %s sha256=%s, expected %s", entry.Path, got, entry.SHA256)
	}
	return nil
}

func isSafeRelativePath(path string) bool {
	if path == "" || strings.HasPrefix(path, "/") || strings.Contains(path, `\`) {
		return false
	}
	clean := filepath.ToSlash(filepath.Clean(filepath.FromSlash(path)))
	return clean == path && clean != "." && !strings.HasPrefix(clean, "../")
}

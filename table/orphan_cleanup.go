// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package table

import (
	"context"
	"errors"
	"fmt"
	stdfs "io/fs"
	"net/url"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"time"

	iceio "github.com/apache/iceberg-go/io"
)

// PrefixMismatchMode defines how to handle cases where candidate files have different
// URI schemes or authorities compared to table location during orphan cleanup.
// This is useful when files may be referenced using different but equivalent schemes
// (e.g., s3:// vs s3a:// vs s3n://) or when cleaning up files across different locations.
type PrefixMismatchMode int

const (
	// PrefixMismatchError causes cleanup to fail with an error when candidate files
	// have URI schemes/authorities that don't match the table location and are not
	// covered by configured equivalences. This is the safest default behavior.
	PrefixMismatchError PrefixMismatchMode = iota // default

	// PrefixMismatchIgnore skips candidate files that have mismatched URI schemes/authorities
	// without treating it as an error. Files are silently ignored and not considered for deletion.
	PrefixMismatchIgnore

	// PrefixMismatchDelete treats candidate files with mismatched URI schemes/authorities
	// as orphans and includes them for deletion. Use with caution as this may delete
	// files from unexpected locations.
	PrefixMismatchDelete
)

func (p PrefixMismatchMode) String() string {
	switch p {
	case PrefixMismatchError:
		return "ERROR"
	case PrefixMismatchIgnore:
		return "IGNORE"
	case PrefixMismatchDelete:
		return "DELETE"
	default:
		return "UNKNOWN"
	}
}

// OrphanCleanupConfig holds configuration for orphan file cleanup operations.
type orphanCleanupConfig struct {
	location           string
	olderThan          time.Duration
	dryRun             bool
	deleteFunc         func(string) error
	maxConcurrency     int
	prefixMismatchMode PrefixMismatchMode
	equalSchemes       map[string]string
	equalAuthorities   map[string]string
}

type OrphanCleanupOption func(*orphanCleanupConfig)

// WithLocation names the orphan scan root explicitly. It is honoured as given and
// skips the anchoring DeleteOrphanFiles otherwise applies, so the caller owns the
// choice: a root wider than the table sweeps whatever else lives under it.
func WithLocation(location string) OrphanCleanupOption {
	return func(cfg *orphanCleanupConfig) {
		cfg.location = location
	}
}

func WithFilesOlderThan(duration time.Duration) OrphanCleanupOption {
	return func(cfg *orphanCleanupConfig) {
		cfg.olderThan = duration
	}
}

func WithDryRun(enabled bool) OrphanCleanupOption {
	return func(cfg *orphanCleanupConfig) {
		cfg.dryRun = enabled
	}
}

// WithDeleteFunc sets a custom delete function. If not provided, the table's FileIO
// delete method will be used.
func WithDeleteFunc(deleteFunc func(string) error) OrphanCleanupOption {
	return func(cfg *orphanCleanupConfig) {
		cfg.deleteFunc = deleteFunc
	}
}

// WithMaxConcurrency sets the maximum number of goroutines for parallel deletion.
// Defaults to a reasonable number based on the system. Only used when deleteFunc is nil or when
// the FileIO doesn't support bulk operations.
func WithMaxConcurrency(maxWorkers int) OrphanCleanupOption {
	return func(cfg *orphanCleanupConfig) {
		if maxWorkers > 0 {
			cfg.maxConcurrency = maxWorkers
		}
	}
}

// WithPrefixMismatchMode sets how to handle situations when metadata references files
// that match listed files except for authority/scheme differences.
func WithPrefixMismatchMode(mode PrefixMismatchMode) OrphanCleanupOption {
	return func(cfg *orphanCleanupConfig) {
		cfg.prefixMismatchMode = mode
	}
}

// WithEqualSchemes specifies schemes that should be considered equivalent.
// For example, map["s3,s3a,s3n"] = "s3" treats all S3 scheme variants as equivalent.
// The key can be a comma-separated list of schemes that map to the value scheme.
func WithEqualSchemes(schemes map[string]string) OrphanCleanupOption {
	return func(cfg *orphanCleanupConfig) {
		if cfg.equalSchemes == nil {
			cfg.equalSchemes = make(map[string]string)
		}
		for k, v := range schemes {
			cfg.equalSchemes[k] = v
		}
	}
}

// WithEqualAuthorities specifies authorities that should be considered equivalent.
// For example, map["endpoint1.s3.amazonaws.com,endpoint2.s3.amazonaws.com"] = "s3.amazonaws.com"
// treats different S3 endpoints as equivalent. The key can be a comma-separated list.
func WithEqualAuthorities(authorities map[string]string) OrphanCleanupOption {
	return func(cfg *orphanCleanupConfig) {
		if cfg.equalAuthorities == nil {
			cfg.equalAuthorities = make(map[string]string)
		}
		for k, v := range authorities {
			cfg.equalAuthorities[k] = v
		}
	}
}

// ErrOrphanScanRefused is returned when DeleteOrphanFiles has no location to
// scan that the loaded metadata file vouches for and the caller named none.
var ErrOrphanScanRefused = errors.New("orphan scan root does not agree with the loaded metadata file")

// orphanScanRoot picks the default orphan scan root (caver-go#9630).
//
// The scan used to start at the location field of the parsed metadata, and
// that field is a string in metadata.json: one in-place plant that moved it to
// another table's directory, with no commit at all, made orphan cleanup on the
// planted table list the other table's head and data as orphans and delete
// them. The root is now anchored the way the expire cleanup is (redeye.18,
// caver-go#9525): the parent of the directory of the metadata file the table
// was loaded from, the path the catalog pointer named, which the file's
// contents cannot move. The parsed location must name that same directory; if
// it does not, or there is no loaded path to anchor on, the scan is refused
// with ErrOrphanScanRefused rather than guessed. A table whose loaded metadata
// directory is not named metadata (write.metadata.path moved it) is refused
// before any comparison, because the parent of such a directory can be a
// warehouse or a shared metadata root that a planted location would agree
// with: pass WithLocation to name the root explicitly.
//
// The parsed location is what gets scanned once it agrees, spelled as the
// table spells it, so the walk and the referenced set normalise exactly as
// they did before.
func orphanScanRoot(fsBase, location, loadedLoc string) (string, error) {
	metaDir, ok := loadedMetadataDir(fsBase, loadedLoc)
	if !ok {
		return "", fmt.Errorf("%w: no loaded metadata path to anchor on (%q), name the root with WithLocation", ErrOrphanScanRefused, loadedLoc)
	}
	i := strings.LastIndexByte(metaDir, '/')
	if i <= 0 {
		return "", fmt.Errorf("%w: loaded metadata directory %q has no parent", ErrOrphanScanRefused, metaDir)
	}
	root := metaDir[:i]
	// The loaded directory must BE <location>/metadata. Without this, a table that
	// keeps its metadata elsewhere (write.metadata.path, say s3://b/meta/t) could have
	// location planted onto that directory's parent (s3://b/meta) and agree, making the
	// scan root a warehouse or a shared metadata root that holds every other table.
	if metaDir[i+1:] != "metadata" {
		return "", fmt.Errorf("%w: loaded metadata directory %q is not <location>/metadata, name the root with WithLocation", ErrOrphanScanRefused, metaDir)
	}
	if location == "" || !sameStorageDir(root, iceio.JoinBase(fsBase, location)) {
		return "", fmt.Errorf("%w: loaded from %q, the metadata names location %q", ErrOrphanScanRefused, metaDir, location)
	}

	return location, nil
}

type OrphanCleanupResult struct {
	OrphanFileLocations []string
	DeletedFiles        []string
	TotalSizeBytes      int64
}

// DeleteOrphanFiles lists, and unless WithDryRun deletes, files under the scan
// root that no snapshot references. Without WithLocation the root is anchored to
// the metadata file the table was loaded from (see orphanScanRoot): a table with
// no loaded path, whose metadata lives outside <location>/metadata, or whose
// location disagrees with that file is refused with ErrOrphanScanRefused and
// nothing is listed or deleted.
func (t Table) DeleteOrphanFiles(ctx context.Context, opts ...OrphanCleanupOption) (OrphanCleanupResult, error) {
	cfg := &orphanCleanupConfig{
		location:           "",             // empty means use table's data location
		olderThan:          72 * time.Hour, // 3 days ago
		dryRun:             false,
		deleteFunc:         nil,
		maxConcurrency:     runtime.GOMAXPROCS(0), // default to number of CPUs
		prefixMismatchMode: PrefixMismatchError,   // default to safest mode
		equalSchemes:       nil,                   // no scheme equivalence by default
		equalAuthorities:   nil,                   // no authority equivalence by default
	}

	// Apply functional options
	for _, opt := range opts {
		opt(cfg)
	}

	return t.executeOrphanCleanup(ctx, cfg)
}

func (t Table) executeOrphanCleanup(ctx context.Context, cfg *orphanCleanupConfig) (OrphanCleanupResult, error) {
	fs, err := t.fsF(ctx)
	if err != nil {
		return OrphanCleanupResult{}, fmt.Errorf("failed to get filesystem: %w", err)
	}

	scanLocation := cfg.location
	if scanLocation == "" {
		scanLocation, err = orphanScanRoot(iceio.PathBaseOf(fs), t.metadata.Location(), t.metadataLocation)
		if err != nil {
			return OrphanCleanupResult{}, err
		}
	}
	// A strict-layout table scans only its own plain layout: the loaded metadata
	// must sit in <location>/metadata with no property moving files elsewhere,
	// and an explicit root must be the location itself, so a planted location
	// that agrees with a shared or warehouse-rooted metadata directory, or a
	// caller-named root outside the table, never widens what a delete reaches
	// (caver-go#9633).
	// A catalog that confirms the table's location (caver-go#9633, option A):
	// the metadata must agree with it and the root scanned, anchored or
	// caller-named, must be under it.
	if confirmed, ok, cerr := t.confirmedLocation(ctx); cerr != nil {
		return OrphanCleanupResult{}, cerr
	} else if ok {
		base := iceio.PathBaseOf(fs)
		if err := CheckConfirmedLocation(base, t.metadata, confirmed); err != nil {
			return OrphanCleanupResult{}, err
		}
		if !storageDirUnder(iceio.JoinBase(base, scanLocation), iceio.JoinBase(base, confirmed)) {
			return OrphanCleanupResult{}, fmt.Errorf("%w: scan root %q is outside the confirmed location %q", ErrConfirmedLocationRefused, scanLocation, confirmed)
		}
	}
	if t.strictLayout {
		base := iceio.PathBaseOf(fs)
		if err := CheckStrictLayout(base, t.metadata, t.metadataLocation); err != nil {
			return OrphanCleanupResult{}, err
		}
		if !sameStorageDir(iceio.JoinBase(base, scanLocation), iceio.JoinBase(base, t.metadata.Location())) {
			return OrphanCleanupResult{}, fmt.Errorf("%w: scan root %q is not the table location %q", ErrStrictLayoutRefused, scanLocation, t.metadata.Location())
		}
	}

	referencedFiles, err := t.getReferencedFiles(fs)
	if err != nil {
		return OrphanCleanupResult{}, fmt.Errorf("failed to get referenced files: %w", err)
	}

	allFiles, totalSize, err := t.scanFiles(ctx, fs, scanLocation, cfg)
	if err != nil {
		return OrphanCleanupResult{}, fmt.Errorf("failed to scan files: %w", err)
	}

	orphanFiles, err := identifyOrphanFiles(allFiles, referencedFiles, cfg)
	if err != nil {
		return OrphanCleanupResult{}, fmt.Errorf("failed to identify orphan files: %w", err)
	}

	result := OrphanCleanupResult{
		OrphanFileLocations: orphanFiles,
		TotalSizeBytes:      totalSize,
	}

	if cfg.dryRun {
		return result, nil
	}
	deletedFiles, err := deleteFiles(ctx, fs, orphanFiles, cfg)
	if err != nil {
		return OrphanCleanupResult{}, fmt.Errorf("failed to delete orphan files: %w", err)
	}

	result.DeletedFiles = deletedFiles

	return result, nil
}

// getReferencedFiles collects all files referenced by table metadata: previous metadata
// files, statistics and partition-statistics paths (Puffin, etc.), and all paths reachable
// from current snapshots (manifest lists, manifests, data files).
func (t Table) getReferencedFiles(fs iceio.IO) (map[string]bool, error) {
	referenced := make(map[string]bool)
	metadata := t.metadata

	for entry := range metadata.PreviousFiles() {
		referenced[entry.MetadataFile] = true
	}
	referenced[t.metadataLocation] = true

	// Add version hint file (for Hadoop-style tables)
	// Following Java's ReachableFileUtil.versionHintLocation() logic:
	versionHintPath := filepath.Join(metadata.Location(), "metadata", "version-hint.text")
	referenced[versionHintPath] = true

	for sf := range metadata.Statistics() {
		// Guard against malformed metadata; statistics-path is required per spec.
		if sf.StatisticsPath != "" {
			referenced[sf.StatisticsPath] = true
		}
	}
	for psf := range metadata.PartitionStatistics() {
		// Guard against malformed metadata; statistics-path is required per spec.
		if psf.StatisticsPath != "" {
			referenced[psf.StatisticsPath] = true
		}
	}

	// Snapshot offloading: every segment in the chain is live metadata.
	segs, err := SegmentChainPaths(metadata, fs)
	if err != nil {
		return nil, fmt.Errorf("failed to read the snapshot segment chain: %w", err)
	}
	for _, p := range segs {
		referenced[p] = true
	}

	// The lists and manifests are read through the table's ManifestReadIO, the
	// same hook every commit-path read goes through, so whatever rule the catalog
	// installed there (path containment, an entry-point decode) is applied to the
	// scan's reads too. The fork only routes the read; what is refused is the
	// hook's decision, and a scan whose read is refused lists and deletes nothing
	// (caver-go#9638).
	mfs := t.manifestIO(fs)
	for _, snapshot := range metadata.Snapshots() {
		if snapshot.ManifestList != "" {
			referenced[iceio.JoinBase(iceio.PathBaseOf(fs), snapshot.ManifestList)] = true
		}

		manifestFiles, err := snapshot.Manifests(mfs)
		if err != nil {
			return nil, fmt.Errorf("failed to read manifests for snapshot %d: %w", snapshot.SnapshotID, err)
		}

		for _, manifest := range manifestFiles {
			referenced[manifest.FilePath()] = true

			// discardDeleted=true: skip DELETED-status entries when
			// computing the reachable file set. A DELETED entry is
			// not live in this snapshot and should not pin the file
			// against orphan cleanup once the snapshot that
			// originally held it live has been expired.
			// This matches iceberg-java and pyiceberg behavior.
			for entry, err := range manifest.Entries(mfs, true) {
				if err != nil {
					return nil, fmt.Errorf("failed to read manifest entries: %w", err)
				}
				referenced[entry.DataFile().FilePath()] = true
			}
		}
	}

	return referenced, nil
}

// scanFiles walks every file under location. The walk is the long part of an orphan
// scan (on a large warehouse it is the whole warehouse, about 1.09M objects on caver-go's
// csc scheduler) and the fs/blob walkers take no context, so ctx is checked here, on every
// entry: a canceled scan stops at the next file instead of listing to the end and handing
// its budget's overrun to whatever the caller runs next (caver-go#13475).
func (t Table) scanFiles(ctx context.Context, fs iceio.IO, location string, cfg *orphanCleanupConfig) ([]string, int64, error) {
	var allFiles []string
	var totalSize int64

	err := walkDirectory(fs, location, func(path string, info stdfs.FileInfo) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}

		cutOffTime := time.Now().Add(-cfg.olderThan)
		if !info.ModTime().Before(cutOffTime) {
			return nil // Skip files that are newer than or equal to the threshold
		}

		allFiles = append(allFiles, path)
		totalSize += info.Size()

		return nil
	})
	if err != nil {
		return nil, 0, err
	}

	return allFiles, totalSize, nil
}

func walkDirectory(fsys iceio.IO, root string, fn func(path string, info stdfs.FileInfo) error) error {
	// Prefer ListableIO when available.
	if listable, ok := fsys.(iceio.ListableIO); ok {
		return listable.WalkDir(root, func(path string, d stdfs.DirEntry, err error) error {
			if err != nil {
				// A file or directory listed a moment ago and gone by the time it is
				// visited is the normal case while another writer drops a table under
				// the same warehouse (caver-go#4535); skip it rather than fail the
				// whole scan. A vanished file is by definition not an orphan to delete.
				if errors.Is(err, stdfs.ErrNotExist) {
					if d != nil && d.IsDir() {
						return stdfs.SkipDir
					}
					return nil
				}
				return err
			}

			if d.IsDir() {
				return nil
			}

			info, err := d.Info()
			if err != nil {
				if errors.Is(err, stdfs.ErrNotExist) {
					return nil
				}
				return err
			}

			return fn(path, info)
		})
	}

	// Fallback to original implementation for IO types that don't
	// implement ListableIO yet.
	switch v := fsys.(type) {
	case iceio.LocalFS:
		cleanRoot := strings.TrimPrefix(root, "file://")
		if cleanRoot == "" {
			cleanRoot = "."
		}

		return filepath.WalkDir(cleanRoot, makeFileWalkFunc(fn, func(path string) string {
			return path
		}))

	default:
		// For blob storage: direct field access since we know the structure.
		bucket := getBucketName(v)

		parsed, err := url.Parse(root)
		if err != nil {
			return fmt.Errorf("invalid URL %s: %w", root, err)
		}

		walkPath := strings.TrimPrefix(parsed.Path, "/")
		if walkPath == "" {
			walkPath = "."
		}

		return stdfs.WalkDir(bucket, walkPath, makeFileWalkFunc(fn, func(path string) string {
			return parsed.Scheme + "://" + parsed.Host + "/" + path
		}))
	}
}

// getBucketName gets the Bucket field from blob storage - absolute minimal approach.
func getBucketName(fsys iceio.IO) stdfs.FS {
	v := reflect.ValueOf(fsys).Elem()

	return v.FieldByName("Bucket").Interface().(stdfs.FS)
}

// makeFileWalkFunc creates a WalkDirFunc that processes only files with path transformation.
func makeFileWalkFunc(fn func(path string, info stdfs.FileInfo) error, pathTransform func(string) string) stdfs.WalkDirFunc {
	return func(path string, d stdfs.DirEntry, err error) error {
		if err != nil {
			// Same rule as the ListableIO walk (caver-go#4535): an entry that vanished
			// between listing and visiting is skipped, not fatal.
			if errors.Is(err, stdfs.ErrNotExist) {
				if d != nil && d.IsDir() {
					return stdfs.SkipDir
				}
				return nil
			}
			return err
		}

		if d.IsDir() {
			return nil
		}

		info, err := d.Info()
		if err != nil {
			if errors.Is(err, stdfs.ErrNotExist) {
				return nil
			}
			return err
		}

		return fn(pathTransform(path), info)
	}
}

func identifyOrphanFiles(allFiles []string, referencedFiles map[string]bool, cfg *orphanCleanupConfig) ([]string, error) {
	normalizedReferencedFiles := make(map[string]string)
	for refPath := range referencedFiles {
		normalizedPath := normalizeFilePath(refPath, cfg)
		normalizedReferencedFiles[normalizedPath] = refPath
		// Also include the original path for direct lookup
		normalizedReferencedFiles[refPath] = refPath
	}

	var orphans []string

	for _, file := range allFiles {
		isOrphan, err := isFileOrphan(file, referencedFiles, normalizedReferencedFiles, cfg)
		if err != nil {
			return nil, fmt.Errorf("failed to determine if file %s is orphan: %w", file, err)
		}

		if isOrphan {
			orphans = append(orphans, file)
		}
	}

	return orphans, nil
}

func isFileOrphan(file string, referencedFiles map[string]bool, normalizedReferencedFiles map[string]string, cfg *orphanCleanupConfig) (bool, error) {
	normalizedFile := normalizeFilePath(file, cfg)

	if referencedFiles[file] || referencedFiles[normalizedFile] {
		return false, nil
	}

	if originalPath, exists := normalizedReferencedFiles[normalizedFile]; exists {
		err := checkPrefixMismatch(originalPath, file, cfg)
		if err != nil {
			return false, err
		}

		return false, nil
	}

	return true, nil
}

func deleteFiles(ctx context.Context, fs iceio.IO, orphanFiles []string, cfg *orphanCleanupConfig) ([]string, error) {
	if len(orphanFiles) == 0 {
		return nil, nil
	}

	// Use bulk delete when available and no custom deleteFunc is set.
	if cfg.deleteFunc == nil {
		if bulk, ok := fs.(iceio.BulkRemovableIO); ok {
			return bulk.DeleteFiles(ctx, orphanFiles)
		}
	}

	if cfg.maxConcurrency == 1 {
		return deleteFilesSequential(fs, orphanFiles, cfg)
	}

	return deleteFilesParallel(fs, orphanFiles, cfg)
}

func deleteFilesSequential(fs iceio.IO, orphanFiles []string, cfg *orphanCleanupConfig) ([]string, error) {
	var deletedFiles []string

	deleteFunc := fs.Remove
	if cfg.deleteFunc != nil {
		deleteFunc = cfg.deleteFunc
	}

	var result error
	for _, file := range orphanFiles {
		if err := deleteFunc(file); err != nil {
			result = errors.Join(result, fmt.Errorf("failed to delete orphan file %s: %w", file, err))

			continue
		}
		deletedFiles = append(deletedFiles, file)
	}

	return deletedFiles, result
}

func deleteFilesParallel(fs iceio.IO, orphanFiles []string, cfg *orphanCleanupConfig) ([]string, error) {
	deleteFunc := fs.Remove
	if cfg.deleteFunc != nil {
		deleteFunc = cfg.deleteFunc
	}

	in := make(chan string, cfg.maxConcurrency)
	out := make(chan string, cfg.maxConcurrency)
	errList := make([][]error, cfg.maxConcurrency)

	go func() {
		defer close(in)
		for _, file := range orphanFiles {
			in <- file
		}
	}()

	var wg sync.WaitGroup
	wg.Add(cfg.maxConcurrency)
	for i := 0; i < cfg.maxConcurrency; i++ {
		go func(workerID int) {
			defer wg.Done()
			for file := range in {
				if err := deleteFunc(file); err != nil {
					errList[workerID] = append(errList[workerID], fmt.Errorf("failed to delete orphan file %s: %w", file, err))
				} else {
					out <- file
				}
			}
		}(i)
	}

	go func() {
		wg.Wait()
		close(out)
	}()

	deletedFiles := make([]string, 0, len(orphanFiles))
	for file := range out {
		deletedFiles = append(deletedFiles, file)
	}

	var allErrors []error
	for _, workerErrors := range errList {
		allErrors = append(allErrors, workerErrors...)
	}
	err := errors.Join(allErrors...)

	return deletedFiles, err
}

// normalizeFilePath normalizes file paths for comparison by handling different
// path representations that might refer to the same file, with support for
// scheme/authority equivalence as specified in the configuration.
//
// This implementation is based on Apache Iceberg's Java DeleteOrphanFiles action:
// https://github.com/apache/iceberg/blob/07c088fce9c54369864dcb6da16006e78206048b/spark/v3.5/spark/src/main/java/org/apache/iceberg/spark/actions/DeleteOrphanFilesSparkAction.java#L1
//
// The normalization logic specifically follows the ToFileURI.toFileURI() method (lines 542-548):
// - Line 545: scheme = equalSchemes.getOrDefault(uri.getScheme(), uri.getScheme())
// - Line 546: authority = equalAuthorities.getOrDefault(uri.getAuthority(), uri.getAuthority())
//
// See also: https://iceberg.apache.org/docs/latest/maintenance/#remove-orphan-files
//
// Path normalization is essential for orphan cleanup because:
//  1. Files may be referenced using different but equivalent URI schemes (e.g., s3:// vs s3a:// vs s3n://)
//  2. Different authorities/endpoints may refer to the same storage (e.g., region-specific S3 endpoints)
//  3. Path separators and casing may vary across different systems and configurations
//  4. Without normalization, semantically identical paths would be treated as different,
//     leading to false positives in orphan detection
func normalizeFilePath(path string, cfg *orphanCleanupConfig) string {
	// Handle URL-based paths (s3://, gs://, etc.)
	if strings.Contains(path, "://") {
		return normalizeURLPath(path, cfg)
	} else {
		return normalizeNonURLPath(path)
	}
}

// normalizeURLPath normalizes URL-based file paths with scheme/authority equivalence.
//
// This function handles the complexities of cloud storage URIs where the same file
// can be referenced using different but semantically equivalent schemes and authorities.
//
// Examples of equivalent schemes (configured via equalSchemes):
//   - s3://bucket/path, s3a://bucket/path, s3n://bucket/path (all refer to S3)
//   - abfs://container@account.dfs.core.windows.net/path, abfss://container@account.dfs.core.windows.net/path (Azure)
//
// Examples of equivalent authorities (configured via equalAuthorities):
//   - s3://mybucket.s3.us-west-2.amazonaws.com/path vs s3://s3.us-west-2.amazonaws.com/mybucket/path
//   - Different regional endpoints that serve the same data
//
// Based on Apache Iceberg Java's DeleteOrphanFilesSparkAction.toFileURI() normalization (lines 542-548).
// https://github.com/apache/iceberg/blob/07c088fce9c54369864dcb6da16006e78206048b/spark/v3.5/spark/src/main/java/org/apache/iceberg/spark/actions/DeleteOrphanFilesSparkAction.java#L1
func normalizeURLPath(path string, cfg *orphanCleanupConfig) string {
	parsedURL, err := url.Parse(path)
	if err != nil {
		return normalizeNonURLPath(path)
	}

	normalizedScheme := applySchemeEquivalence(parsedURL.Scheme, cfg.equalSchemes)
	normalizedAuthority := applyAuthorityEquivalence(parsedURL.Host, cfg.equalAuthorities)
	normalizedURL := &url.URL{
		Scheme: normalizedScheme,
		Host:   normalizedAuthority,
		Path:   filepath.Clean(parsedURL.Path),
	}

	return normalizedURL.String()
}

// normalizeNonURLPath provides basic path normalization for non-URL paths.
//
// Handles file system paths by:
// 1. Applying filepath.Clean() to resolve "..", ".", and redundant separators
// 2. Converting Windows-style backslashes to forward slashes for consistency
//
// This ensures that paths like "dir/./file", "dir//file", and "dir\file" (on Windows)
// all normalize to "dir/file" for consistent comparison.
//
// Uses filepath.ToSlash() equivalent logic to match Go's standard library approach.
func normalizeNonURLPath(path string) string {
	normalized := filepath.Clean(path)
	// We use this because to handle Windows paths
	// on all platforms.filepath.ToSlash() only convert the current OS separator, and
	// we need cross-platform support.
	return strings.ReplaceAll(normalized, "\\", "/")
}

// applySchemeEquivalence maps schemes to their equivalent canonical form.
//
// Common equivalences include:
//   - S3: s3://, s3a://, s3n:// → s3://
//   - Azure: abfs://, abfss:// → abfs://
//   - HDFS: hdfs://, hdfs+webhdfs:// → hdfs://
//
// Based on Apache Iceberg Java's flattenMap() (lines 392-403) and EQUAL_SCHEMES_DEFAULT (line 102).
// https://github.com/apache/iceberg/blob/07c088fce9c54369864dcb6da16006e78206048b/spark/v3.5/spark/src/main/java/org/apache/iceberg/spark/actions/DeleteOrphanFilesSparkAction.java#L1
func applySchemeEquivalence(scheme string, equalSchemes map[string]string) string {
	if equalSchemes == nil {
		return scheme
	}
	if canonical, exists := equalSchemes[scheme]; exists {
		return canonical
	}

	// Check comma-separated lists (e.g., "s3,s3a,s3n" -> "s3")
	for schemes, canonical := range equalSchemes {
		if strings.Contains(schemes, ",") {
			for _, s := range strings.Split(schemes, ",") {
				if strings.TrimSpace(s) == scheme {
					return canonical
				}
			}
		}
	}

	return scheme
}

// applyAuthorityEquivalence maps authorities to their equivalent canonical form.
//
// Different cloud storage endpoints and authorities may serve the same logical storage,
// but appear different in URIs. This function normalizes these equivalent authorities
// to enable proper file matching during orphan cleanup.
//
// Common authority equivalences include:
//   - Regional S3 endpoints: s3.us-west-2.amazonaws.com, s3-us-west-2.amazonaws.com
//   - S3 path vs virtual-hosted style: bucket.s3.amazonaws.com vs s3.amazonaws.com/bucket
//   - Azure storage endpoints: account.dfs.core.windows.net, account.blob.core.windows.net
//   - Custom endpoints: minio.company.com, s3.company.local
//
// Based on Apache Iceberg Java's equalAuthorities logic (lines 546, 161-165, 392-403).
// https://github.com/apache/iceberg/blob/07c088fce9c54369864dcb6da16006e78206048b/spark/v3.5/spark/src/main/java/org/apache/iceberg/spark/actions/DeleteOrphanFilesSparkAction.java#L1
func applyAuthorityEquivalence(authority string, equalAuthorities map[string]string) string {
	if equalAuthorities == nil {
		return authority
	}

	if canonical, exists := equalAuthorities[authority]; exists {
		return canonical
	}

	for authorities, canonical := range equalAuthorities {
		if strings.Contains(authorities, ",") {
			for _, a := range strings.Split(authorities, ",") {
				if strings.TrimSpace(a) == authority {
					return canonical
				}
			}
		}
	}

	return authority
}

// checkPrefixMismatch detects and handles prefix mismatches between referenced files and filesystem files
func checkPrefixMismatch(referencedPath, filesystemPath string, cfg *orphanCleanupConfig) error {
	// Parse both paths as URLs to compare schemes and authorities
	refURL, refErr := url.Parse(referencedPath)
	fsURL, fsErr := url.Parse(filesystemPath)

	if refErr != nil || fsErr != nil {
		return nil
	}

	refScheme := applySchemeEquivalence(refURL.Scheme, cfg.equalSchemes)
	fsScheme := applySchemeEquivalence(fsURL.Scheme, cfg.equalSchemes)
	refAuth := applyAuthorityEquivalence(refURL.Host, cfg.equalAuthorities)
	fsAuth := applyAuthorityEquivalence(fsURL.Host, cfg.equalAuthorities)

	// Check for mismatches
	schemeMismatch := refScheme != fsScheme
	authMismatch := refAuth != fsAuth

	if !schemeMismatch && !authMismatch {
		return nil // No mismatch
	}

	switch cfg.prefixMismatchMode {
	case PrefixMismatchError:
		return fmt.Errorf("prefix mismatch detected: referenced=%s (scheme=%s, auth=%s) vs filesystem=%s (scheme=%s, auth=%s)",
			referencedPath, refScheme, refAuth, filesystemPath, fsScheme, fsAuth)
	case PrefixMismatchIgnore:
		return nil // Silently ignore mismatch
	case PrefixMismatchDelete:
		return nil // Allow deletion (treat as orphan)
	default:
		return fmt.Errorf("unknown prefix mismatch mode: %d", cfg.prefixMismatchMode)
	}
}

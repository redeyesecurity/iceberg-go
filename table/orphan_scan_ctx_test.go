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
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/apache/iceberg-go/io"
)

// TestScanFilesStopsWhenCanceled (caver-go#13475): the walk is the long part of an
// orphan scan and the fs walkers take no context, so a canceled scan has to stop inside
// the walk. Before, scanFiles took no ctx at all and a scan canceled at its budget kept
// listing to the end (on caver-go's csc scheduler ~1.09M objects, the whole 3h pass).
func TestScanFilesStopsWhenCanceled(t *testing.T) {
	dir := t.TempDir()
	for i := 0; i < 20; i++ {
		if err := os.WriteFile(filepath.Join(dir, "f"+string(rune('a'+i))+".parquet"), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cfg := &orphanCleanupConfig{olderThan: -time.Hour} // every file counts as old enough

	files, _, err := Table{}.scanFiles(context.Background(), io.LocalFS{}, dir, cfg)
	if err != nil || len(files) != 20 {
		t.Fatalf("live ctx: files=%d err=%v, want all 20 and no error", len(files), err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	files, _, err = Table{}.scanFiles(ctx, io.LocalFS{}, dir, cfg)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx: err=%v, want context.Canceled", err)
	}
	if len(files) != 0 {
		t.Fatalf("canceled ctx: the walk went on and collected %d file(s)", len(files))
	}
}

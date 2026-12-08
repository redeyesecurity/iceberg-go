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

// caver-go#12674: on an object store a file's Close is its PUT. The manifest-list
// branch of snapshotProducer.commit shadowed the named error, so a failed Close
// (a canceled PUT during a store stall) was dropped and the commit published a
// snapshot whose manifest list never landed.

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

var errPutCanceled = errors.New("PutObject canceled, context deadline exceeded")

// closeFailIO is memIO whose writers for paths matching failOn fail on Close
// without persisting, like a canceled S3 upload.
type closeFailIO struct {
	*memIO
	failOn string
}

type closeFailWriter struct{ *limitedWriteCloser }

func (w closeFailWriter) Close() error { return errPutCanceled }

func (c *closeFailIO) Create(name string) (iceio.FileWriter, error) {
	w, err := c.memIO.Create(name)
	if err != nil {
		return nil, err
	}
	if strings.Contains(name, c.failOn) {
		return closeFailWriter{w.(*limitedWriteCloser)}, nil
	}

	return w, nil
}

func TestCommitFailsWhenManifestListCloseFails12674(t *testing.T) {
	for _, version := range []int{1, 2, 3} {
		t.Run(string(rune('0'+version)), func(t *testing.T) {
			fio := &closeFailIO{memIO: newMemIO(1<<30, nil), failOn: "/snap-"}
			spec := iceberg.NewPartitionSpec()
			txn := createTestTransaction(t, fio, spec)
			txn.meta.formatVersion = version

			sp := newFastAppendFilesProducer(OpAppend, txn, fio, nil, nil)
			sp.appendDataFile(newTestDataFile(t, spec, "file://data.parquet", nil))

			updates, _, err := sp.commit(context.Background())
			require.ErrorIs(t, err, errPutCanceled, "a failed manifest-list Close must fail the commit")
			require.Nil(t, updates, "no snapshot update may be produced over a missing manifest list")
			for name := range fio.files {
				require.NotContains(t, name, "/snap-", "the failed manifest list must not exist")
			}
		})
	}
}

func TestCommitFailsWhenManifestCloseFails12674(t *testing.T) {
	fio := &closeFailIO{memIO: newMemIO(1<<30, nil), failOn: "-m1.avro"}
	spec := iceberg.NewPartitionSpec()
	txn := createTestTransaction(t, fio, spec)
	txn.meta.formatVersion = 2

	sp := newFastAppendFilesProducer(OpAppend, txn, fio, nil, nil)
	sp.appendDataFile(newTestDataFile(t, spec, "file://data.parquet", nil))

	updates, _, err := sp.commit(context.Background())
	require.ErrorIs(t, err, errPutCanceled, "a failed manifest Close must fail the commit")
	require.Nil(t, updates)
}

func TestCommitWritesManifestListWhenCloseSucceeds12674(t *testing.T) {
	for _, version := range []int{2, 3} {
		fio := newMemIO(1<<30, nil)
		spec := iceberg.NewPartitionSpec()
		txn := createTestTransaction(t, fio, spec)
		txn.meta.formatVersion = version

		sp := newFastAppendFilesProducer(OpAppend, txn, fio, nil, nil)
		sp.appendDataFile(newTestDataFile(t, spec, "file://data.parquet", nil))

		updates, _, err := sp.commit(context.Background())
		require.NoError(t, err)
		addSnap, ok := updates[0].(*addSnapshotUpdate)
		require.True(t, ok)
		data, ok := fio.files[addSnap.Snapshot.ManifestList]
		require.True(t, ok, "manifest list %s must be persisted", addSnap.Snapshot.ManifestList)
		require.NotEmpty(t, data)
		mans := readManifestListFromPath(t, fio, addSnap.Snapshot.ManifestList)
		require.Len(t, mans, 1)
		if version == 3 {
			require.Equal(t, int64(1), *addSnap.Snapshot.AddedRows)
		}
	}
}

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
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func seqDataManifest(path string, seq, minSeq, addedRows int64) iceberg.ManifestFile {
	return iceberg.NewManifestBuilder(2, path, 1, 0, 1).
		Content(iceberg.ManifestContentData).
		SequenceNumber(seq, minSeq).
		AddedRows(addedRows).
		ExistingRows(0).
		Build()
}

func seqDeleteManifest(path string, seq int64) iceberg.ManifestFile {
	return iceberg.NewManifestBuilder(2, path, 1, 0, 1).
		Content(iceberg.ManifestContentDeletes).
		SequenceNumber(seq, seq).
		AddedRows(1).
		ExistingRows(0).
		Build()
}

func manifestFilePaths(manifests []iceberg.ManifestFile) []string {
	paths := make([]string, len(manifests))
	for i, m := range manifests {
		paths[i] = m.FilePath()
	}

	return paths
}

func TestSequenceBoundedManifests(t *testing.T) {
	// The manifest list from the report in apache/iceberg-go#2756: appends at
	// sequence numbers 1, 3 and 4 with 16 rows each, and a position delete
	// committed at sequence number 2.
	appendsAfterDelete := []iceberg.ManifestFile{
		seqDataManifest("data-4", 4, 4, 16),
		seqDataManifest("data-3", 3, 3, 16),
		seqDataManifest("data-1", 1, 1, 16),
		seqDeleteManifest("delete-2", 2),
	}
	// A merge-on-read MERGE writes its data and delete manifests at the same
	// sequence number, so every commit after the first carries both.
	mergeStream := []iceberg.ManifestFile{
		seqDataManifest("data-3", 3, 3, 16),
		seqDeleteManifest("delete-3", 3),
		seqDataManifest("data-2", 2, 2, 16),
		seqDeleteManifest("delete-2", 2),
		seqDataManifest("data-1", 1, 1, 16),
	}

	tests := []struct {
		name      string
		manifests []iceberg.ManifestFile
		limit     int64
		want      []string // nil means no candidate
	}{
		{name: "newest data above every delete", manifests: appendsAfterDelete, limit: 10, want: []string{"data-4"}},
		{name: "two newest data manifests", manifests: appendsAfterDelete, limit: 24, want: []string{"data-4", "data-3"}},
		{name: "prefix needs every manifest", manifests: appendsAfterDelete, limit: 40},
		{
			name: "merge stream keeps the same-commit delete manifest", manifests: mergeStream, limit: 10,
			want: []string{"data-3", "delete-3"},
		},
		{
			name: "merge stream two commits", manifests: mergeStream, limit: 20,
			want: []string{"data-3", "data-2", "delete-3", "delete-2"},
		},
		{
			name: "list order does not matter",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-1", 1, 1, 16),
				seqDeleteManifest("delete-2", 2),
				seqDataManifest("data-3", 3, 3, 16),
				seqDataManifest("data-4", 4, 4, 16),
			},
			limit: 10, want: []string{"data-4"},
		},
		{
			name: "rewritten manifest with old data pulls in every delete",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-5", 5, 1, 16),
				seqDeleteManifest("delete-2", 2),
			},
			limit: 10,
		},
		{
			name: "data manifests cannot reach limit",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-4", 4, 4, 5),
				seqDataManifest("data-3", 3, 3, 5),
				seqDataManifest("data-1", 1, 1, 5),
				seqDeleteManifest("delete-2", 2),
			},
			limit: 20,
		},
		{
			name: "unknown row count",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-4", 4, 4, -1),
				seqDataManifest("data-3", 3, 3, 16),
				seqDeleteManifest("delete-2", 2),
			},
			limit: 10,
		},
		{
			name: "unknown data sequence number",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-unknown", -1, -1, 16),
				seqDataManifest("data-3", 3, 3, 16),
				seqDeleteManifest("delete-2", 2),
			},
			limit: 10,
			want:  []string{"data-3"},
		},
		{
			name: "unknown delete sequence number is kept",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-4", 4, 4, 16),
				seqDataManifest("data-3", 3, 3, 16),
				seqDeleteManifest("delete-unknown", -1),
			},
			limit: 10,
			want:  []string{"data-4", "delete-unknown"},
		},
		{name: "zero limit", manifests: appendsAfterDelete, limit: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := sequenceBoundedManifests(tt.manifests, tt.limit)
			if tt.want == nil {
				assert.False(t, ok)

				return
			}
			require.True(t, ok)
			assert.Equal(t, tt.want, manifestFilePaths(got))
		})
	}

	t.Run("prefix cap", func(t *testing.T) {
		manifests := []iceberg.ManifestFile{seqDeleteManifest("delete-1", 1)}
		for i := range maxSequenceBoundedPrefix + 1 {
			seq := int64(i + 2)
			manifests = append(manifests, seqDataManifest(fmt.Sprintf("data-%d", seq), seq, seq, 1))
		}
		_, ok := sequenceBoundedManifests(manifests, maxSequenceBoundedPrefix+1)
		assert.False(t, ok)
		got, ok := sequenceBoundedManifests(manifests, maxSequenceBoundedPrefix)
		require.True(t, ok)
		assert.Len(t, got, maxSequenceBoundedPrefix)
	})
}

func countedFile(t *testing.T, path string, content iceberg.ManifestEntryContent, format iceberg.FileFormat, rows int64) iceberg.DataFile {
	t.Helper()
	b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, content, path, format, nil, nil, nil, rows, 1024)
	require.NoError(t, err)

	return b.Build()
}

func TestLiveRowsLowerBound(t *testing.T) {
	data := func(path string, rows int64) iceberg.DataFile {
		return countedFile(t, path, iceberg.EntryContentData, iceberg.ParquetFile, rows)
	}
	pos := countedFile(t, "pos.parquet", iceberg.EntryContentPosDeletes, iceberg.ParquetFile, 3)
	dv := countedFile(t, "dv.puffin", iceberg.EntryContentPosDeletes, iceberg.PuffinFile, 2)
	eq := countedFile(t, "eq.parquet", iceberg.EntryContentEqDeletes, iceberg.ParquetFile, 1)
	big := countedFile(t, "big.parquet", iceberg.EntryContentPosDeletes, iceberg.ParquetFile, 50)

	split := data("split.parquet", 10)
	tasks := []FileScanTask{
		{File: data("plain.parquet", 10)},
		{File: data("pos.parquet", 10), DeleteFiles: []iceberg.DataFile{pos}},
		{File: data("dv.parquet", 10), DeletionVectorFiles: []iceberg.DataFile{dv}},
		{File: data("eq.parquet", 10), EqualityDeleteFiles: []iceberg.DataFile{eq}},
		{File: data("emptied.parquet", 10), DeleteFiles: []iceberg.DataFile{big}},
		{File: split, Start: 0, Length: 512},
		{File: split, Start: 512, Length: 512},
	}
	// 10 + (10-3) + (10-2) + 0 + 0 + 10, with the split file counted once.
	assert.Equal(t, int64(35), liveRowsLowerBound(tasks))
	assert.Zero(t, liveRowsLowerBound(nil))
}

// rowLimitDeleteFixture is a v2 table whose snapshot lists the given data and
// position-delete manifests, written to a tracking IO so tests can see which
// manifests planning opens.
type rowLimitDeleteFixture struct {
	fs               *trackingCallsIO
	tbl              *Table
	manifestListPath string
}

type fixtureDataManifest struct {
	name string
	seq  int64
	rows int64
}

type fixtureDeleteManifest struct {
	name       string
	seq        int64
	targetData string
	rows       int64 // deleted rows; 0 means 1
}

func newRowLimitDeleteFixture(
	t *testing.T,
	dataManifests []fixtureDataManifest,
	deleteManifests []fixtureDeleteManifest,
) *rowLimitDeleteFixture {
	t.Helper()

	fs := newTrackingCallsIO()
	schema := simpleSchema()
	spec := *iceberg.UnpartitionedSpec
	const tableLocation = "mem://row-limit-deletes"
	const snapshotID = int64(1)

	meta, err := NewMetadata(schema, &spec, UnsortedSortOrder, tableLocation,
		iceberg.Properties{PropertyFormatVersion: "2"})
	require.NoError(t, err)
	builder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)

	var lastSeq int64
	manifests := make([]iceberg.ManifestFile, 0, len(dataManifests)+len(deleteManifests))
	for _, m := range dataManifests {
		df, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData,
			tableLocation+"/data/"+m.name+".parquet", iceberg.ParquetFile,
			nil, nil, nil, m.rows, 1024)
		require.NoError(t, err)
		entry := iceberg.NewManifestEntryBuilder(iceberg.EntryStatusADDED, nil, df.Build()).
			DataSequenceNumber(m.seq).
			Build()
		manifests = append(manifests, writeFixtureManifest(t, fs, spec, schema, snapshotID,
			tableLocation+"/metadata/"+m.name+".avro", iceberg.ManifestContentData, m.seq, m.rows, entry))
		lastSeq = max(lastSeq, m.seq)
	}
	for _, m := range deleteManifests {
		rows := max(m.rows, 1)
		df, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentPosDeletes,
			tableLocation+"/data/"+m.name+".parquet", iceberg.ParquetFile,
			nil, nil, nil, rows, 512)
		require.NoError(t, err)
		deleteFile := df.ReferencedDataFile(tableLocation + "/data/" + m.targetData + ".parquet").Build()
		entry := iceberg.NewManifestEntryBuilder(iceberg.EntryStatusADDED, nil, deleteFile).
			DataSequenceNumber(m.seq).
			Build()
		manifests = append(manifests, writeFixtureManifest(t, fs, spec, schema, snapshotID,
			tableLocation+"/metadata/"+m.name+".avro", iceberg.ManifestContentDeletes, m.seq, rows, entry))
		lastSeq = max(lastSeq, m.seq)
	}

	manifestListPath := tableLocation + "/metadata/snap-1.avro"
	writeManifestList(t, fs.trackingIO, snapshotID, manifestListPath, manifests)

	schemaID := meta.CurrentSchema().ID
	require.NoError(t, builder.AddSnapshot(&Snapshot{
		SnapshotID:     snapshotID,
		SequenceNumber: lastSeq,
		TimestampMs:    meta.LastUpdatedMillis() + 1,
		ManifestList:   manifestListPath,
		Summary:        &Summary{Operation: OpAppend},
		SchemaID:       &schemaID,
	}))
	require.NoError(t, builder.SetSnapshotRef(MainBranch, snapshotID, BranchRef))
	built, err := builder.Build()
	require.NoError(t, err)

	return &rowLimitDeleteFixture{
		fs:               fs,
		tbl:              New(Identifier{"db", "row-limit-deletes"}, built, tableLocation+"/metadata/metadata.json", testFSF(fs), nil),
		manifestListPath: manifestListPath,
	}
}

func writeFixtureManifest(
	t *testing.T,
	fs *trackingCallsIO,
	spec iceberg.PartitionSpec,
	schema *iceberg.Schema,
	snapshotID int64,
	path string,
	content iceberg.ManifestContent,
	seq, rows int64,
	entry iceberg.ManifestEntry,
) iceberg.ManifestFile {
	t.Helper()

	var buf bytes.Buffer
	w, err := iceberg.NewManifestWriter(2, &buf, spec, schema, snapshotID,
		iceberg.WithManifestWriterContent(content))
	require.NoError(t, err)
	require.NoError(t, w.Add(entry))
	require.NoError(t, w.Close())
	require.NoError(t, fs.WriteFile(context.Background(), path, buf.Bytes()))

	return iceberg.NewManifestBuilder(2, path, int64(buf.Len()), int32(spec.ID()), snapshotID).
		Content(content).
		SequenceNumber(seq, seq).
		AddedFiles(1).
		AddedRows(rows).
		ExistingFiles(0).
		ExistingRows(0).
		Build()
}

func (f *rowLimitDeleteFixture) manifestPath(name string) string {
	return "mem://row-limit-deletes/metadata/" + name + ".avro"
}

func (f *rowLimitDeleteFixture) planWithLimit(t *testing.T, limit int64) []FileScanTask {
	t.Helper()

	f.fs.openCount = make(map[string]int)
	tasks, err := f.tbl.Scan(WithMaxConcurrency(1)).UseRowLimit(limit).PlanFiles(context.Background())
	require.NoError(t, err)

	return tasks
}

func taskDeleteCounts(tasks []FileScanTask) map[string]int {
	counts := make(map[string]int, len(tasks))
	for _, task := range tasks {
		counts[task.File.FilePath()] = len(task.DeleteFiles)
	}

	return counts
}

func TestPlanFilesLocalRowLimitSkipsInapplicableDeleteManifests(t *testing.T) {
	// Appends at sequence numbers 4, 3 and 1, listed newest first, and a
	// position delete for the oldest file committed at sequence number 2.
	f := newRowLimitDeleteFixture(t,
		[]fixtureDataManifest{
			{name: "data-4", seq: 4, rows: 16},
			{name: "data-3", seq: 3, rows: 16},
			{name: "data-1", seq: 1, rows: 16},
		},
		[]fixtureDeleteManifest{{name: "delete-2", seq: 2, targetData: "data-1"}},
	)
	data := func(name string) string { return "mem://row-limit-deletes/data/" + name + ".parquet" }

	t.Run("limit within the newest manifest", func(t *testing.T) {
		tasks := f.planWithLimit(t, 10)
		assert.Equal(t, map[string]int{data("data-4"): 0}, taskDeleteCounts(tasks))
		assert.Equal(t, 1, f.fs.openCount[f.manifestListPath])
		assert.Equal(t, 1, f.fs.openCount[f.manifestPath("data-4")])
		assert.Zero(t, f.fs.openCount[f.manifestPath("data-3")])
		assert.Zero(t, f.fs.openCount[f.manifestPath("data-1")])
		assert.Zero(t, f.fs.openCount[f.manifestPath("delete-2")])
	})

	t.Run("limit spans the two newer manifests", func(t *testing.T) {
		tasks := f.planWithLimit(t, 24)
		assert.Equal(t, map[string]int{data("data-4"): 0, data("data-3"): 0}, taskDeleteCounts(tasks))
		assert.Equal(t, 1, f.fs.openCount[f.manifestPath("data-4")])
		assert.Equal(t, 1, f.fs.openCount[f.manifestPath("data-3")])
		assert.Zero(t, f.fs.openCount[f.manifestPath("data-1")])
		assert.Zero(t, f.fs.openCount[f.manifestPath("delete-2")])
	})

	t.Run("limit needs data older than the delete", func(t *testing.T) {
		tasks := f.planWithLimit(t, 40)
		assert.Equal(t, map[string]int{
			data("data-4"): 0,
			data("data-3"): 0,
			data("data-1"): 1,
		}, taskDeleteCounts(tasks))
		assert.Equal(t, 1, f.fs.openCount[f.manifestPath("data-1")])
		assert.Equal(t, 1, f.fs.openCount[f.manifestPath("delete-2")])
	})
}

func TestPlanFilesLocalRowLimitKeepsSameCommitPositionDeletes(t *testing.T) {
	// A position delete committed with the data it removes shares that data's
	// sequence number and still applies, so planning must read and attach it.
	f := newRowLimitDeleteFixture(t,
		[]fixtureDataManifest{
			{name: "data-2", seq: 2, rows: 16},
			{name: "data-1", seq: 1, rows: 16},
		},
		[]fixtureDeleteManifest{{name: "delete-2", seq: 2, targetData: "data-2"}},
	)

	tasks := f.planWithLimit(t, 10)
	assert.Equal(t, map[string]int{"mem://row-limit-deletes/data/data-2.parquet": 1}, taskDeleteCounts(tasks))
	assert.Equal(t, 1, f.fs.openCount[f.manifestPath("delete-2")])
	assert.Zero(t, f.fs.openCount[f.manifestPath("data-1")])
}

func TestPlanFilesLocalRowLimitOnMergeStream(t *testing.T) {
	// Three MERGE-like commits: each writes a data manifest and a delete
	// manifest at the same sequence number, deleting from older data.
	f := newRowLimitDeleteFixture(t,
		[]fixtureDataManifest{
			{name: "data-3", seq: 3, rows: 16},
			{name: "data-2", seq: 2, rows: 16},
			{name: "data-1", seq: 1, rows: 16},
		},
		[]fixtureDeleteManifest{
			{name: "delete-3", seq: 3, targetData: "data-2"},
			{name: "delete-2", seq: 2, targetData: "data-1"},
		},
	)
	data := func(name string) string { return "mem://row-limit-deletes/data/" + name + ".parquet" }

	t.Run("newest commit only", func(t *testing.T) {
		tasks := f.planWithLimit(t, 10)
		assert.Equal(t, map[string]int{data("data-3"): 0}, taskDeleteCounts(tasks))
		assert.Equal(t, 1, f.fs.openCount[f.manifestPath("data-3")])
		assert.Equal(t, 1, f.fs.openCount[f.manifestPath("delete-3")])
		assert.Zero(t, f.fs.openCount[f.manifestPath("data-2")])
		assert.Zero(t, f.fs.openCount[f.manifestPath("data-1")])
		assert.Zero(t, f.fs.openCount[f.manifestPath("delete-2")])
	})

	t.Run("two newest commits", func(t *testing.T) {
		tasks := f.planWithLimit(t, 20)
		assert.Equal(t, map[string]int{data("data-3"): 0, data("data-2"): 1}, taskDeleteCounts(tasks))
		assert.Zero(t, f.fs.openCount[f.manifestPath("data-1")])
		// delete-2 shares data-2's sequence number, so it may apply and is read.
		assert.Equal(t, 1, f.fs.openCount[f.manifestPath("delete-2")])
	})
}

func TestPlanFilesLocalRowLimitFallsBackWhenDeletesMayEmptyThePrefix(t *testing.T) {
	// The newest data file has 16 rows, but a same-commit delete file with 10
	// rows may remove up to 10 of them: 6 live rows are guaranteed, fewer than
	// the limit, so planning must cover the whole snapshot.
	f := newRowLimitDeleteFixture(t,
		[]fixtureDataManifest{
			{name: "data-2", seq: 2, rows: 16},
			{name: "data-1", seq: 1, rows: 16},
		},
		[]fixtureDeleteManifest{{name: "delete-2", seq: 2, targetData: "data-2", rows: 10}},
	)

	tasks := f.planWithLimit(t, 10)
	assert.Equal(t, map[string]int{
		"mem://row-limit-deletes/data/data-2.parquet": 1,
		"mem://row-limit-deletes/data/data-1.parquet": 0,
	}, taskDeleteCounts(tasks))
	assert.Equal(t, 1, f.fs.openCount[f.manifestPath("data-1")])

	// A limit the guaranteed rows cover still takes the short path.
	tasks = f.planWithLimit(t, 6)
	assert.Equal(t, map[string]int{"mem://row-limit-deletes/data/data-2.parquet": 1}, taskDeleteCounts(tasks))
	assert.Zero(t, f.fs.openCount[f.manifestPath("data-1")])
}

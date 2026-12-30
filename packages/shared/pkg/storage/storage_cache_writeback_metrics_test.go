package storage

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/embedded"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/e2b-dev/infra/packages/shared/pkg/storage/lock"
)

// collectInt64 sums the int64 data points of the named instrument that carry
// every one of want's attributes. The writeback count shares its name with a
// histogram, which is skipped.
func collectInt64(t *testing.T, name string, want ...attribute.KeyValue) int64 {
	t.Helper()

	var total int64
	require.NoError(t, eachMetric(t.Context(), name, func(data metricdata.Aggregation) error {
		var points []metricdata.DataPoint[int64]
		switch data := data.(type) {
		case metricdata.Sum[int64]:
			points = data.DataPoints
		case metricdata.Gauge[int64]:
			points = data.DataPoints
		}

		for _, dp := range points {
			if hasAttrs(dp.Attributes, want) {
				total += dp.Value
			}
		}

		return nil
	}))

	return total
}

// collectHistogramCount sums the sample counts of the named histogram's data
// points that carry every one of want's attributes.
func collectHistogramCount(t *testing.T, name string, want ...attribute.KeyValue) uint64 {
	t.Helper()

	var total uint64
	require.NoError(t, eachMetric(t.Context(), name, func(data metricdata.Aggregation) error {
		if hist, ok := data.(metricdata.Histogram[float64]); ok {
			for _, dp := range hist.DataPoints {
				if hasAttrs(dp.Attributes, want) {
					total += dp.Count
				}
			}
		}

		return nil
	}))

	return total
}

// TestWritebackOutcomes reads through the cache and checks that each end of a
// writeback is recorded once under its own outcome, that only a real failure
// marks the span, and that a drop is counted apart. No other test writes back
// with this file type and source, so the counts are this test's alone.
func TestWritebackOutcomes(t *testing.T) {
	t.Parallel()
	heldMetricsReader()

	const objType, source = MemfileObjectType, SourceAzure
	data := generateSemiRandomData(4096)

	up := &memPartUploader{}
	fullFT, _, err := compressStream(t.Context(), bytes.NewReader(data), defaultCfg(CompressionZstd, 2, 2*megabyte), up, 2, nil)
	require.NoError(t, err)
	blob, frameTable := up.Assemble(), fullFT.Table()
	frame, err := frameTable.LocateCompressed(0)
	require.NoError(t, err)

	recorded := func(outcome string) (count, size int64) {
		attrs := []attribute.KeyValue{
			attribute.String(AttrFileType, objType.String()),
			attribute.String(AttrSource, source.String()),
			attribute.String(AttrOutcome, outcome),
		}

		return collectInt64(t, "orchestrator.writeback", attrs...),
			collectInt64(t, "orchestrator.writeback.size", attrs...)
	}

	// read misses the cache and is served from stored, the object as the
	// backend holds it; ft is nil for an uncompressed object. onMiss runs after
	// the miss and before the writeback starts.
	read := func(c *cachedSeekable, stored []byte, ft *FrameTable, onMiss func()) {
		inner := NewMockSeekable(t)
		inner.EXPECT().OpenRangeReader(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(func(_ context.Context, off, length int64, _ *FrameTable) (RangeReader, Source, error) {
				onMiss()

				return bytesRangeReader(stored[off : off+length]), source, nil
			}).Once()
		c.inner = inner

		rr, _, err := c.OpenRangeReader(t.Context(), 0, int64(len(data)), ft)
		require.NoError(t, err)
		got, err := io.ReadAll(rr)
		require.NoError(t, err)
		_, err = rr.Close(t.Context())
		require.NoError(t, err)
		c.wg.Wait()

		assert.Equal(t, data, got)
	}

	spans := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)).Tracer(t.Name())
	newCache := func(path string) *cachedSeekable {
		return &cachedSeekable{path: path, chunkSize: int64(len(data)), tracer: tracer, objType: objType}
	}
	failedSpans := func() (failed []string) {
		for _, span := range spans.Ended() {
			if span.Status().Code == codes.Error {
				failed = append(failed, span.Name())
			}
		}

		return failed
	}

	// The counters are cumulative for the process, so each end is read as the
	// change across the step that causes it.
	outcomes := []string{OutcomeOK, OutcomeLostLink, OutcomeErrIO, OutcomeContended}
	type tally struct{ count, size int64 }
	snapshot := func() map[string]tally {
		all := make(map[string]tally, len(outcomes))
		for _, o := range outcomes {
			count, size := recorded(o)
			all[o] = tally{count, size}
		}

		return all
	}
	step := func(fn func()) map[string]tally {
		before := snapshot()
		fn()
		added := map[string]tally{}
		for o, after := range snapshot() {
			if d := (tally{after.count - before[o].count, after.size - before[o].size}); d != (tally{}) {
				added[o] = d
			}
		}

		return added
	}

	assert.Equal(t, map[string]tally{OutcomeOK: {1, int64(len(data))}},
		step(func() { read(newCache(t.TempDir()), data, nil, func() {}) }))

	// Another writer puts the chunk under its final name between the miss and
	// this writeback's link. The loser still wrote its temp file.
	other := []byte("written by another writer")
	for _, tc := range []struct {
		name      string
		stored    []byte
		ft        *FrameTable
		finalName func(*cachedSeekable) string
		written   int64
	}{
		{
			name: "uncompressed chunk", stored: data, written: int64(len(data)),
			finalName: func(c *cachedSeekable) string { return c.makeChunkFilename(0) },
		},
		{
			name: "compressed frame", stored: blob, ft: frameTable, written: int64(frame.Length),
			finalName: func(c *cachedSeekable) string { return makeFrameFilename(c.path, frame) },
		},
	} {
		c := newCache(t.TempDir())
		assert.Equal(t, map[string]tally{OutcomeLostLink: {1, tc.written}},
			step(func() {
				read(c, tc.stored, tc.ft, func() {
					assert.NoError(t, os.WriteFile(tc.finalName(c), other, cacheFilePermissions))
				})
			}), "a lost link is recorded as one, not as an I/O error: %s", tc.name)
		kept, err := os.ReadFile(tc.finalName(c))
		require.NoError(t, err)
		assert.Equal(t, other, kept, "the first writer's file stays: %s", tc.name)
	}

	// Another writer holds the chunk's lock: nothing is written.
	c := newCache(t.TempDir())
	assert.Equal(t, map[string]tally{OutcomeContended: {1, 0}},
		step(func() {
			read(c, data, nil, func() {
				_, err := lock.TryAcquireLock(t.Context(), c.makeChunkFilename(0))
				assert.NoError(t, err)
			})
		}))

	require.NotEmpty(t, spans.Ended())
	assert.Empty(t, failedSpans(), "a written chunk, a lost link and a held lock fail no span")

	// The cache directory is a regular file, so the write fails at its first
	// file operation. A real failure is still an I/O error and marks its span.
	notADir := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(notADir, nil, cacheFilePermissions))
	assert.Equal(t, map[string]tally{OutcomeErrIO: {1, int64(len(data))}},
		step(func() { read(newCache(notADir), data, nil, func() {}) }))
	assert.Equal(t, []string{"write range reader chunk back to cache"}, failedSpans())

	dropped := func() int64 {
		return collectInt64(t, "orchestrator.writeback.dropped",
			attribute.String(AttrFileType, objType.String()),
			attribute.String(AttrSource, source.String()),
			attribute.String(AttrCodec, CompressionNone.String()),
			attribute.String(AttrTrigger, TriggerRead),
		)
	}
	samples := func() uint64 {
		return collectHistogramCount(t, "orchestrator.writeback",
			attribute.String(AttrFileType, objType.String()),
			attribute.String(AttrSource, source.String()),
		)
	}
	droppedBefore, samplesBefore := dropped(), samples()
	assert.Empty(t, step(func() {
		recordWritebackDropped(t.Context(), objType, source, CompressionNone)
	}), "a dropped writeback is no outcome of the writeback record")
	assert.Equal(t, int64(1), dropped()-droppedBefore, "a drop adds one to its counter")
	assert.Equal(t, samplesBefore, samples(), "a drop adds no duration sample")
}

// holdingTracer holds every writeback at the start of its span, which is the
// first thing its goroutine does, until release is closed.
type holdingTracer struct {
	trace.Tracer

	started chan struct{}
	release chan struct{}
}

func (h *holdingTracer) Start(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	if strings.HasPrefix(name, "write ") {
		h.started <- struct{}{}
		<-h.release
	}

	return h.Tracer.Start(ctx, name, opts...) //nolint:spancheck // the caller ends the span
}

// TestPendingWritebackGauge holds a read-miss writeback before its first file
// operation and reads the gauge: one pending writeback holding its buffer,
// then none once it has finished. No other test writes back with this file
// type, so the gauge is this test's alone.
func TestPendingWritebackGauge(t *testing.T) {
	t.Parallel()
	heldMetricsReader()

	const objType = RootFSObjectType
	fileType := attribute.String(AttrFileType, objType.String())
	pending := func() (count, size int64) {
		return collectInt64(t, "orchestrator.writeback.pending", fileType),
			collectInt64(t, "orchestrator.writeback.pending.size", fileType)
	}

	data := generateSemiRandomData(1 * megabyte)
	up := &memPartUploader{}
	fullFT, _, err := compressStream(t.Context(), bytes.NewReader(data), defaultCfg(CompressionZstd, 2, 2*megabyte), up, 2, nil)
	require.NoError(t, err)
	blob := up.Assemble()

	// Run in turn: the two share the gauge.
	for _, tc := range []struct {
		name       string
		source     []byte
		frameTable *FrameTable
		held       int64
	}{
		{name: "uncompressed chunk", source: data, held: int64(len(data))},
		{name: "compressed frame", source: blob, frameTable: fullFT.Table(), held: fullFT.Table().CompressedSize()},
	} {
		// started has room for one, so a writeback never waits for a test that
		// has already failed.
		tracer := &holdingTracer{Tracer: noopTracer, started: make(chan struct{}, 1), release: make(chan struct{})}
		release := sync.OnceFunc(func() { close(tracer.release) })
		t.Cleanup(release)

		inner := NewMockSeekable(t)
		inner.EXPECT().OpenRangeReader(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(func(_ context.Context, off, length int64, _ *FrameTable) (RangeReader, Source, error) {
				return bytesRangeReader(tc.source[off : off+length]), SourceAWS, nil
			}).Once()

		c := cachedSeekable{path: t.TempDir(), inner: inner, chunkSize: int64(len(data)), tracer: tracer, objType: objType}

		rr, _, err := c.OpenRangeReader(t.Context(), 0, int64(len(data)), tc.frameTable)
		require.NoError(t, err, tc.name)
		got, err := io.ReadAll(rr)
		require.NoError(t, err, tc.name)
		_, err = rr.Close(t.Context())
		require.NoError(t, err, tc.name)
		assert.Equal(t, data, got, tc.name)

		select {
		case <-tracer.started:
		case <-time.After(30 * time.Second):
			require.Fail(t, "the writeback did not start", tc.name)
		}
		count, size := pending()
		assert.Equal(t, int64(1), count, tc.name)
		assert.Equal(t, tc.held, size, tc.name)

		release()
		c.wg.Wait()
		count, size = pending()
		assert.Zero(t, count, tc.name)
		assert.Zero(t, size, tc.name)
	}
}

// recordingObserver keeps what a gauge callback observes, by file type.
type recordingObserver struct {
	embedded.Int64Observer

	observed map[string]int64
}

func (r *recordingObserver) Observe(value int64, opts ...metric.ObserveOption) {
	attrs := metric.NewObserveConfig(opts).Attributes()
	fileType, _ := attrs.Value(AttrFileType)
	r.observed[fileType.AsString()] = value
}

// TestPendingWritebackGaugeSkipsUnusedFileTypes checks that the gauges report
// a file type only once it has had a writeback, and then its zero too.
func TestPendingWritebackGaugeSkipsUnusedFileTypes(t *testing.T) {
	t.Parallel()

	var pending [numSeekableObjectTypes]pendingWriteback
	observe := func() map[string]int64 {
		observer := &recordingObserver{observed: map[string]int64{}}
		observePendingWritebacks(observer, &pending, func(p *pendingWriteback) int64 { return p.count.Load() })

		return observer.observed
	}

	assert.Empty(t, observe(), "no file type has had a writeback")

	pending[RootFSObjectType].used.Store(true)
	assert.Equal(t, map[string]int64{RootFSObjectType.String(): 0}, observe(),
		"a file type that has had one is reported at zero, the others not at all")
}

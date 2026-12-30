package storage

import (
	"context"
	"errors"
	"io/fs"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/e2b-dev/infra/packages/shared/pkg/storage/lock"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// Attribute vocabulary for the orchestrator.read.* / orchestrator.chunk.* /
// orchestrator.writeback metrics.
const (
	AttrSource   = "source"
	AttrCodec    = "codec"
	AttrOutcome  = "outcome"
	AttrFileType = "file_type"
	AttrTrigger  = "trigger"
	// AttrReadAhead marks a measurement of a chunk fetched ahead of a reader.
	// Only read-ahead fetches carry it, so existing series are unchanged and
	// read_ahead!="true" selects every demand fetch.
	AttrReadAhead = "read_ahead"
)

// Writeback triggers: a read-miss cache fill vs a build/store write-through.
const (
	TriggerRead  = "read"
	TriggerWrite = "write"
)

const (
	OutcomeOK           = "ok"
	OutcomeNotFound     = "not_found"
	OutcomeErrCanceled  = "err_canceled"
	OutcomeErrIO        = "err_io"
	OutcomeErrTimeout   = "err_timeout"
	OutcomeTransitioned = "transitioned"
	// OutcomeContended is a writeback skipped because another goroutine held the
	// NFS chunk lock — normal cache dedup, nothing written.
	OutcomeContended = "contended"
	// OutcomeLostLink is a writeback whose link found the chunk's final name
	// already there: another writer of the same chunk was first.
	OutcomeLostLink = "lost_link"
)

// Source identifies the backend that served a read.
type Source int8

const (
	// Order is a fixed source precedence and load-bearing: Slice uses max()
	// when a read touches several sources. It does not measure their latency.
	UnknownSource Source = iota
	// SourceZero is a range the header maps to no build: zero-filled, never read.
	SourceZero
	SourceMmap
	SourceFS
	SourcePeer
	SourceNFS
	SourceGCS
	SourceAWS
	SourceAzure
	numSources
)

// NumSources sizes a per-source table.
const NumSources = numSources

func (s Source) String() string { return sourceStrings[s] }

var sourceStrings = [numSources]string{
	UnknownSource: "unknown",
	SourceZero:    "zero",
	SourceMmap:    "mmap",
	SourceFS:      "fs",
	SourcePeer:    "peer",
	SourceNFS:     "nfs",
	SourceGCS:     "gcs",
	SourceAWS:     "aws",
	SourceAzure:   "azure",
}

// Outcome maps a read-path error to the outcome enum. PeerTransitionedError is a
// routing signal, not a failure, so it gets its own bucket (not err_io).
func Outcome(err error) string {
	var transErr *PeerTransitionedError
	switch {
	case err == nil:
		return OutcomeOK
	case errors.Is(err, ErrObjectNotExist), errors.Is(err, fs.ErrNotExist):
		return OutcomeNotFound
	case errors.Is(err, context.Canceled):
		return OutcomeErrCanceled
	case errors.Is(err, context.DeadlineExceeded):
		return OutcomeErrTimeout
	case errors.As(err, &transErr):
		return OutcomeTransitioned
	case errors.Is(err, lock.ErrLockAlreadyHeld):
		return OutcomeContended
	default:
		return OutcomeErrIO
	}
}

// writebackOutcome is Outcome for a cache write. It adds the end only a
// writeback has: a link that found the final name taken, which is another
// writer winning and not an I/O error.
func writebackOutcome(err error) string {
	if errors.Is(err, fs.ErrExist) {
		return OutcomeLostLink
	}

	return Outcome(err)
}

// isWritebackFailure reports whether a cache write ended in an error worth
// reporting. Losing to another writer of the same chunk, at the lock or at the
// link, is a normal end.
func isWritebackFailure(err error) bool {
	switch writebackOutcome(err) {
	case OutcomeOK, OutcomeContended, OutcomeLostLink:
		return false
	default:
		return true
	}
}

// numCodecs tracks the CompressionType enum so a new codec grows the table
// instead of being clamped to none in safeAttrIdx.
const numCodecs = int(numCompressionTypes)

// tableOK precomputes the OK-outcome attribute set for the hot path; error and
// blob paths build attrs inline.
var tableOK [numSeekableObjectTypes][numSources][numCodecs]metric.MeasurementOption

func init() {
	set := func(kvs ...attribute.KeyValue) metric.MeasurementOption {
		return metric.WithAttributeSet(attribute.NewSet(kvs...))
	}

	for ot := range numSeekableObjectTypes {
		ftAttr := attribute.String(AttrFileType, ot.String())
		for s := range numSources {
			srcAttr := attribute.String(AttrSource, sourceStrings[s])
			for ct := range CompressionType(numCodecs) {
				tableOK[ot][s][ct] = set(ftAttr, srcAttr,
					attribute.String(AttrCodec, ct.String()),
					attribute.String(AttrOutcome, OutcomeOK))
			}
		}
	}
}

func safeAttrIdx(o SeekableObjectType, s Source, c CompressionType) (SeekableObjectType, Source, CompressionType) {
	if uint(o) >= uint(numSeekableObjectTypes) {
		o = UnknownSeekableObjectType
	}
	if uint(s) >= uint(numSources) {
		s = UnknownSource
	}
	if uint(c) >= uint(numCodecs) {
		c = CompressionNone
	}

	return o, s, c
}

func OKAttrs(o SeekableObjectType, s Source, c CompressionType) metric.MeasurementOption {
	o, s, c = safeAttrIdx(o, s, c)

	return tableOK[o][s][c]
}

func ErrAttrs(o SeekableObjectType, s Source, c CompressionType, err error) metric.MeasurementOption {
	return metric.WithAttributes(
		attribute.String(AttrFileType, o.String()),
		attribute.String(AttrSource, s.String()),
		attribute.String(AttrCodec, c.String()),
		attribute.String(AttrOutcome, Outcome(err)),
	)
}

// ReadAheadAttrs is OKAttrs (err nil) or ErrAttrs plus read_ahead=true, for a
// chunk fetched ahead of a reader. Built per call: read-ahead fetches are few
// next to cache hits.
func ReadAheadAttrs(o SeekableObjectType, s Source, c CompressionType, err error) metric.MeasurementOption {
	o, s, c = safeAttrIdx(o, s, c)

	return metric.WithAttributes(
		attribute.String(AttrFileType, o.String()),
		attribute.String(AttrSource, s.String()),
		attribute.String(AttrCodec, c.String()),
		attribute.String(AttrOutcome, Outcome(err)),
		attribute.Bool(AttrReadAhead, true),
	)
}

func mustFloatHist(name, desc, unit string) metric.Float64Histogram {
	return utils.Must(meter.Float64Histogram(name,
		metric.WithDescription(desc),
		metric.WithUnit(unit),
	))
}

var (
	readOpen = utils.Must(telemetry.NewFloatTimerFactory(meter,
		"orchestrator.read.open",
		"OpenRangeReader (open / TTFB) wall",
		"Bytes (always 0 — open transfers no payload)",
	))
	readRead = utils.Must(telemetry.NewFloatTimerFactory(meter,
		"orchestrator.read.read",
		"Raw source-read wall (decompression excluded)",
		"Compressed/stored bytes read from the source",
	))
	readDecompress = utils.Must(telemetry.NewFloatTimerFactory(meter,
		"orchestrator.read.decompress",
		"Decompression CPU wall (decoder read time minus source transfer)",
		"Uncompressed bytes produced",
	))
	readFetch = utils.Must(telemetry.NewFloatTimerFactory(meter,
		"orchestrator.read.fetch",
		"Total fetch wall — should ≈ open + read + decompress; any excess is overhead (see read.pipeline.efficiency)",
		"Bytes delivered to the app",
	))
	readPipelineEfficiency = mustFloatHist(
		"orchestrator.read.pipeline.efficiency",
		"fetch / (open + read + decompress) — 1.0 = fetch wall fully explained by work, >1 = overhead", "1",
	)

	// writeback covers every NFS cache write: a read-miss fill (trigger=read) or
	// a build/store write-through (trigger=write). A dedup skip is
	// outcome=contended at the lock and outcome=lost_link at the link. Its
	// duration and its error share are read over all outcomes, so a write given
	// up before any file operation is kept out of it and counted apart.
	writeback = utils.Must(telemetry.NewFloatTimerFactory(meter,
		"orchestrator.writeback",
		"NFS cache write wall",
		"Bytes written to NFS",
	))
	writebackDropped = utils.Must(meter.Int64Counter(
		"orchestrator.writeback.dropped",
		metric.WithDescription("Read-miss writebacks given up before any file operation"),
		metric.WithUnit("{writeback}"),
	))

	_ = utils.Must(meter.Int64ObservableGauge(
		"orchestrator.writeback.pending",
		metric.WithDescription("Read-miss writebacks that have started and not yet finished"),
		metric.WithUnit("{writeback}"),
		metric.WithInt64Callback(func(_ context.Context, observer metric.Int64Observer) error {
			observePendingWritebacks(observer, &pendingWritebacks, func(p *pendingWriteback) int64 { return p.count.Load() })

			return nil
		}),
	))
	_ = utils.Must(meter.Int64ObservableGauge(
		"orchestrator.writeback.pending.size",
		metric.WithDescription("Memory held by the buffers of pending read-miss writebacks, by allocated capacity"),
		metric.WithUnit("By"),
		metric.WithInt64Callback(func(_ context.Context, observer metric.Int64Observer) error {
			observePendingWritebacks(observer, &pendingWritebacks, func(p *pendingWriteback) int64 { return p.bytes.Load() })

			return nil
		}),
	))

	// Size() transfers nothing, so duration + count only (no bytes counter).
	readSize = utils.Must(meter.Float64Histogram(
		"orchestrator.read.size",
		metric.WithDescription("Size() metadata-lookup wall"),
		metric.WithUnit("ms"),
		metric.WithExplicitBucketBoundaries(telemetry.SubMillisecondMsBuckets...),
	))
	readSizeCount = utils.Must(meter.Int64Counter(
		"orchestrator.read.size",
		metric.WithDescription("Total orchestrator.read.size events recorded"),
	))

	// read.blob / read.blob.decompress: the blob-path analog of read.read /
	// read.decompress. read.blob carries source — the transfer cascades
	// peer->NFS->leaf and is recorded per layer; read.blob.decompress is CPU on
	// resolved bytes, so it has none.
	readBlob = utils.Must(telemetry.NewFloatTimerFactory(meter,
		"orchestrator.read.blob",
		"Whole-object blob transfer (WriteTo) wall",
		"Bytes transferred",
	))
	readBlobDecompress = utils.Must(telemetry.NewFloatTimerFactory(meter,
		"orchestrator.read.blob.decompress",
		"Blob deserialize/decompress wall (e.g. header LZ4 decode + parse)",
		"Uncompressed bytes produced",
	))
)

// RecordReadOpen records one layer's own open attempt (not the delegated inner
// call), so a slow peer/NFS open isn't misattributed to the resolved source.
func RecordReadOpen(ctx context.Context, dur time.Duration, ot SeekableObjectType, src Source, ct CompressionType, err error) {
	attrs := OKAttrs(ot, src, ct)
	if err != nil {
		attrs = ErrAttrs(ot, src, ct, err)
	}
	readOpen.Record(ctx, dur, 0, attrs)
}

func RecordReadRead(ctx context.Context, dur time.Duration, bytes int64, attrs metric.MeasurementOption) {
	readRead.Record(ctx, dur, bytes, attrs)
}

func recordDecompressStep(ctx context.Context, r *decompressReader, stats *ReadStats, readErr error) {
	attrs := OKAttrs(r.objType, r.source, r.ct)
	if readErr != nil {
		attrs = ErrAttrs(r.objType, r.source, r.ct, readErr)
	}
	readDecompress.Record(ctx, stats.Decompress, stats.DeliveredBytes, attrs)
}

func RecordReadFetch(ctx context.Context, dur time.Duration, bytes int64, attrs metric.MeasurementOption) {
	readFetch.Record(ctx, dur, bytes, attrs)
}

func RecordPipelineEfficiency(ctx context.Context, ratio float64, attrs metric.MeasurementOption) {
	readPipelineEfficiency.Record(ctx, ratio, attrs)
}

// recordWriteback emits orchestrator.writeback. src is the byte origin (the
// read's fetch source, or fs for a build write-through); the write itself always
// targets NFS. trigger is TriggerRead/TriggerWrite. A contended skip wrote
// nothing, so its byte count is zeroed; a lost link keeps the bytes of the temp
// file it wrote.
func recordWriteback(ctx context.Context, dur time.Duration, bytes int64, ot SeekableObjectType, src Source, ct CompressionType, trigger string, err error) {
	outcome := writebackOutcome(err)
	if outcome == OutcomeContended {
		bytes = 0
	}
	writeback.Record(ctx, dur, bytes, metric.WithAttributes(
		attribute.String(AttrFileType, ot.String()),
		attribute.String(AttrSource, src.String()),
		attribute.String(AttrCodec, ct.String()),
		attribute.String(AttrOutcome, outcome),
		attribute.String(AttrTrigger, trigger),
	))
}

// recordWritebackDropped counts a read-miss writeback that was given up before
// any file operation. It adds nothing to orchestrator.writeback and carries
// that record's attributes, less the outcome.
func recordWritebackDropped(ctx context.Context, ot SeekableObjectType, src Source, ct CompressionType) {
	writebackDropped.Add(ctx, 1, metric.WithAttributes(
		attribute.String(AttrFileType, ot.String()),
		attribute.String(AttrSource, src.String()),
		attribute.String(AttrCodec, ct.String()),
		attribute.String(AttrTrigger, TriggerRead),
	))
}

// pendingWritebacks counts, per file type, the read-miss writebacks of this
// process that hold a captured buffer: from the close of the read that missed
// until the write has finished, failed or been given up. Nothing bounds it by
// itself.
var pendingWritebacks [numSeekableObjectTypes]pendingWriteback

type pendingWriteback struct {
	count atomic.Int64
	bytes atomic.Int64
	// used is set by the first writeback of the file type. Until then the
	// gauges report nothing for it, so a process that never writes back
	// exports no constant zero.
	used atomic.Bool
}

var pendingWritebackAttrs = func() (attrs [numSeekableObjectTypes]metric.MeasurementOption) {
	for ot := range numSeekableObjectTypes {
		attrs[ot] = metric.WithAttributeSet(attribute.NewSet(attribute.String(AttrFileType, ot.String())))
	}

	return attrs
}()

// observePendingWritebacks reports value for every file type of pending that
// has had a read-miss writeback, zero included once its writebacks have
// finished.
func observePendingWritebacks(observer metric.Int64Observer, pending *[numSeekableObjectTypes]pendingWriteback, value func(*pendingWriteback) int64) {
	for ot := range pending {
		if p := &pending[ot]; p.used.Load() {
			observer.Observe(value(p), pendingWritebackAttrs[ot])
		}
	}
}

// beginPendingWriteback counts one read-miss writeback holding buf and returns
// the function that takes it out again, to be called exactly once.
func beginPendingWriteback(ot SeekableObjectType, buf []byte) (done func()) {
	ot, _, _ = safeAttrIdx(ot, UnknownSource, CompressionNone)
	held := int64(cap(buf))
	p := &pendingWritebacks[ot]
	p.used.Store(true)
	p.count.Add(1)
	p.bytes.Add(held)

	return func() {
		p.count.Add(-1)
		p.bytes.Add(-held)
	}
}

func RecordReadSize(ctx context.Context, dur time.Duration, ot SeekableObjectType, src Source, err error) {
	attrs := OKAttrs(ot, src, CompressionNone)
	if err != nil {
		attrs = ErrAttrs(ot, src, CompressionNone, err)
	}
	readSize.Record(ctx, float64(dur)/float64(time.Millisecond), attrs)
	readSizeCount.Add(ctx, 1, attrs)
}

// blob file_type is not a SeekableObjectType, so read.blob* build attrs inline
// rather than via the precomputed OKAttrs table.
func RecordReadBlob(ctx context.Context, dur time.Duration, bytes int64, path string, src Source, err error) {
	readBlob.Record(ctx, dur, bytes, metric.WithAttributes(
		attribute.String(AttrFileType, blobType(path)),
		attribute.String(AttrSource, src.String()),
		attribute.String(AttrCodec, CompressionNone.String()),
		attribute.String(AttrOutcome, Outcome(err)),
	))
}

func RecordReadBlobDecompress(ctx context.Context, dur time.Duration, bytes int64, path string, ct CompressionType, err error) {
	readBlobDecompress.Record(ctx, dur, bytes, metric.WithAttributes(
		attribute.String(AttrFileType, blobType(path)),
		attribute.String(AttrCodec, ct.String()),
		attribute.String(AttrOutcome, Outcome(err)),
	))
}

var meter = otel.Meter("github.com/e2b-dev/infra/packages/shared/pkg/storage")

var frameBudgetWait = utils.Must(telemetry.GetFloatHistogram(meter, telemetry.OrchestratorUploadFrameBudgetWait))

var frameBudgetAttempts = utils.Must(meter.Int64Counter(
	"orchestrator.storage.upload.frames.reservation_attempts",
	metric.WithDescription("Completed frame budget requests, including immediate grants and cancelled waits, by owner (upload or cache)"),
	metric.WithUnit("{request}"),
))

var _ = utils.Must(meter.Int64ObservableGauge(
	"orchestrator.storage.upload.frames.reserved",
	metric.WithDescription("Bytes charged to each frame budget, including unused upload reservations, by owner (upload or cache)"),
	metric.WithUnit("By"),
	metric.WithInt64Callback(func(_ context.Context, observer metric.Int64Observer) error {
		for _, b := range []*frameBudget{uploadFrameBudget, cacheFrameBudget} {
			used := b.used.Load()
			if used != 0 || b.limit.Load() != 0 {
				observer.Observe(used, b.attrs)
			}
		}

		return nil
	}),
))

var uploadReservationExceeded = utils.Must(meter.Int64Counter(
	"orchestrator.storage.upload.frames.reservation_exceeded",
	metric.WithDescription("Upload parts that exceeded their compressed frame reservation"),
	metric.WithUnit("{part}"),
))

var uploadReservationExceededBytes = utils.Must(meter.Int64Counter(
	"orchestrator.storage.upload.frames.reservation_exceeded_bytes",
	metric.WithDescription("Compressed frame bytes charged above upload part reservations"),
	metric.WithUnit("By"),
))

// uploadFramesHeld counts the memory compressed frames occupy, by capacity,
// from compression until their part is uploaded. See heldFrames.
var uploadFramesHeld = utils.Must(meter.Int64UpDownCounter(
	"orchestrator.storage.upload.frames.held",
	metric.WithDescription("Memory held by compressed frames of in-progress uploads, by allocated capacity, until their part is uploaded"),
	metric.WithUnit("By"),
))

var googleWriteTimerFactory = utils.Must(telemetry.NewTimerFactory(meter,
	"orchestrator.storage.gcs.write",
	"Duration of GCS writes",
	"Total bytes written to GCS",
	"Total writes to GCS",
))

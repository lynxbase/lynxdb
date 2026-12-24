package otlpcommon

import (
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
)

// FoldIndexedAttributes scans OTLP key-value attributes for flattened numbered
// array keys (such as OpenInference llm.input_messages.0.message.role), folds
// each prefix group into a binary vec.KindVariant array written to b at row via
// PutVariant (or PutRest on column overflow), and emits non-indexed attributes
// via onOther.
//
// Pass a reusable *shred.IndexedFolder to avoid per-record allocations.
func FoldIndexedAttributes(
	b *shred.Batch,
	row int,
	attrs []*commonpb.KeyValue,
	folder *shred.IndexedFolder,
	onOther func(idx int, attr *commonpb.KeyValue) error,
) (int, error) {
	if folder == nil {
		folder = &shred.IndexedFolder{}
	}
	folder.Reset()
	var stackBuf [256]byte
	buf := stackBuf[:0]
	var m batchMapper
	for i, attr := range attrs {
		if attr == nil {
			continue
		}
		if prefix, arrIdx, suffix, ok := shred.SplitIndexedPath(attr.Key); ok {
			var err error
			buf, err = m.appendVariantAnyValue(buf[:0], attr.Value, 0)
			if err != nil {
				folder.Reset()

				return 0, err
			}
			folder.Add(prefix, arrIdx, suffix, buf)

			continue
		}
		if onOther != nil {
			if err := onOther(i, attr); err != nil {
				folder.Reset()

				return 0, err
			}
		}
	}
	if !folder.HasEntries() {
		return 0, nil
	}

	return folder.FlushToBatch(b, row), nil
}

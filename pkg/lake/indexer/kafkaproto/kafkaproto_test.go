package kafkaproto

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/pbkdf2"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

func TestRecordBatchV2EncodeDecodeAndCompressionCodecs(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 24, 15, 30, 0, 0, time.UTC)

	input := []Record{
		{
			Key:       []byte("k0"),
			Value:     []byte(`{"schema":"lynxdb.lake.object.v1","source_uri":"s3://b/a.parquet"}`),
			Timestamp: now,
			Headers:   []Header{{Key: "h1", Value: []byte("v1")}},
		},
		{
			Key:       nil,
			Value:     []byte(`{"schema":"lynxdb.lake.object.v1","source_uri":"s3://b/b.parquet"}`),
			Timestamp: now.Add(250 * time.Millisecond),
			Headers:   []Header{{Key: "h2", Value: nil}},
		},
	}

	rawBatch := EncodeRecordBatch(input, now)
	// Stamp baseOffset = 40 so records decode as offsets 40 and 41.
	binary.BigEndian.PutUint64(rawBatch[0:8], 40)

	// Test uncompressed + all 4 compression codecs (gzip, raw snappy, xerial snappy, lz4, zstd).
	uncompRecords := rawBatch[61:]
	compressWith := func(codec int16, comp []byte) []byte {
		batchLen := recordBatchBodyPrefix + len(comp)
		frame := make([]byte, 12+batchLen)
		copy(frame[:61], rawBatch[:61])
		binary.BigEndian.PutUint32(frame[8:12], uint32(batchLen))
		binary.BigEndian.PutUint16(frame[21:23], uint16(codec))
		copy(frame[61:], comp)
		crc := crc32.Checksum(frame[21:], castagnoliTable)
		binary.BigEndian.PutUint32(frame[17:21], crc)

		return frame
	}

	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	_, _ = gw.Write(uncompRecords)
	_ = gw.Close()

	rawSnap := snappy.Encode(nil, uncompRecords)
	var xerialSnap bytes.Buffer
	xerialSnap.Write(xerialSnappyHdr)
	_ = binary.Write(&xerialSnap, binary.BigEndian, uint32(1))
	_ = binary.Write(&xerialSnap, binary.BigEndian, uint32(1))
	_ = binary.Write(&xerialSnap, binary.BigEndian, uint32(len(rawSnap)))
	xerialSnap.Write(rawSnap)

	var lz4Buf bytes.Buffer
	lw := lz4.NewWriter(&lz4Buf)
	_, _ = lw.Write(uncompRecords)
	_ = lw.Close()

	zw, _ := zstd.NewWriter(nil)
	zstdComp := zw.EncodeAll(uncompRecords, nil)

	variants := []struct {
		name  string
		batch []byte
	}{
		{"none", rawBatch},
		{"gzip", compressWith(codecGzip, gzBuf.Bytes())},
		{"snappy_raw", compressWith(codecSnappy, rawSnap)},
		{"snappy_xerial", compressWith(codecSnappy, xerialSnap.Bytes())},
		{"lz4", compressWith(codecLZ4, lz4Buf.Bytes())},
		{"zstd", compressWith(codecZstd, zstdComp)},
	}

	for _, tc := range variants {
		// Append 5 trailing garbage bytes simulating Fetch MaxBytes mid-frame truncation.
		stream := append(bytes.Clone(tc.batch), 0, 1, 2, 3, 4)
		got, err := DecodeRecordStream(stream, "lake.topic", 2, 40)
		if err != nil {
			t.Fatalf("%s DecodeRecordStream: %v", tc.name, err)
		}
		if len(got) != 2 || got[0].Offset != 40 || got[1].Offset != 41 {
			t.Fatalf("%s decoded records = %+v", tc.name, got)
		}
		if string(got[0].Key) != "k0" || got[1].Key != nil || string(got[0].Headers[0].Value) != "v1" {
			t.Fatalf("%s record content mismatch: %+v", tc.name, got)
		}
	}

	// Corrupt CRC32C must fail cleanly.
	corrupted := bytes.Clone(rawBatch)
	corrupted[len(corrupted)-1] ^= 0xff
	if _, err := DecodeRecordStream(corrupted, "lake.topic", 0, 0); !errors.Is(err, ErrProtocolFrame) {
		t.Fatalf("expected ErrProtocolFrame on CRC mismatch, got %v", err)
	}
}

func TestGroupConsumerWireProtocolAndSCRAMOverPipe(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	const (
		wantUser = "lynx-user"
		wantPass = "lynx-scram-secret"
	)
	salt := []byte("0123456789abcdef")
	const iters = 4096
	saltedPass, err := pbkdf2.Key(sha256.New, wantPass, salt, iters, 32)
	if err != nil {
		t.Fatalf("pbkdf2: %v", err)
	}
	serverKey := scramHMAC(sha256.New, saltedPass, []byte("Server Key"))

	var (
		mu              sync.Mutex
		committedOffset int64 = -1
		dlqBatches      [][]Record
		leftGroup       bool
		rebalanceNextHB bool
	)

	handleConn := func(conn net.Conn) {
		defer conn.Close()
		var scramClientFirstBare, scramServerFirst string

		for {
			var lenBuf [4]byte
			if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
				return
			}
			reqLen := int(binary.BigEndian.Uint32(lenBuf[:]))
			reqBuf := make([]byte, reqLen)
			if _, err := io.ReadFull(conn, reqBuf); err != nil {
				return
			}

			d := NewWireDecoder(reqBuf)
			apiKey := d.Int16()
			_ = d.Int16() // apiVersion
			corrID := d.Int32()
			_ = d.NullableString() // clientID

			var resp WireEncoder
			switch apiKey {
			case APISaslHandshake:
				mech := d.String()
				if mech != "SCRAM-SHA-256" {
					resp.Int16(ErrCodeSaslAuthenticationFailed)
				} else {
					resp.Int16(ErrCodeNone)
				}
				resp.Int32(1)
				resp.String("SCRAM-SHA-256")

			case APISaslAuthenticate:
				tok := string(d.Bytes())
				if strings.HasPrefix(tok, "n,,") {
					scramClientFirstBare = strings.TrimPrefix(tok, "n,,")
					attrs := parseSCRAMAttrs(scramClientFirstBare)
					sNonce := attrs["r"] + "srvnonce"
					scramServerFirst = "r=" + sNonce + ",s=" + base64.StdEncoding.EncodeToString(salt) + ",i=4096"
					resp.Int16(ErrCodeNone)
					resp.NullableString(nil)
					resp.Bytes([]byte(scramServerFirst))
				} else {
					idx := strings.LastIndex(tok, ",p=")
					withoutProof := tok[:idx]
					authMsg := scramClientFirstBare + "," + scramServerFirst + "," + withoutProof
					srvSig := base64.StdEncoding.EncodeToString(scramHMAC(sha256.New, serverKey, []byte(authMsg)))
					resp.Int16(ErrCodeNone)
					resp.NullableString(nil)
					resp.Bytes([]byte("v=" + srvSig))
				}

			case APIMetadata:
				tCount := int(d.Int32())
				topics := make([]string, tCount)
				for i := range tCount {
					topics[i] = d.String()
				}
				resp.Int32(1) // 1 broker
				resp.Int32(1)
				resp.String("kafka-pipe")
				resp.Int32(9092)
				resp.NullableString(nil)
				resp.Int32(1) // controller_id
				resp.Int32(int32(len(topics)))
				for _, tName := range topics {
					resp.Int16(ErrCodeNone)
					resp.String(tName)
					resp.Int8(0)
					resp.Int32(1) // 1 partition
					resp.Int16(ErrCodeNone)
					resp.Int32(0) // partition 0
					resp.Int32(1) // leader 1
					resp.Int32(1)
					resp.Int32(1)
					resp.Int32(1)
					resp.Int32(1)
				}

			case APIFindCoordinator:
				resp.Int16(ErrCodeNone)
				resp.Int32(1)
				resp.String("kafka-pipe")
				resp.Int32(9092)

			case APIJoinGroup:
				_ = d.String() // group
				_ = d.Int32()  // session
				_ = d.Int32()  // rebalance
				_ = d.String() // memberID
				_ = d.String() // protoType
				_ = d.Int32()  // proto count
				pName := d.String()
				subBytes := d.Bytes()

				resp.Int16(ErrCodeNone)
				resp.Int32(7) // generation
				resp.String(pName)
				resp.String("member-1") // leader
				resp.String("member-1") // member
				resp.Int32(1)
				resp.String("member-1")
				resp.Bytes(subBytes)

			case APISyncGroup:
				_ = d.String()
				_ = d.Int32()
				_ = d.String()
				aCount := int(d.Int32())
				var assign []byte
				for range aCount {
					_ = d.String()
					assign = bytes.Clone(d.Bytes())
				}
				resp.Int16(ErrCodeNone)
				resp.Bytes(assign)

			case APIOffsetFetch:
				mu.Lock()
				cur := committedOffset
				mu.Unlock()
				resp.Int32(1)
				resp.String("lake.events")
				resp.Int32(1)
				resp.Int32(0)
				resp.Int64(cur)
				resp.NullableString(nil)
				resp.Int16(ErrCodeNone)

			case APIListOffsets:
				_ = d.Int32()
				_ = d.Int32()
				tName := d.String()
				_ = d.Int32()
				p := d.Int32()
				ts := d.Int64()
				off := int64(5)
				if ts == -2 {
					off = 0
				}
				resp.Int32(1)
				resp.String(tName)
				resp.Int32(1)
				resp.Int32(p)
				resp.Int16(ErrCodeNone)
				resp.Int64(0)
				resp.Int64(off)

			case APIHeartbeat:
				mu.Lock()
				reb := rebalanceNextHB
				rebalanceNextHB = false
				mu.Unlock()
				if reb {
					resp.Int16(ErrCodeRebalanceInProgress)
				} else {
					resp.Int16(ErrCodeNone)
				}

			case APIFetch:
				batch := EncodeRecordBatch([]Record{
					{Key: []byte("k0"), Value: []byte("payload-0")},
				}, time.Now().UTC())
				binary.BigEndian.PutUint64(batch[0:8], 0)

				resp.Int32(0) // throttle_time_ms
				resp.Int32(1)
				resp.String("lake.events")
				resp.Int32(1)
				resp.Int32(0)
				resp.Int16(ErrCodeNone)
				resp.Int64(5) // high_watermark
				resp.Int64(5) // last_stable_offset
				resp.Int32(0) // aborted_transactions
				resp.Bytes(batch)

			case APIOffsetCommit:
				_ = d.String()
				_ = d.Int32()
				_ = d.String()
				_ = d.Int64()
				_ = d.Int32()
				tName := d.String()
				_ = d.Int32()
				p := d.Int32()
				off := d.Int64()
				mu.Lock()
				committedOffset = off
				mu.Unlock()

				resp.Int32(1)
				resp.String(tName)
				resp.Int32(1)
				resp.Int32(p)
				resp.Int16(ErrCodeNone)

			case APIProduce:
				_ = d.NullableString()
				_ = d.Int16()
				_ = d.Int32()
				_ = d.Int32()
				tName := d.String()
				_ = d.Int32()
				p := d.Int32()
				rawBatch := d.Bytes()
				decoded, _ := DecodeRecordStream(rawBatch, tName, p, 0)
				mu.Lock()
				dlqBatches = append(dlqBatches, decoded)
				mu.Unlock()

				resp.Int32(1)
				resp.String(tName)
				resp.Int32(1)
				resp.Int32(p)
				resp.Int16(ErrCodeNone)
				resp.Int64(0)
				resp.Int64(-1)

			case APILeaveGroup:
				mu.Lock()
				leftGroup = true
				mu.Unlock()
				resp.Int16(ErrCodeNone)
			}

			var frame WireEncoder
			frame.Int32(int32(4 + len(resp.Buf)))
			frame.Int32(corrID)
			frame.Buf = append(frame.Buf, resp.Buf...)
			if _, err := conn.Write(frame.Buf); err != nil {
				return
			}
		}
	}

	var assignedCalls, revokedCalls int
	gc, err := NewGroupConsumer(ConsumerConfig{
		Brokers:           []string{"kafka-pipe:9092"},
		Topic:             "lake.events",
		GroupID:           "lynx-group",
		StartOffset:       "earliest",
		HeartbeatInterval: 10 * time.Millisecond,
		SASL: SASLOptions{
			Mechanism: "SCRAM-SHA-256",
			Username:  wantUser,
			Password:  wantPass,
		},
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			c1, c2 := net.Pipe()
			go handleConn(c2)
			return c1, nil
		},
		OnPartitionsAssigned: func(_ context.Context, parts []int32, _ map[int32]int64) {
			if len(parts) == 1 && parts[0] == 0 {
				assignedCalls++
			}
		},
		OnPartitionsRevoked: func(_ context.Context, parts []int32) {
			if len(parts) == 1 && parts[0] == 0 {
				revokedCalls++
			}
		},
	})
	if err != nil {
		t.Fatalf("NewGroupConsumer: %v", err)
	}

	recs, wms, err := gc.Poll(ctx, 10)
	if err != nil {
		t.Fatalf("Poll: %v", err)
	}
	if len(recs) != 1 || string(recs[0].Value) != "payload-0" || len(wms) != 1 || wms[0].HighWatermark != 5 {
		t.Fatalf("Poll got recs=%+v wms=%+v", recs, wms)
	}
	if err := gc.CommitOffsets(ctx, map[int32]int64{0: 1}); err != nil {
		t.Fatalf("CommitOffsets: %v", err)
	}
	if err := gc.ProduceDLQ(ctx, "lake.dlq", []byte("dk"), []byte("dv"), []Header{{Key: "x-lynxdb-indexer", Value: []byte("idx1")}}); err != nil {
		t.Fatalf("ProduceDLQ: %v", err)
	}

	// Trigger rebalance during paused heartbeat Poll(0).
	gc.Pause([]int32{0})
	mu.Lock()
	rebalanceNextHB = true
	mu.Unlock()
	time.Sleep(15 * time.Millisecond)
	if _, _, err := gc.Poll(ctx, 0); err != nil {
		t.Fatalf("Poll during rebalance: %v", err)
	}
	if err := gc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if committedOffset != 1 || len(dlqBatches) != 1 || !leftGroup || assignedCalls != 2 || revokedCalls != 1 {
		t.Fatalf("wire state: committed=%d dlq=%d left=%v assigned=%d revoked=%d",
			committedOffset, len(dlqBatches), leftGroup, assignedCalls, revokedCalls)
	}
}

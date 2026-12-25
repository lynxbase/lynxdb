package kafkaproto

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultClientID          = "lynxdb-lake-indexer"
	defaultSessionTimeoutMS  = 30_000
	defaultHeartbeatInterval = 3 * time.Second
	defaultFetchMaxWaitMS    = 500
	defaultFetchMaxBytes     = 4 << 20
	maxWireFrameBytes        = 128 << 20
)

// DialFunc dials a raw TCP connection to addr (used for custom transport or in-memory test pipes).
type DialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// PartitionHighWatermark carries a partition's latest high-watermark offset.
type PartitionHighWatermark struct {
	Partition     int32
	HighWatermark int64
}

// ConsumerConfig configures a GroupConsumer.
type ConsumerConfig struct {
	Brokers           []string
	Topic             string
	GroupID           string
	ClientID          string
	StartOffset       string // "latest" (default) or "earliest"
	SessionTimeoutMS  int32
	HeartbeatInterval time.Duration
	FetchMaxWait      time.Duration
	FetchMaxBytes     int32
	MetadataRefresh   time.Duration
	TLS               TLSOptions
	SASL              SASLOptions
	DialContext       DialFunc

	OnPartitionsAssigned func(ctx context.Context, partitions []int32, committed map[int32]int64)
	OnPartitionsRevoked  func(ctx context.Context, partitions []int32)
}

type brokerConn struct {
	mu      sync.Mutex
	addr    string
	conn    net.Conn
	corrSeq atomic.Int32
}

func (bc *brokerConn) close() {
	bc.mu.Lock()
	if bc.conn != nil {
		_ = bc.conn.Close()
		bc.conn = nil
	}
	bc.mu.Unlock()
}

// GroupConsumer implements a Kafka consumer group member and DLQ producer with
// manual offset commits (`EnableAutoCommit` disabled) and Pause/Resume support.
type GroupConsumer struct {
	cfg     ConsumerConfig
	tlsCfg  *tls.Config
	dialFn  DialFunc
	startAt int64 // -1 = latest, -2 = earliest

	mu            sync.Mutex
	conns         map[string]*brokerConn
	brokers       map[int32]string
	partLeaders   map[string]map[int32]int32 // topic -> partition -> brokerID
	coordinator   string
	memberID      string
	generationID  int32
	joined        bool
	assigned      []int32
	fetchPos      map[int32]int64
	highWatermark map[int32]int64
	pausedSet     map[int32]bool
	lastHeartbeat time.Time
	lastMetaAt    time.Time
	dlqRR         uint64
	closed        bool
}

// NewGroupConsumer constructs a GroupConsumer for cfg.Topic and cfg.GroupID.
func NewGroupConsumer(cfg ConsumerConfig) (*GroupConsumer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafkaproto: at least one broker is required")
	}
	if strings.TrimSpace(cfg.Topic) == "" {
		return nil, errors.New("kafkaproto: topic is required")
	}
	if strings.TrimSpace(cfg.GroupID) == "" {
		return nil, errors.New("kafkaproto: group_id is required")
	}
	if cfg.ClientID == "" {
		cfg.ClientID = defaultClientID
	}
	if cfg.SessionTimeoutMS <= 0 {
		cfg.SessionTimeoutMS = defaultSessionTimeoutMS
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = defaultHeartbeatInterval
	}
	if cfg.FetchMaxWait <= 0 {
		cfg.FetchMaxWait = time.Duration(defaultFetchMaxWaitMS) * time.Millisecond
	}
	if cfg.FetchMaxBytes <= 0 {
		cfg.FetchMaxBytes = defaultFetchMaxBytes
	}
	if cfg.MetadataRefresh <= 0 {
		cfg.MetadataRefresh = 30 * time.Second
	}

	tlsCfg, err := cfg.TLS.BuildTLSConfig()
	if err != nil {
		return nil, err
	}
	dialFn := cfg.DialContext
	if dialFn == nil {
		dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
		dialFn = dialer.DialContext
	}
	startAt := int64(-1) // latest
	if strings.EqualFold(strings.TrimSpace(cfg.StartOffset), "earliest") {
		startAt = -2
	}

	return &GroupConsumer{
		cfg:           cfg,
		tlsCfg:        tlsCfg,
		dialFn:        dialFn,
		startAt:       startAt,
		conns:         make(map[string]*brokerConn),
		brokers:       make(map[int32]string),
		partLeaders:   make(map[string]map[int32]int32),
		fetchPos:      make(map[int32]int64),
		highWatermark: make(map[int32]int64),
		pausedSet:     make(map[int32]bool),
	}, nil
}

// Pause suspends record fetching on partitions while keeping coordinator heartbeats active.
func (c *GroupConsumer) Pause(partitions []int32) {
	c.mu.Lock()
	for _, p := range partitions {
		c.pausedSet[p] = true
	}
	c.mu.Unlock()
}

// Resume re-enables record fetching on partitions.
func (c *GroupConsumer) Resume(partitions []int32) {
	c.mu.Lock()
	for _, p := range partitions {
		delete(c.pausedSet, p)
	}
	c.mu.Unlock()
}

// Paused returns the sorted list of currently paused partitions.
func (c *GroupConsumer) Paused() []int32 {
	c.mu.Lock()
	out := make([]int32, 0, len(c.pausedSet))
	for p := range c.pausedSet {
		out = append(out, p)
	}
	c.mu.Unlock()
	slices.Sort(out)

	return out
}

// Ping verifies broker connectivity and topic metadata availability.
func (c *GroupConsumer) Ping(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errors.New("kafkaproto: consumer closed")
	}

	return c.refreshMetadataLocked(ctx, []string{c.cfg.Topic})
}

// Poll drives group join/rebalance, coordinator heartbeats, and (for unpaused
// partitions) fetches up to maxRecords records alongside partition high watermarks.
func (c *GroupConsumer) Poll(ctx context.Context, maxRecords int) ([]Record, []PartitionHighWatermark, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, nil, io.EOF
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	// 1. Refresh metadata periodically or on cold start.
	if len(c.brokers) == 0 || time.Since(c.lastMetaAt) >= c.cfg.MetadataRefresh {
		if err := c.refreshMetadataLocked(ctx, []string{c.cfg.Topic}); err != nil {
			return nil, nil, err
		}
	}

	// 2. Ensure group membership.
	if !c.joined {
		if err := c.joinAndSyncLocked(ctx); err != nil {
			return nil, nil, err
		}
	}

	// 3. Send coordinator Heartbeat on schedule EVEN WHEN PAUSED so the member
	// never trips max.poll.interval.ms / session.timeout.ms.
	if time.Since(c.lastHeartbeat) >= c.cfg.HeartbeatInterval {
		if err := c.heartbeatLocked(ctx); err != nil {
			var be *BrokerError
			if errors.As(err, &be) && (IsRebalanceCode(be.Code) || IsCoordinatorMoveCode(be.Code)) {
				c.revokeAllLocked(ctx)
				if IsCoordinatorMoveCode(be.Code) {
					c.coordinator = ""
				}
				if IsRebalanceCode(be.Code) && be.Code == ErrCodeUnknownMemberID {
					c.memberID = ""
				}
				if jerr := c.joinAndSyncLocked(ctx); jerr != nil {
					return nil, nil, jerr
				}
			} else {
				return nil, nil, err
			}
		}
	}

	// 4. Collect active (assigned && !paused) partitions if maxRecords > 0.
	if len(c.assigned) == 0 {
		return nil, nil, nil
	}

	var activeParts []int32
	if maxRecords > 0 {
		for _, p := range c.assigned {
			if !c.pausedSet[p] {
				activeParts = append(activeParts, p)
			}
		}
	}

	if len(activeParts) == 0 {
		return nil, c.snapshotWatermarksLocked(), nil
	}

	recs, err := c.fetchActiveLocked(ctx, activeParts, maxRecords)
	if err != nil {
		return nil, c.snapshotWatermarksLocked(), err
	}

	return recs, c.snapshotWatermarksLocked(), nil
}

func (c *GroupConsumer) snapshotWatermarksLocked() []PartitionHighWatermark {
	out := make([]PartitionHighWatermark, 0, len(c.assigned))
	for _, p := range c.assigned {
		out = append(out, PartitionHighWatermark{
			Partition:     p,
			HighWatermark: c.highWatermark[p],
		})
	}

	return out
}

// CommitOffsets commits explicit per-partition offsets to the Group Coordinator.
func (c *GroupConsumer) CommitOffsets(ctx context.Context, offsets map[int32]int64) error {
	if len(offsets) == 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errors.New("kafkaproto: consumer closed")
	}
	if err := c.ensureCoordinatorLocked(ctx); err != nil {
		return err
	}

	parts := make([]int32, 0, len(offsets))
	for p := range offsets {
		parts = append(parts, p)
	}
	slices.Sort(parts)

	// OffsetCommit Request v2: group_id, generation_id, member_id, retention_time(-1), topics[topic, partitions[p, offset, metadata]].
	var req WireEncoder
	req.String(c.cfg.GroupID)
	req.Int32(c.generationID)
	req.String(c.memberID)
	req.Int64(-1) // broker default retention
	req.Int32(1)  // 1 topic
	req.String(c.cfg.Topic)
	req.Int32(int32(len(parts)))
	var emptyMeta *string
	for _, p := range parts {
		req.Int32(p)
		req.Int64(offsets[p])
		req.NullableString(emptyMeta)
	}

	resp, err := c.callBrokerLocked(ctx, c.coordinator, APIOffsetCommit, 2, req.Buf)
	if err != nil {
		return err
	}
	d := NewWireDecoder(resp)
	topicCount := int(d.Int32())
	for range topicCount {
		_ = d.String()
		pCount := int(d.Int32())
		for range pCount {
			_ = d.Int32()
			code := d.Int16()
			if d.Err() != nil {
				return d.Err()
			}
			if code != ErrCodeNone {
				if IsCoordinatorMoveCode(code) {
					c.coordinator = ""
				}

				return &BrokerError{Op: "OffsetCommit", Code: code}
			}
		}
	}

	return d.Err()
}

// ProduceDLQ writes a single poison-pill record with headers to dlqTopic.
func (c *GroupConsumer) ProduceDLQ(ctx context.Context, dlqTopic string, key, value []byte, headers []Header) error {
	dlqTopic = strings.TrimSpace(dlqTopic)
	if dlqTopic == "" {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errors.New("kafkaproto: consumer closed")
	}

	leaders := c.partLeaders[dlqTopic]
	if len(leaders) == 0 {
		if err := c.refreshMetadataLocked(ctx, []string{c.cfg.Topic, dlqTopic}); err != nil {
			return err
		}
		leaders = c.partLeaders[dlqTopic]
		if len(leaders) == 0 {
			return fmt.Errorf("kafkaproto: dlq topic %q has no available partitions", dlqTopic)
		}
	}

	parts := make([]int32, 0, len(leaders))
	for p := range leaders {
		parts = append(parts, p)
	}
	slices.Sort(parts)
	targetPart := parts[int(c.dlqRR)%len(parts)]
	c.dlqRR++

	leaderID := leaders[targetPart]
	addr := c.brokers[leaderID]
	if addr == "" {
		addr = c.cfg.Brokers[0]
	}

	batchBytes := EncodeRecordBatch([]Record{{
		Key:       key,
		Value:     value,
		Headers:   headers,
		Timestamp: time.Now().UTC(),
	}}, time.Now().UTC())

	// Produce Request v3: transactional_id(null), acks(-1), timeout_ms(15000), topics[1].
	var req WireEncoder
	req.NullableString(nil)
	req.Int16(-1) // wait for all in-sync replicas
	req.Int32(15_000)
	req.Int32(1)
	req.String(dlqTopic)
	req.Int32(1)
	req.Int32(targetPart)
	req.Bytes(batchBytes)

	resp, err := c.callBrokerLocked(ctx, addr, APIProduce, 3, req.Buf)
	if err != nil {
		delete(c.partLeaders, dlqTopic)

		return err
	}
	d := NewWireDecoder(resp)
	tCount := int(d.Int32())
	for range tCount {
		_ = d.String()
		pCount := int(d.Int32())
		for range pCount {
			_ = d.Int32()
			code := d.Int16()
			_ = d.Int64() // base_offset
			_ = d.Int64() // log_append_time
			if d.Err() != nil {
				return d.Err()
			}
			if code != ErrCodeNone {
				delete(c.partLeaders, dlqTopic)

				return &BrokerError{Op: "Produce", Code: code}
			}
		}
	}

	return d.Err()
}

// Close leaves the consumer group cleanly and closes all broker connections.
func (c *GroupConsumer) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true

	if c.joined && c.coordinator != "" && c.memberID != "" {
		lctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		var req WireEncoder
		req.String(c.cfg.GroupID)
		req.String(c.memberID)
		_, _ = c.callBrokerLocked(lctx, c.coordinator, APILeaveGroup, 0, req.Buf)
		cancel()
	}
	for _, bc := range c.conns {
		bc.close()
	}
	clear(c.conns)

	return nil
}

func (c *GroupConsumer) revokeAllLocked(ctx context.Context) {
	if len(c.assigned) > 0 && c.cfg.OnPartitionsRevoked != nil {
		revoked := slices.Clone(c.assigned)
		// Release c.mu around callback if callback calls CommitOffsets?
		// Keep callback safe by allowing re-entrant CommitOffsets via locked helper or calling before clearing.
		c.mu.Unlock()
		c.cfg.OnPartitionsRevoked(ctx, revoked)
		c.mu.Lock()
	}
	c.joined = false
	c.assigned = nil
	clear(c.fetchPos)
	clear(c.highWatermark)
	clear(c.pausedSet)
}

func (c *GroupConsumer) refreshMetadataLocked(ctx context.Context, topics []string) error {
	var req WireEncoder
	req.Int32(int32(len(topics)))
	for _, t := range topics {
		req.String(t)
	}

	candidates := make([]string, 0, len(c.cfg.Brokers)+len(c.brokers))
	candidates = append(candidates, c.cfg.Brokers...)
	for _, addr := range c.brokers {
		if !slices.Contains(candidates, addr) {
			candidates = append(candidates, addr)
		}
	}

	var resp []byte
	var lastErr error
	for _, addr := range candidates {
		r, err := c.callBrokerLocked(ctx, addr, APIMetadata, 1, req.Buf)
		if err == nil {
			resp = r

			break
		}
		lastErr = err
	}
	if resp == nil {
		if lastErr != nil {
			return lastErr
		}

		return errors.New("kafkaproto: metadata request failed across all seed brokers")
	}

	// Metadata Response v1: brokers[node_id, host, port, rack], controller_id, topics[err, topic, is_internal, partitions[err, id, leader, replicas, isr]].
	d := NewWireDecoder(resp)
	bCount := int(d.Int32())
	if d.Err() != nil || bCount < 0 {
		return ErrProtocolFrame
	}
	newBrokers := make(map[int32]string, bCount)
	for range bCount {
		nodeID := d.Int32()
		host := d.String()
		port := d.Int32()
		_ = d.NullableString() // rack
		if d.Err() != nil {
			return d.Err()
		}
		newBrokers[nodeID] = net.JoinHostPort(host, strconv.Itoa(int(port)))
	}
	_ = d.Int32() // controller_id

	tCount := int(d.Int32())
	if d.Err() != nil || tCount < 0 {
		return ErrProtocolFrame
	}
	for range tCount {
		tErr := d.Int16()
		tName := d.String()
		_ = d.Int8() // is_internal
		pCount := int(d.Int32())
		if d.Err() != nil {
			return d.Err()
		}
		if tErr != ErrCodeNone {
			return &BrokerError{Op: "Metadata(" + tName + ")", Code: tErr}
		}
		pMap := make(map[int32]int32, max(pCount, 0))
		for range pCount {
			pErr := d.Int16()
			pID := d.Int32()
			leader := d.Int32()
			repCount := int(d.Int32())
			for range repCount {
				_ = d.Int32()
			}
			isrCount := int(d.Int32())
			for range isrCount {
				_ = d.Int32()
			}
			if d.Err() != nil {
				return d.Err()
			}
			if pErr == ErrCodeNone && leader >= 0 {
				pMap[pID] = leader
			}
		}
		c.partLeaders[tName] = pMap
	}

	if len(newBrokers) > 0 {
		c.brokers = newBrokers
	}
	c.lastMetaAt = time.Now()

	return nil
}

func (c *GroupConsumer) ensureCoordinatorLocked(ctx context.Context) error {
	if c.coordinator != "" {
		return nil
	}
	var req WireEncoder
	req.String(c.cfg.GroupID)

	for _, addr := range c.cfg.Brokers {
		resp, err := c.callBrokerLocked(ctx, addr, APIFindCoordinator, 0, req.Buf)
		if err != nil {
			continue
		}
		d := NewWireDecoder(resp)
		code := d.Int16()
		nodeID := d.Int32()
		host := d.String()
		port := d.Int32()
		if d.Err() != nil {
			return d.Err()
		}
		if code != ErrCodeNone {
			return &BrokerError{Op: "FindCoordinator", Code: code}
		}
		c.coordinator = net.JoinHostPort(host, strconv.Itoa(int(port)))
		c.brokers[nodeID] = c.coordinator

		return nil
	}

	return errors.New("kafkaproto: unable to reach any broker for FindCoordinator")
}

func (c *GroupConsumer) joinAndSyncLocked(ctx context.Context) error {
	if err := c.refreshMetadataLocked(ctx, []string{c.cfg.Topic}); err != nil {
		return err
	}
	if err := c.ensureCoordinatorLocked(ctx); err != nil {
		return err
	}

	// ConsumerProtocol Subscription v0: version(0), topics([topic]), user_data(null).
	var subMeta WireEncoder
	subMeta.Int16(0)
	subMeta.Int32(1)
	subMeta.String(c.cfg.Topic)
	subMeta.NullableBytes(nil)

	// JoinGroup Request v1: group_id, session_timeout, rebalance_timeout, member_id, protocol_type("consumer"), protocols[("range", subMeta)].
	var jReq WireEncoder
	jReq.String(c.cfg.GroupID)
	jReq.Int32(c.cfg.SessionTimeoutMS)
	jReq.Int32(c.cfg.SessionTimeoutMS)
	jReq.String(c.memberID)
	jReq.String("consumer")
	jReq.Int32(1)
	jReq.String("range")
	jReq.Bytes(subMeta.Buf)

	jResp, err := c.callBrokerLocked(ctx, c.coordinator, APIJoinGroup, 1, jReq.Buf)
	if err != nil {
		c.coordinator = ""

		return err
	}
	jd := NewWireDecoder(jResp)
	jCode := jd.Int16()
	genID := jd.Int32()
	_ = jd.String() // group_protocol
	leaderID := jd.String()
	memberID := jd.String()
	mCount := int(jd.Int32())
	if jd.Err() != nil {
		return jd.Err()
	}
	if jCode != ErrCodeNone {
		if IsCoordinatorMoveCode(jCode) {
			c.coordinator = ""
		}
		if jCode == ErrCodeUnknownMemberID {
			c.memberID = ""
		}

		return &BrokerError{Op: "JoinGroup", Code: jCode}
	}

	members := make([]memberSub, 0, max(mCount, 0))
	for range mCount {
		mID := jd.String()
		mMeta := jd.Bytes()
		if jd.Err() != nil {
			return jd.Err()
		}
		topics := decodeSubscriptionTopics(mMeta, c.cfg.Topic)
		members = append(members, memberSub{id: mID, topics: topics})
	}

	c.memberID = memberID
	c.generationID = genID

	// SyncGroup Request v0: group_id, generation_id, member_id, group_assignment.
	var sReq WireEncoder
	sReq.String(c.cfg.GroupID)
	sReq.Int32(c.generationID)
	sReq.String(c.memberID)

	if memberID == leaderID && len(members) > 0 {
		assigns := c.computeRangeAssignmentsLocked(members)
		sReq.Int32(int32(len(assigns)))
		for _, a := range assigns {
			sReq.String(a.memberID)
			sReq.Bytes(a.payload)
		}
	} else {
		sReq.Int32(0)
	}

	sResp, err := c.callBrokerLocked(ctx, c.coordinator, APISyncGroup, 0, sReq.Buf)
	if err != nil {
		return err
	}
	sd := NewWireDecoder(sResp)
	sCode := sd.Int16()
	assignBytes := sd.Bytes()
	if sd.Err() != nil {
		return sd.Err()
	}
	if sCode != ErrCodeNone {
		return &BrokerError{Op: "SyncGroup", Code: sCode}
	}

	parts := decodeAssignedPartitions(assignBytes, c.cfg.Topic)
	slices.Sort(parts)

	committed, err := c.fetchInitialOffsetsLocked(ctx, parts)
	if err != nil {
		return err
	}

	c.assigned = parts
	clear(c.fetchPos)
	for _, p := range parts {
		c.fetchPos[p] = committed[p]
	}
	c.joined = true
	c.lastHeartbeat = time.Now()

	if c.cfg.OnPartitionsAssigned != nil {
		partsCopy := slices.Clone(parts)
		commCopy := make(map[int32]int64, len(committed))
		for k, v := range committed {
			commCopy[k] = v
		}
		c.mu.Unlock()
		c.cfg.OnPartitionsAssigned(ctx, partsCopy, commCopy)
		c.mu.Lock()
	}

	return nil
}

type memberSub struct {
	id     string
	topics []string
}

type encodedMemberAssign struct {
	memberID string
	payload  []byte
}

func (c *GroupConsumer) computeRangeAssignmentsLocked(members []memberSub) []encodedMemberAssign {
	sortedIDs := make([]string, 0, len(members))
	for _, m := range members {
		if slices.Contains(m.topics, c.cfg.Topic) {
			sortedIDs = append(sortedIDs, m.id)
		}
	}
	slices.Sort(sortedIDs)

	topicParts := make([]int32, 0, len(c.partLeaders[c.cfg.Topic]))
	for p := range c.partLeaders[c.cfg.Topic] {
		topicParts = append(topicParts, p)
	}
	slices.Sort(topicParts)

	byMember := make(map[string][]int32, len(members))
	if len(sortedIDs) > 0 && len(topicParts) > 0 {
		perMember := len(topicParts) / len(sortedIDs)
		extra := len(topicParts) % len(sortedIDs)
		cursor := 0
		for i, mID := range sortedIDs {
			n := perMember
			if i < extra {
				n++
			}
			byMember[mID] = topicParts[cursor : cursor+n]
			cursor += n
		}
	}

	out := make([]encodedMemberAssign, 0, len(members))
	for _, m := range members {
		assigned := byMember[m.id]
		var enc WireEncoder
		enc.Int16(0) // ConsumerProtocol Assignment v0
		if len(assigned) == 0 {
			enc.Int32(0)
		} else {
			enc.Int32(1)
			enc.String(c.cfg.Topic)
			enc.Int32(int32(len(assigned)))
			for _, p := range assigned {
				enc.Int32(p)
			}
		}
		enc.NullableBytes(nil) // user_data
		out = append(out, encodedMemberAssign{memberID: m.id, payload: enc.Buf})
	}

	return out
}

func decodeSubscriptionTopics(meta []byte, fallback string) []string {
	if len(meta) == 0 {
		return []string{fallback}
	}
	d := NewWireDecoder(meta)
	_ = d.Int16() // version
	n := int(d.Int32())
	if d.Err() != nil || n <= 0 {
		return []string{fallback}
	}
	out := make([]string, 0, n)
	for range n {
		out = append(out, d.String())
	}
	if d.Err() != nil {
		return []string{fallback}
	}

	return out
}

func decodeAssignedPartitions(assignBytes []byte, wantTopic string) []int32 {
	if len(assignBytes) == 0 {
		return nil
	}
	d := NewWireDecoder(assignBytes)
	_ = d.Int16() // version
	tCount := int(d.Int32())
	if d.Err() != nil || tCount <= 0 {
		return nil
	}
	var out []int32
	for range tCount {
		tName := d.String()
		pCount := int(d.Int32())
		for range pCount {
			p := d.Int32()
			if tName == wantTopic {
				out = append(out, p)
			}
		}
	}

	return out
}

func (c *GroupConsumer) fetchInitialOffsetsLocked(ctx context.Context, parts []int32) (map[int32]int64, error) {
	resolved := make(map[int32]int64, len(parts))
	if len(parts) == 0 {
		return resolved, nil
	}

	// OffsetFetch Request v1: group_id, topics[topic, partitions[...]].
	var req WireEncoder
	req.String(c.cfg.GroupID)
	req.Int32(1)
	req.String(c.cfg.Topic)
	req.Int32(int32(len(parts)))
	for _, p := range parts {
		req.Int32(p)
	}

	resp, err := c.callBrokerLocked(ctx, c.coordinator, APIOffsetFetch, 1, req.Buf)
	if err != nil {
		return nil, err
	}
	d := NewWireDecoder(resp)
	tCount := int(d.Int32())
	var needList []int32
	for range tCount {
		_ = d.String()
		pCount := int(d.Int32())
		for range pCount {
			p := d.Int32()
			off := d.Int64()
			_ = d.NullableString()
			code := d.Int16()
			if d.Err() != nil {
				return nil, d.Err()
			}
			if code != ErrCodeNone {
				return nil, &BrokerError{Op: "OffsetFetch", Code: code}
			}
			if off >= 0 {
				resolved[p] = off
			} else {
				needList = append(needList, p)
			}
		}
	}

	// Always query ListOffsets(-1 / latest) for high_watermark initialization,
	// and ListOffsets(c.startAt) for partitions without a committed offset.
	hwm, err := c.listOffsetsLocked(ctx, parts, -1)
	if err != nil {
		return nil, err
	}
	for p, w := range hwm {
		c.highWatermark[p] = w
	}

	if len(needList) > 0 {
		if c.startAt == -1 {
			for _, p := range needList {
				resolved[p] = hwm[p]
			}
		} else {
			earliest, lerr := c.listOffsetsLocked(ctx, needList, c.startAt)
			if lerr != nil {
				return nil, lerr
			}
			for _, p := range needList {
				resolved[p] = earliest[p]
			}
		}
	}

	return resolved, nil
}

func (c *GroupConsumer) listOffsetsLocked(ctx context.Context, parts []int32, timestamp int64) (map[int32]int64, error) {
	out := make(map[int32]int64, len(parts))
	byBroker := c.groupPartitionsByLeaderLocked(parts)

	for addr, bParts := range byBroker {
		// ListOffsets Request v1: replica_id(-1), topics[topic, partitions[p, timestamp]].
		var req WireEncoder
		req.Int32(-1)
		req.Int32(1)
		req.String(c.cfg.Topic)
		req.Int32(int32(len(bParts)))
		for _, p := range bParts {
			req.Int32(p)
			req.Int64(timestamp)
		}
		resp, err := c.callBrokerLocked(ctx, addr, APIListOffsets, 1, req.Buf)
		if err != nil {
			return nil, err
		}
		d := NewWireDecoder(resp)
		tCount := int(d.Int32())
		for range tCount {
			_ = d.String()
			pCount := int(d.Int32())
			for range pCount {
				p := d.Int32()
				code := d.Int16()
				_ = d.Int64() // timestamp
				off := d.Int64()
				if d.Err() != nil {
					return nil, d.Err()
				}
				if code != ErrCodeNone {
					return nil, &BrokerError{Op: "ListOffsets", Code: code}
				}
				out[p] = off
			}
		}
	}

	return out, nil
}

func (c *GroupConsumer) heartbeatLocked(ctx context.Context) error {
	var req WireEncoder
	req.String(c.cfg.GroupID)
	req.Int32(c.generationID)
	req.String(c.memberID)

	resp, err := c.callBrokerLocked(ctx, c.coordinator, APIHeartbeat, 0, req.Buf)
	if err != nil {
		return err
	}
	d := NewWireDecoder(resp)
	code := d.Int16()
	if d.Err() != nil {
		return d.Err()
	}
	if code != ErrCodeNone {
		return &BrokerError{Op: "Heartbeat", Code: code}
	}
	c.lastHeartbeat = time.Now()

	return nil
}

func (c *GroupConsumer) fetchActiveLocked(ctx context.Context, parts []int32, maxRecords int) ([]Record, error) {
	byBroker := c.groupPartitionsByLeaderLocked(parts)
	brokers := make([]string, 0, len(byBroker))
	for addr := range byBroker {
		brokers = append(brokers, addr)
	}
	slices.SortFunc(brokers, cmp.Compare)

	var all []Record
	for _, addr := range brokers {
		if len(all) >= maxRecords {
			break
		}
		bParts := byBroker[addr]
		// Fetch Request v4: replica_id(-1), max_wait_ms, min_bytes(1), max_bytes, isolation_level(0), topics[1].
		var req WireEncoder
		req.Int32(-1)
		req.Int32(int32(c.cfg.FetchMaxWait.Milliseconds()))
		req.Int32(1)
		req.Int32(c.cfg.FetchMaxBytes)
		req.Int8(0) // READ_UNCOMMITTED (0)
		req.Int32(1)
		req.String(c.cfg.Topic)
		req.Int32(int32(len(bParts)))
		perPartMax := max(c.cfg.FetchMaxBytes/int32(len(bParts)), 256<<10)
		for _, p := range bParts {
			req.Int32(p)
			req.Int64(c.fetchPos[p])
			req.Int32(perPartMax)
		}

		resp, err := c.callBrokerLocked(ctx, addr, APIFetch, 4, req.Buf)
		if err != nil {
			return all, err
		}
		d := NewWireDecoder(resp)
		_ = d.Int32() // throttle_time_ms
		tCount := int(d.Int32())
		for range tCount {
			tName := d.String()
			pCount := int(d.Int32())
			for range pCount {
				p := d.Int32()
				code := d.Int16()
				hwm := d.Int64()
				_ = d.Int64() // last_stable_offset
				abortedCount := int(d.Int32())
				for range max(abortedCount, 0) {
					_ = d.Int64() // producer_id
					_ = d.Int64() // first_offset
				}
				recordBytes := d.Bytes()
				if d.Err() != nil {
					return all, d.Err()
				}

				if code == ErrCodeOffsetOutOfRange {
					reset, rerr := c.listOffsetsLocked(ctx, []int32{p}, c.startAt)
					if rerr != nil {
						return all, rerr
					}
					c.fetchPos[p] = reset[p]

					continue
				}
				if code == ErrCodeNotLeaderOrFollower || code == ErrCodeUnknownTopicOrPart {
					c.lastMetaAt = time.Time{}

					return all, &BrokerError{Op: "Fetch", Code: code}
				}
				if code != ErrCodeNone {
					return all, &BrokerError{Op: "Fetch", Code: code}
				}

				if hwm >= 0 {
					c.highWatermark[p] = hwm
				}
				if len(recordBytes) == 0 {
					continue
				}

				minOff := c.fetchPos[p]
				recs, derr := DecodeRecordStream(recordBytes, tName, p, minOff)
				if derr != nil {
					return all, derr
				}
				for _, r := range recs {
					if len(all) >= maxRecords {
						break
					}
					all = append(all, r)
					if r.Offset+1 > c.fetchPos[p] {
						c.fetchPos[p] = r.Offset + 1
					}
				}
				// If batch only contained control markers at >= minOff, advance past hwm if empty.
				if len(recs) == 0 && hwm > c.fetchPos[p] {
					c.fetchPos[p] = hwm
				}
			}
		}
	}

	return all, nil
}

func (c *GroupConsumer) groupPartitionsByLeaderLocked(parts []int32) map[string][]int32 {
	out := make(map[string][]int32, max(len(c.brokers), 1))
	leaders := c.partLeaders[c.cfg.Topic]
	fallback := c.cfg.Brokers[0]
	for _, p := range parts {
		addr := fallback
		if lid, ok := leaders[p]; ok {
			if a := c.brokers[lid]; a != "" {
				addr = a
			}
		}
		out[addr] = append(out[addr], p)
	}

	return out
}

func (c *GroupConsumer) callBrokerLocked(ctx context.Context, addr string, apiKey, apiVer int16, body []byte) ([]byte, error) {
	bc := c.conns[addr]
	if bc == nil {
		bc = &brokerConn{addr: addr}
		c.conns[addr] = bc
	}

	resp, err := c.roundTripConn(ctx, bc, apiKey, apiVer, body)
	if err != nil {
		bc.close()
	}

	return resp, err
}

func (c *GroupConsumer) roundTripConn(ctx context.Context, bc *brokerConn, apiKey, apiVer int16, body []byte) ([]byte, error) {
	bc.mu.Lock()
	defer bc.mu.Unlock()

	if bc.conn == nil {
		rawConn, err := c.dialFn(ctx, "tcp", bc.addr)
		if err != nil {
			return nil, fmt.Errorf("kafkaproto dial %s: %w", bc.addr, err)
		}
		conn := rawConn
		if c.tlsCfg != nil {
			host, _, serr := net.SplitHostPort(bc.addr)
			if serr != nil {
				host = bc.addr
			}
			tcfg := c.tlsCfg.Clone()
			if tcfg.ServerName == "" {
				tcfg.ServerName = host
			}
			tlsConn := tls.Client(rawConn, tcfg)
			if herr := tlsConn.HandshakeContext(ctx); herr != nil {
				_ = rawConn.Close()

				return nil, fmt.Errorf("kafkaproto tls handshake %s: %w", bc.addr, herr)
			}
			conn = tlsConn
		}
		bc.conn = conn

		if c.cfg.SASL.normalizedMechanism() != "" {
			err := authenticateSASL(func(k, v int16, payload []byte) ([]byte, error) {
				return c.sendFrameRaw(ctx, bc, k, v, payload)
			}, c.cfg.SASL)
			if err != nil {
				_ = bc.conn.Close()
				bc.conn = nil

				return nil, err
			}
		}
	}

	return c.sendFrameRaw(ctx, bc, apiKey, apiVer, body)
}

func (c *GroupConsumer) sendFrameRaw(ctx context.Context, bc *brokerConn, apiKey, apiVer int16, body []byte) ([]byte, error) {
	corrID := bc.corrSeq.Add(1)
	clientID := c.cfg.ClientID

	// Request frame: size(4) + api_key(2) + api_version(2) + correlation_id(4) + client_id(2+len) + body.
	hdrLen := 2 + 2 + 4 + 2 + len(clientID)
	totalPayload := hdrLen + len(body)
	frame := make([]byte, 4+totalPayload)
	binary.BigEndian.PutUint32(frame[0:4], uint32(totalPayload))
	binary.BigEndian.PutUint16(frame[4:6], uint16(apiKey))
	binary.BigEndian.PutUint16(frame[6:8], uint16(apiVer))
	binary.BigEndian.PutUint32(frame[8:12], uint32(corrID))
	binary.BigEndian.PutUint16(frame[12:14], uint16(len(clientID)))
	copy(frame[14:14+len(clientID)], clientID)
	copy(frame[14+len(clientID):], body)

	deadline := time.Now().Add(30 * time.Second)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	_ = bc.conn.SetDeadline(deadline)
	stopCancel := context.AfterFunc(ctx, func() {
		_ = bc.conn.SetDeadline(time.Now())
	})
	defer stopCancel()

	if _, err := bc.conn.Write(frame); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		return nil, fmt.Errorf("kafkaproto write %s (api=%d): %w", bc.addr, apiKey, err)
	}

	var lenBuf [4]byte
	if _, err := io.ReadFull(bc.conn, lenBuf[:]); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		return nil, fmt.Errorf("kafkaproto read header %s (api=%d): %w", bc.addr, apiKey, err)
	}
	respLen := int(binary.BigEndian.Uint32(lenBuf[:]))
	if respLen < 4 || respLen > maxWireFrameBytes {
		return nil, fmt.Errorf("%w: response size %d out of bounds", ErrProtocolFrame, respLen)
	}

	respBuf := make([]byte, respLen)
	if _, err := io.ReadFull(bc.conn, respBuf); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		return nil, fmt.Errorf("kafkaproto read body %s (api=%d): %w", bc.addr, apiKey, err)
	}

	gotCorr := int32(binary.BigEndian.Uint32(respBuf[0:4]))
	if gotCorr != corrID {
		return nil, fmt.Errorf("%w: correlation id mismatch (got %d, want %d)", ErrProtocolFrame, gotCorr, corrID)
	}

	return respBuf[4:], nil
}

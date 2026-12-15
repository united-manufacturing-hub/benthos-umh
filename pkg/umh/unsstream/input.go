// Copyright 2026 UMH Systems GmbH
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package unsstream runs an operator over the UNS as a benthos input. The
// input reads umh.messages, the Kafka topic that holds the whole UNS, in
// offset order. It hands every message to the operator and emits the
// messages the operator returns, for the uns output to write back to the UNS.
//
// A stateful operator keeps no state of its own. On every start, the input
// reads umh.messages from its first offset and hands every message to a new
// operator, which rebuilds its state from them: the retention of the UNS (7
// days in umh-core) decides how far back the state reaches. The input refuses
// a stateful operator on a compacted umh.messages, which holds only the newest
// message of each UNS topic. A stateless operator reads from where it emits.
//
// The input emits from the offset its consumer group committed on. The
// messages before it were handled before the restart. A new consumer group
// emits from the end of umh.messages at the start, and commits that offset
// before it reads. The input commits an offset only once the output
// acknowledged everything emitted for the messages before it, so after a
// crash it emits those messages again: at least once. It commits when the
// output acknowledges a batch and, while the operator emits nothing, at most
// once a second.
package unsstream

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/errclass"
)

// Topic is the Kafka topic that holds the whole UNS. The Kafka key of a
// message is its UNS topic.
const Topic = "umh.messages"

// commitInterval is the shortest time between two commits while the operator
// emits nothing.
const commitInterval = time.Second

// Operator handles the messages of umh.messages, one at a time and in offset
// order. The input never calls it concurrently.
type Operator interface {
	// Handle gets the UNS topic and the payload of one message. live is false
	// for the messages before the offset the consumer group committed: the
	// input reads them only so that a stateful operator rebuilds its state,
	// and drops what Handle returns for them. A stateful operator updates its
	// state with every message, live or not.
	Handle(umhTopic string, payload []byte, live bool) Result
}

// Stateful is an Operator that keeps state. The input reads umh.messages
// from its first offset on every start, so that the operator rebuilds its
// state. Once it has read up to where umh.messages ended at the start, it
// logs Stats, a short description of the state, such as "12 changes at 2
// locations".
type Stateful interface {
	Operator
	Stats() string
}

// Result is what an Operator did with one message.
type Result struct {
	// Messages go to the output, in this order.
	Messages []Message
	// Outcome counts the message in the metric <name>_messages{outcome}, such
	// as "joined" or "late". Every Result has one.
	Outcome string
	// Warning, if set, is logged as a warning for a live message. Create it
	// with a Kind of the operator's errclass component.
	Warning error
}

// Options name an input and say how it logs.
type Options struct {
	// Name is the name the input is registered with, such as "join". The
	// input counts every message it reads in the metric <name>_messages.
	Name string
	// Classifier is the classifier of the operator's errclass component.
	Classifier *errclass.Classifier
	// Kinds are the Kinds of the errors the input logs itself, or returns to
	// Benthos, declared with DeclareKinds on the same component.
	Kinds Kinds
}

// Kinds are the Kinds of the errors an input logs itself, or returns to
// Benthos.
type Kinds struct {
	readFailed     *errclass.Kind
	commitFailed   *errclass.Kind
	topicRecreated *errclass.Kind
	topicCompacted *errclass.Kind
}

// DeclareKinds declares the Kinds of the errors an input logs itself, or
// returns to Benthos, on the errclass component of its operator. Call it once
// per component, in the package-level block that declares the component.
func DeclareKinds(c *errclass.Component) Kinds {
	return Kinds{
		readFailed:     c.UserKind("read_failed"),     // umh.messages cannot be read, e.g. Redpanda is down
		commitFailed:   c.UserKind("commit_failed"),   // the consumer group offset cannot be committed
		topicRecreated: c.UserKind("topic_recreated"), // the consumer group is past the end of umh.messages
		topicCompacted: c.UserKind("topic_compacted"), // a stateful operator cannot rebuild its state from a compacted umh.messages
	}
}

// Fields returns the config fields every input of this package has. Add them
// after the fields of the operator.
func Fields() []*service.ConfigField {
	return []*service.ConfigField{
		service.NewStringField("consumer_group").
			Description("Redpanda keeps under this name the offset up to which the input emitted. Give every flow its own.").
			Example("temperature-with-order"),
		service.NewStringField("broker_address").
			Description("The Kafka address of the UNS.").
			Default("localhost:9092").
			Advanced(),
	}
}

// NewInput returns the input that runs the operators newOperator returns.
// conf holds the fields of Fields. The input calls newOperator on every
// connect, so a stateful operator starts empty whenever the input reads
// umh.messages from the beginning.
func NewInput(conf *service.ParsedConfig, mgr *service.Resources, opts Options, newOperator func() Operator) (service.BatchInput, error) {
	group, err := conf.FieldString("consumer_group")
	if err != nil {
		return nil, err
	}
	if group == "" {
		return nil, errors.New("consumer_group: must not be empty")
	}
	broker, err := conf.FieldString("broker_address")
	if err != nil {
		return nil, err
	}
	_, stateful := newOperator().(Stateful)
	in := &input{
		name:        opts.Name,
		group:       group,
		broker:      broker,
		newOperator: newOperator,
		stateful:    stateful,
		kinds:       opts.Kinds,
		classifier:  opts.Classifier,
		log:         errclass.NewLogger(mgr, opts.Classifier),
		count:       mgr.Metrics().NewCounter(opts.Name+"_messages", "outcome"),
	}
	// The input commits an offset only once the output acknowledged
	// everything before it, so a batch the output rejects is sent again.
	return service.AutoRetryNacksBatched(in), nil
}

type input struct {
	name        string
	group       string
	broker      string
	newOperator func() Operator
	stateful    bool
	kinds       Kinds
	classifier  *errclass.Classifier
	log         *errclass.Logger
	count       *service.MetricCounter

	client  *kgo.Client
	admin   *kadm.Client
	op      Operator
	resume  map[int32]int64 // per partition, the offset of the first message to emit for
	ends    map[int32]int64 // per partition, the end offset at the start
	offsets *offsetTracker
	started time.Time
	read    int
	rebuilt bool

	commitMu    sync.Mutex // one commit at a time, so the consumer group never moves back
	committedAt time.Time  // when ReadBatch last tried to commit
}

// Connect finds the offsets to read from and to emit from, refuses a
// compacted umh.messages for a stateful operator, commits the offsets to emit
// from that the consumer group has not committed, and starts reading
// umh.messages with a new operator.
func (in *input) Connect(ctx context.Context) error {
	clientID := "benthos-umh-" + in.name
	query, err := kgo.NewClient(kgo.SeedBrokers(in.broker), kgo.ClientID(clientID))
	if err != nil {
		return fmt.Errorf("creating a Kafka client for %s: %w", in.broker, err)
	}
	admin := kadm.NewClient(query)
	offsets, err := in.offsetsAtStart(ctx, admin)
	if err == nil && in.stateful {
		err = in.checkNotCompacted(ctx, admin)
	}
	if err == nil {
		// Without this commit, a new consumer group that is killed before
		// its first commit starts at the end again, and never handles the
		// messages that arrived in between.
		err = in.commitOffsets(ctx, admin, offsets.uncommitted)
	}
	query.Close()
	if err != nil {
		return err
	}

	// A stateful operator reads from the first offset to rebuild its state,
	// a stateless one from where it emits.
	from := offsets.resume
	if in.stateful {
		from = offsets.first
	}
	partitions := make(map[int32]kgo.Offset, len(from))
	for p, o := range from {
		partitions[p] = kgo.NewOffset().At(o)
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(in.broker),
		kgo.ClientID(clientID),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{Topic: partitions}),
	)
	if err != nil {
		return fmt.Errorf("creating a Kafka client for %s: %w", in.broker, err)
	}

	in.client, in.admin = client, kadm.NewClient(client)
	in.op = in.newOperator()
	in.resume, in.ends = offsets.resume, offsets.end
	in.offsets = newOffsetTracker(offsets.resume, from)
	in.started, in.read, in.rebuilt = time.Now(), 0, !in.stateful
	if in.stateful {
		in.log.Infof("Rebuilding the %s state from %s up to offsets %v, emitting from offsets %v on", in.name, Topic, offsets.end, offsets.resume)
		in.logRebuilt()
	} else {
		in.log.Infof("Reading %s from offsets %v on", Topic, offsets.resume)
	}
	return nil
}

// startOffsets are offsets of umh.messages at the start, per partition.
type startOffsets struct {
	first       map[int32]int64 // the first message
	end         map[int32]int64 // after the last message
	resume      map[int32]int64 // the first message to emit for
	uncommitted map[int32]int64 // the resume offsets the consumer group has not committed
}

// offsetsAtStart returns the offsets of umh.messages at the start. The input
// emits from the offset its consumer group committed on, or from the end for
// a new consumer group.
func (in *input) offsetsAtStart(ctx context.Context, admin *kadm.Client) (startOffsets, error) {
	none := startOffsets{}
	firsts, err := admin.ListStartOffsets(ctx, Topic)
	if err == nil {
		err = firsts.Error()
	}
	if err != nil {
		return none, fmt.Errorf("reading the offsets of %s: %w", Topic, err)
	}
	lasts, err := admin.ListEndOffsets(ctx, Topic)
	if err == nil {
		err = lasts.Error()
	}
	if err != nil {
		return none, fmt.Errorf("reading the offsets of %s: %w", Topic, err)
	}
	committed, err := admin.FetchOffsets(ctx, in.group)
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return none, fmt.Errorf("reading the offsets of consumer group %s: %w", in.group, err)
	}

	s := startOffsets{first: map[int32]int64{}, end: map[int32]int64{}, resume: map[int32]int64{}, uncommitted: map[int32]int64{}}
	firsts.Each(func(o kadm.ListedOffset) { s.first[o.Partition] = o.Offset })
	lasts.Each(func(o kadm.ListedOffset) {
		p := o.Partition
		s.end[p], s.resume[p] = o.Offset, o.Offset
		c, ok := committed.Lookup(Topic, p)
		switch {
		case !ok || c.Err != nil || c.At < 0:
			// A new consumer group emits for the messages that arrive from now on.
			s.uncommitted[p] = o.Offset
		case c.At > o.Offset:
			in.log.Warn(in.kinds.topicRecreated.Errorf("consumer group %s is at offset %d of partition %d, past its end %d: %s was recreated, so the input emits for the messages that arrive from now on",
				in.group, c.At, p, o.Offset, Topic))
			s.uncommitted[p] = o.Offset
		default:
			s.resume[p] = c.At
		}
	})
	return s, nil
}

// checkNotCompacted refuses a umh.messages whose cleanup.policy compacts it.
// Compaction keeps only the newest message of each UNS topic, so a stateful
// operator would rebuild its state from another history than the one it
// handled live.
func (in *input) checkNotCompacted(ctx context.Context, admin *kadm.Client) error {
	configs, err := admin.DescribeTopicConfigs(ctx, Topic)
	if err != nil {
		return fmt.Errorf("reading the config of %s: %w", Topic, err)
	}
	topic, err := configs.On(Topic, nil)
	if err == nil {
		err = topic.Err
	}
	if err != nil {
		return fmt.Errorf("reading the config of %s: %w", Topic, err)
	}
	for _, c := range topic.Configs {
		policy := c.MaybeValue()
		if c.Key != "cleanup.policy" || !strings.Contains(policy, "compact") {
			continue
		}
		// umh-core sets the policy of the topics without their own. The uns
		// output creates umh.messages with its own policy, which that
		// setting does not change.
		fix := "Set defaultTopicCleanupPolicy: delete under internal.redpanda.redpandaServiceConfig.topic in the config.yaml of umh-core"
		if c.Source == kmsg.ConfigSourceDynamicTopicConfig {
			fix = "The topic has this policy of its own: in the umh-core container, run rpk topic alter-config " + Topic + " --set cleanup.policy=delete"
		}
		return in.classifier.EnrichForLog(in.kinds.topicCompacted.Errorf(
			"%s has cleanup.policy %s: Redpanda keeps only the newest message of each UNS topic, so the %s input cannot rebuild its state from it. %s",
			Topic, policy, in.name, fix))
	}
	return nil
}

// ReadBatch reads umh.messages in order and returns what the operator emits
// for one fetch. While a stateful operator rebuilds its state, a fetch emits
// nothing, and ReadBatch reads on.
func (in *input) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	for {
		fetches := in.poll(ctx)
		if fetches.IsClientClosed() {
			return nil, nil, service.ErrNotConnected
		}
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		fetches.EachError(func(t string, p int32, err error) {
			in.log.Error(in.kinds.readFailed.Errorf("reading partition %d of %s: %w", p, t, err))
		})

		var batch service.MessageBatch
		var handled []*emitted
		fetches.EachRecord(func(r *kgo.Record) {
			live := r.Offset >= in.resume[r.Partition]
			res := in.op.Handle(string(r.Key), r.Value, live)
			in.count.Incr(1, res.Outcome)
			if live && res.Warning != nil {
				in.log.Warn(res.Warning)
			}
			if live && len(res.Messages) > 0 {
				for _, msg := range res.Messages {
					m := service.NewMessage(msg.Payload)
					m.MetaSetMut("umh_topic", msg.Topic)
					batch = append(batch, m)
				}
				handled = append(handled, in.offsets.emit(r.Partition, r.Offset))
			}
			in.offsets.read(r.Partition, r.Offset)
			in.read++
		})
		in.logRebuilt()

		if len(batch) > 0 {
			return batch, in.ack(handled), nil
		}
		// No acknowledgement commits the messages of a fetch that emitted
		// nothing. Without this commit, an operator that rarely emits would
		// rarely commit, and its consumer group would show a lag it does not
		// have.
		if time.Since(in.committedAt) >= commitInterval {
			in.commit(ctx)
			in.committedAt = time.Now()
		}
	}
}

// poll returns the next fetch of umh.messages. While offsets wait for their
// commit, it returns no fetch once the commit is due, so that ReadBatch
// commits them even if no message arrives.
func (in *input) poll(ctx context.Context) kgo.Fetches {
	if len(in.offsets.toCommit()) == 0 {
		return in.client.PollFetches(ctx)
	}
	due, cancel := context.WithDeadline(ctx, in.committedAt.Add(commitInterval))
	defer cancel()
	fetches := in.client.PollFetches(due)
	// A poll that ends at the deadline takes no message from the client, so
	// returning no fetch loses none.
	if ctx.Err() == nil && errors.Is(fetches.Err0(), context.DeadlineExceeded) {
		return nil
	}
	return fetches
}

// ack returns the function that the output calls once it wrote the batch.
func (in *input) ack(handled []*emitted) service.AckFunc {
	return func(ctx context.Context, err error) error {
		if err != nil {
			return err
		}
		in.offsets.ack(handled)
		in.commit(ctx)
		return nil
	}
}

// commit commits the offsets up to the first message whose output the
// output has not acknowledged yet.
func (in *input) commit(ctx context.Context) {
	in.commitMu.Lock()
	defer in.commitMu.Unlock()
	offsets := in.offsets.toCommit()
	if err := in.commitOffsets(ctx, in.admin, offsets); err != nil {
		in.log.Warn(err)
		return
	}
	in.offsets.markCommitted(offsets)
}

// commitOffsets commits offsets of umh.messages, by partition, for the
// consumer group.
func (in *input) commitOffsets(ctx context.Context, admin *kadm.Client, offsets map[int32]int64) error {
	if len(offsets) == 0 {
		return nil
	}
	commit := kadm.Offsets{Topic: {}}
	for p, at := range offsets {
		commit[Topic][p] = kadm.Offset{Topic: Topic, Partition: p, At: at, LeaderEpoch: -1}
	}
	if err := admin.CommitAllOffsets(ctx, in.group, commit); err != nil {
		return in.kinds.commitFailed.Errorf("committing offsets %v of consumer group %s: %w", offsets, in.group, err)
	}
	return nil
}

// logRebuilt logs once, when a stateful operator has read umh.messages up to
// where it ended at the start.
func (in *input) logRebuilt() {
	if in.rebuilt || !in.offsets.reached(in.ends) {
		return
	}
	in.rebuilt = true
	stats := ""
	if s, ok := in.op.(Stateful); ok {
		stats = s.Stats()
	}
	in.log.Infof("Rebuilt the %s state from %d messages in %v: %s",
		in.name, in.read, time.Since(in.started).Round(time.Millisecond), stats)
}

// Close commits what the output acknowledged and closes the Kafka client.
func (in *input) Close(ctx context.Context) error {
	if in.client == nil {
		return nil
	}
	in.commit(ctx)
	in.client.Close()
	return nil
}

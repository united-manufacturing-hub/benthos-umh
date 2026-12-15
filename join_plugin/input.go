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

package join_plugin

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/errclass"
)

// unsKafkaTopic holds the whole UNS. The Kafka key of a message is its UNS
// topic.
const unsKafkaTopic = "umh.messages"

func init() {
	err := service.RegisterBatchInput("join", configSpec(),
		func(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
			in, err := newJoinInput(conf, mgr)
			if err != nil {
				return nil, err
			}
			// A batch the output rejects is sent again. The input commits
			// an offset only once the output acknowledged everything before it.
			return service.AutoRetryNacksBatched(in), nil
		})
	if err != nil {
		panic(err)
	}
}

func configSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Beta().
		Categories("Services").
		Summary("Adds to every message of one UNS tag the value that other tags had at its timestamp_ms, at the same location.").
		Description(`
The join reads umh.messages. For every location path, it keeps the history of the tags in `+"`with`"+`.
For every message of the tag in `+"`events`"+`, it emits one message to the tag in `+"`output`"+` at the same
location: the event's payload, plus for each field in `+"`with`"+` the value that was valid at the event's
timestamp_ms, and `+"`<field>_timestamp_ms`"+`, the timestamp of that value. A field is null while its tag
has no value at that time. Send the messages to the `+"`uns`"+` output.

The join keeps no state of its own. On every start, it reads umh.messages from the beginning and rebuilds
the history, so the retention of the UNS decides how far back it knows the values. It emits the events from
the offset its consumer group committed on. A new consumer group emits the events that arrive after the start.`).
		Fields(
			service.NewStringField("consumer_group").
				Description("Redpanda keeps the offset up to which the join emitted its events under this name. Give every join its own.").
				Example("temperature-with-order"),
			service.NewStringField("events").
				Description("The tag path of the events, the part of the UNS topic after the location path. Each of its messages produces one joined message.").
				Example("_raw.temperature"),
			service.NewStringMapField("with").
				Description("The tags whose value is added to each event, by output field. The join takes the value valid at the event's timestamp_ms, at the event's location.").
				Example(map[string]any{"order_number": "_raw.order_number"}),
			service.NewStringField("output").
				Description("The tag path of the joined messages, at the event's location. The joined payload is relational, so give it its own data contract.").
				Example("_with_order.temperature"),
			service.NewStringField("broker_address").
				Description("The Kafka address of the UNS.").
				Default("localhost:9092").
				Advanced(),
		)
}

type joinInput struct {
	cfg    JoinConfig
	group  string
	broker string
	log    *errclass.Logger
	count  *service.MetricCounter

	client  *kgo.Client
	admin   *kadm.Client
	joiner  *Joiner
	resume  map[int32]int64 // per partition, the offset of the first event to emit
	ends    map[int32]int64 // per partition, the end offset at the start
	offsets *offsetTracker

	started time.Time
	read    int
	rebuilt bool

	commitMu sync.Mutex // one commit at a time, so the consumer group never moves back
}

func newJoinInput(conf *service.ParsedConfig, mgr *service.Resources) (*joinInput, error) {
	in := &joinInput{log: errclass.NewLogger(mgr, classifier), count: mgr.Metrics().NewCounter("join_messages", "outcome")}
	var err error
	if in.group, err = conf.FieldString("consumer_group"); err != nil {
		return nil, err
	}
	if in.group == "" {
		return nil, errors.New("consumer_group: must not be empty")
	}
	if in.cfg.Events, err = conf.FieldString("events"); err != nil {
		return nil, err
	}
	if in.cfg.With, err = conf.FieldStringMap("with"); err != nil {
		return nil, err
	}
	if in.cfg.Output, err = conf.FieldString("output"); err != nil {
		return nil, err
	}
	if in.broker, err = conf.FieldString("broker_address"); err != nil {
		return nil, err
	}
	if err := in.cfg.validate(); err != nil {
		return nil, err
	}
	return in, nil
}

// Connect starts reading umh.messages from the beginning with an empty
// state, and finds the offsets from which the join emits.
func (in *joinInput) Connect(ctx context.Context) error {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(in.broker),
		kgo.ClientID("benthos-umh-join"),
		kgo.ConsumeTopics(unsKafkaTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return fmt.Errorf("creating a Kafka client for %s: %w", in.broker, err)
	}
	admin := kadm.NewClient(client)
	offsets, err := in.offsetsAtStart(ctx, admin)
	if err != nil {
		client.Close()
		return err
	}

	in.client, in.admin = client, admin
	in.joiner = NewJoiner(in.cfg)
	in.resume, in.ends = offsets.resume, offsets.end
	in.offsets = newOffsetTracker(offsets.resume, offsets.first)
	in.started, in.read, in.rebuilt = time.Now(), 0, false
	in.log.Infof("Rebuilding the join state from %s up to offsets %v, emitting the events from offsets %v on", unsKafkaTopic, offsets.end, offsets.resume)
	in.logRebuilt()
	return nil
}

// startOffsets are offsets of umh.messages at the start, per partition.
type startOffsets struct {
	first  map[int32]int64 // the first message
	end    map[int32]int64 // after the last message
	resume map[int32]int64 // the first event to emit
}

// offsetsAtStart returns the offsets of umh.messages at the start. The join
// emits the events from the offset its consumer group committed on, or from
// the end for a new consumer group.
func (in *joinInput) offsetsAtStart(ctx context.Context, admin *kadm.Client) (startOffsets, error) {
	none := startOffsets{}
	firsts, err := admin.ListStartOffsets(ctx, unsKafkaTopic)
	if err == nil {
		err = firsts.Error()
	}
	if err != nil {
		return none, fmt.Errorf("reading the offsets of %s: %w", unsKafkaTopic, err)
	}
	lasts, err := admin.ListEndOffsets(ctx, unsKafkaTopic)
	if err == nil {
		err = lasts.Error()
	}
	if err != nil {
		return none, fmt.Errorf("reading the offsets of %s: %w", unsKafkaTopic, err)
	}
	committed, err := admin.FetchOffsets(ctx, in.group)
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return none, fmt.Errorf("reading the offsets of consumer group %s: %w", in.group, err)
	}

	s := startOffsets{first: map[int32]int64{}, end: map[int32]int64{}, resume: map[int32]int64{}}
	firsts.Each(func(o kadm.ListedOffset) { s.first[o.Partition] = o.Offset })
	lasts.Each(func(o kadm.ListedOffset) {
		p := o.Partition
		s.end[p], s.resume[p] = o.Offset, o.Offset
		c, ok := committed.Lookup(unsKafkaTopic, p)
		switch {
		case !ok || c.Err != nil || c.At < 0:
			// A new consumer group emits the events that arrive from now on.
		case c.At > o.Offset:
			in.log.Warn(kindTopicRecreated.Errorf("consumer group %s is at offset %d of partition %d, past its end %d: %s was recreated, so the join emits the events that arrive from now on",
				in.group, c.At, p, o.Offset, unsKafkaTopic))
		default:
			s.resume[p] = c.At
		}
	})
	return s, nil
}

// ReadBatch reads umh.messages in order and returns the joined events of
// one fetch. While it rebuilds the state, a fetch has no joined events, and
// ReadBatch reads on.
func (in *joinInput) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	for {
		fetches := in.client.PollFetches(ctx)
		if fetches.IsClientClosed() {
			return nil, nil, service.ErrNotConnected
		}
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		fetches.EachError(func(t string, p int32, err error) {
			in.log.Error(kindReadFailed.Errorf("reading partition %d of %s: %w", p, t, err))
		})

		var batch service.MessageBatch
		var events []*emitted
		fetches.EachRecord(func(r *kgo.Record) {
			live := r.Offset >= in.resume[r.Partition]
			msg, outcome := in.joiner.Handle(string(r.Key), r.Value, live)
			in.count.Incr(1, string(outcome))
			if outcome == ChangedLate && live {
				in.log.Warn(kindLateChange.Errorf("a change on %s reached the UNS after events it applies to, and those events kept the value before it", r.Key))
			}
			if msg != nil {
				m := service.NewMessage(msg.Payload)
				m.MetaSetMut("umh_topic", msg.Topic)
				batch = append(batch, m)
				events = append(events, in.offsets.emit(r.Partition, r.Offset))
			}
			in.offsets.read(r.Partition, r.Offset)
			in.read++
		})
		in.logRebuilt()

		if len(batch) > 0 {
			return batch, in.ack(events), nil
		}
	}
}

// ack returns the function that the output calls once it wrote the batch.
func (in *joinInput) ack(events []*emitted) service.AckFunc {
	return func(ctx context.Context, err error) error {
		if err != nil {
			return err
		}
		in.offsets.ack(events)
		in.commit(ctx)
		return nil
	}
}

// commit commits the offsets up to the first event that the output has not
// acknowledged yet.
func (in *joinInput) commit(ctx context.Context) {
	in.commitMu.Lock()
	defer in.commitMu.Unlock()
	offsets := in.offsets.toCommit()
	if len(offsets) == 0 {
		return
	}
	commit := kadm.Offsets{unsKafkaTopic: {}}
	for p, at := range offsets {
		commit[unsKafkaTopic][p] = kadm.Offset{Topic: unsKafkaTopic, Partition: p, At: at, LeaderEpoch: -1}
	}
	if err := in.admin.CommitAllOffsets(ctx, in.group, commit); err != nil {
		in.log.Warn(kindCommitFailed.Errorf("committing offsets %v of consumer group %s: %w", offsets, in.group, err))
		return
	}
	in.offsets.markCommitted(offsets)
}

// logRebuilt logs once, when the join has read umh.messages up to where it
// ended at the start.
func (in *joinInput) logRebuilt() {
	if in.rebuilt || !in.offsets.reached(in.ends) {
		return
	}
	in.rebuilt = true
	locations, changes := in.joiner.Stats()
	in.log.Infof("Rebuilt the join state from %d messages in %v: %d changes of the joined tags at %d locations",
		in.read, time.Since(in.started).Round(time.Millisecond), changes, locations)
}

// Close commits what the output acknowledged and closes the Kafka client.
func (in *joinInput) Close(ctx context.Context) error {
	if in.client == nil {
		return nil
	}
	in.commit(ctx)
	in.client.Close()
	return nil
}

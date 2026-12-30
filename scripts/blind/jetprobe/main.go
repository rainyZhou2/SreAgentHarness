package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		if len(os.Args) == 4 && os.Args[3] == "recover" && quorumPending(err) {
			os.Exit(75)
		}
		os.Exit(1)
	}
}

func quorumPending(err error) bool {
	var api *jetstream.APIError
	if errors.As(err, &api) {
		return api.Code == 503 && api.ErrorCode == 10008 || api.Code == 409 && api.ErrorCode == 10158
	}
	return errors.Is(err, jetstream.ErrNoStreamResponse) || errors.Is(err, nats.ErrNoResponders)
}

func run(args []string) error {
	if len(args) != 3 || !regexp.MustCompile(`^ha-[a-f0-9]{6}-[a-f0-9]{8}$`).MatchString(args[0]) {
		return errors.New("expected private lab identity, port and phase")
	}
	port, err := strconv.ParseUint(args[1], 10, 16)
	if err != nil || port < 1024 {
		return errors.New("invalid loopback port")
	}
	nc, err := nats.Connect(fmt.Sprintf("nats://127.0.0.1:%d", port), nats.DontRandomize(), nats.NoReconnect(), nats.Timeout(3*time.Second))
	if err != nil {
		return err
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	name := "PROBE_" + args[0]
	subject := name + ".probe"
	publish := func(value string) (*jetstream.PubAck, error) {
		return js.Publish(ctx, subject, []byte(value), jetstream.WithMsgID(name+value))
	}
	switch args[2] {
	case "baseline":
		if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: name, Subjects: []string{subject}, Replicas: 3, Storage: jetstream.FileStorage, MaxMsgs: 10, Duplicates: 5 * time.Minute}); err != nil {
			return err
		}
		ack, err := publish("before")
		if err != nil {
			return err
		}
		if ack.Sequence != 1 || ack.Duplicate {
			return errors.New("expected first commit")
		}
		fmt.Println("confirmed")
	case "partition":
		_, err := publish("uncertain")
		if err == nil {
			return errors.New("unexpected quorum acknowledgement")
		}
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, jetstream.ErrNoStreamResponse) && !errors.Is(err, nats.ErrNoResponders) && !errors.Is(err, nats.ErrTimeout) {
			return err
		}
		if err := nc.FlushTimeout(2 * time.Second); err != nil {
			return err
		}
		fmt.Println("unconfirmed")
	case "recover":
		stream, err := js.Stream(ctx, name)
		if err != nil {
			return err
		}
		for i, data := range []string{"uncertain", "after", "after"} {
			ack, err := publish(data)
			if err != nil {
				return err
			}
			if ack.Stream != name || ack.Sequence != uint64(min(i+2, 3)) || i == 2 && !ack.Duplicate {
				return errors.New("unexpected recovery acknowledgement")
			}
		}
		info, err := stream.Info(ctx)
		if err != nil {
			return err
		}
		if info.State.Msgs != 3 || info.Config.Replicas != 3 {
			return errors.New("unexpected probe cardinality")
		}
		for i, value := range []string{"before", "uncertain", "after"} {
			msg, err := stream.GetMsg(ctx, uint64(i+1))
			if err != nil {
				return err
			}
			if string(msg.Data) != value || msg.Header.Get(nats.MsgIdHdr) != name+value {
				return errors.New("message identity or content changed")
			}
		}
		fmt.Println("three_unique")
	default:
		return errors.New("unknown phase")
	}
	return nil
}

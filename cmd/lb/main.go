package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/ahmed0427/logbroker/client"
	"google.golang.org/grpc/status"
)

const usage = `lb is a command-line client for LogBroker.

usage: lb [-addr host:port] <command> [args] [flags]

commands:
  topic create <name> [-p n]   create a topic with n partitions (default 1)
  topic list                   list topics and their partitions
  produce <topic> [flags]      produce one record per line of stdin
  consume <topic> [flags]      print records
  offsets <topic> [-p n]       print the earliest and latest offset

-addr defaults to $LB_ADDR, then localhost:50051.
Run 'lb <command> -h' for a command's flags.
`

func main() {
	addr := flag.String("addr", envOr("LB_ADDR", "localhost:50051"), "broker address")
	flag.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	flag.Parse()

	if flag.NArg() == 0 {
		flag.Usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	c, err := client.New(*addr)
	if err != nil {
		fail(err)
	}
	defer c.Close()

	args := flag.Args()[1:]
	switch flag.Arg(0) {
	case "topic":
		err = topicCmd(ctx, c, args)
	case "produce":
		err = produceCmd(ctx, c, args)
	case "consume":
		err = consumeCmd(ctx, c, args)
	case "offsets":
		err = offsetsCmd(ctx, c, args)
	default:
		fmt.Fprintf(os.Stderr, "lb: unknown command %q\n\n", flag.Arg(0))
		flag.Usage()
		os.Exit(2)
	}

	if err != nil && ctx.Err() == nil {
		fail(err)
	}
}

func topicCmd(ctx context.Context, c *client.Client, args []string) error {
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}

	switch args[0] {
	case "create":
		fs := newFlags("topic create", "<name>")
		partitions := fs.Uint("p", 1, "number of partitions")
		name := parse(fs, args[1:], 1)[0]
		return c.CreateTopic(ctx, name, uint32(*partitions))

	case "list":
		parse(newFlags("topic list", ""), args[1:], 0)
		topics, err := c.ListTopics(ctx)
		if err != nil {
			return err
		}
		slices.SortFunc(topics, func(a, b client.Topic) int { return strings.Compare(a.Name, b.Name) })

		w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "TOPIC\tPARTITIONS")
		for _, t := range topics {
			ids := make([]string, len(t.Partitions))
			for i, p := range t.Partitions {
				ids[i] = strconv.FormatUint(uint64(p), 10)
			}
			fmt.Fprintf(w, "%s\t%s\n", t.Name, strings.Join(ids, ","))
		}
		return w.Flush()
	}

	return fmt.Errorf("unknown topic command %q", args[0])
}

func produceCmd(ctx context.Context, c *client.Client, args []string) error {
	fs := newFlags("produce", "<topic>")
	partition := fs.Uint("p", 0, "partition")
	key := fs.String("k", "", "key for every record")
	acksFlag := fs.String("acks", "none", "none: reply before fsync, leader: fsync first")
	topic := parse(fs, args, 1)[0]

	var acks client.Acks
	switch *acksFlag {
	case "none":
		acks = client.AcksNone
	case "leader":
		acks = client.AcksLeader
	default:
		return fmt.Errorf("-acks must be none or leader, got %q", *acksFlag)
	}

	var keyBytes []byte
	if *key != "" {
		keyBytes = []byte(*key)
	}

	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 64*1024), 16<<20)
	for sc.Scan() {
		rec := client.Record{Key: keyBytes, Value: []byte(sc.Text())}
		offsets, err := c.Produce(ctx, topic, uint32(*partition), acks, rec)
		if err != nil {
			return err
		}
		fmt.Println(offsets[0])
	}
	return sc.Err()
}

func consumeCmd(ctx context.Context, c *client.Client, args []string) error {
	fs := newFlags("consume", "<topic>")
	partition := fs.Uint("p", 0, "partition")
	offsetFlag := fs.String("o", "start", "start, end, an offset, or -n for the last n records")
	limit := fs.Uint("n", 0, "stop after n records (0 = no limit)")
	follow := fs.Bool("f", false, "keep waiting for new records")
	format := fs.String("format", "%v", "output per record: %o offset, %k key, %v value, %t time, %p partition")
	topic := parse(fs, args, 1)[0]

	p := uint32(*partition)
	offset, err := resolveOffset(ctx, c, topic, p, *offsetFlag)
	if err != nil {
		return err
	}

	opts := client.ConsumeOptions{Offset: offset, Limit: uint32(*limit), Follow: *follow}
	for rec, err := range c.Consume(ctx, topic, p, opts) {
		if err != nil {
			return err
		}
		fmt.Println(render(*format, rec, p))
	}
	return nil
}

func offsetsCmd(ctx context.Context, c *client.Client, args []string) error {
	fs := newFlags("offsets", "<topic>")
	partition := fs.Uint("p", 0, "partition")
	topic := parse(fs, args, 1)[0]

	earliest, latest, err := c.Offsets(ctx, topic, uint32(*partition))
	if err != nil {
		return err
	}
	fmt.Printf("earliest %d\nlatest   %d\n", earliest, latest)
	return nil
}

func resolveOffset(ctx context.Context, c *client.Client, topic string,
	partition uint32, spec string) (uint64, error) {

	if n, err := strconv.ParseUint(spec, 10, 64); err == nil {
		return n, nil
	}

	earliest, latest, err := c.Offsets(ctx, topic, partition)
	if err != nil {
		return 0, err
	}

	switch {
	case spec == "start":
		return earliest, nil
	case spec == "end":
		return latest, nil
	case strings.HasPrefix(spec, "-"):
		n, err := strconv.ParseUint(spec[1:], 10, 64)
		if err != nil {
			break
		}
		if n >= latest-earliest {
			return earliest, nil
		}
		return latest - n, nil
	}
	return 0, fmt.Errorf("-o must be start, end, an offset, or -n, got %q", spec)
}

func render(format string, rec client.Record, partition uint32) string {
	var b strings.Builder
	for i := 0; i < len(format); i++ {
		if format[i] != '%' || i+1 == len(format) {
			b.WriteByte(format[i])
			continue
		}
		i++
		switch format[i] {
		case 'o':
			b.WriteString(strconv.FormatUint(rec.Offset, 10))
		case 'k':
			b.Write(rec.Key)
		case 'v':
			b.Write(rec.Value)
		case 't':
			b.WriteString(rec.Time.Local().Format(time.RFC3339Nano))
		case 'p':
			b.WriteString(strconv.FormatUint(uint64(partition), 10))
		case '%':
			b.WriteByte('%')
		default:
			b.WriteByte('%')
			b.WriteByte(format[i])
		}
	}
	return b.String()
}

func newFlags(name, positional string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, "usage: lb %s %s [flags]\n", name, positional)
		fs.PrintDefaults()
	}
	return fs
}

// parse allows flags before and after positional arguments; the stdlib flag
// package alone stops at the first positional.
func parse(fs *flag.FlagSet, args []string, want int) []string {
	var positional []string
	for {
		fs.Parse(args)
		args = fs.Args()
		if len(args) == 0 {
			break
		}
		positional = append(positional, args[0])
		args = args[1:]
	}

	if len(positional) != want {
		fs.Usage()
		os.Exit(2)
	}
	return positional
}

func fail(err error) {
	if s, ok := status.FromError(err); ok {
		fmt.Fprintf(os.Stderr, "lb: %s: %s\n", s.Code(), s.Message())
	} else {
		fmt.Fprintf(os.Stderr, "lb: %v\n", err)
	}
	os.Exit(1)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

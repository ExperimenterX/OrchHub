// dlqctl inspects and replays the dead letters of one service (its own schema, its own database role).
//
//	dlqctl -service ai list [-status new] [-limit 50]
//	dlqctl -service ai replay <id> [-force]      # re-publish to the original topic, addressed to the original consumer group only
//	dlqctl -service ai discard <id> -reason "..." # mark as intentionally dropped (audited)
//
// Connection: <SERVICE>_DATABASE_URL (e.g. AI_DATABASE_URL) or DATABASE_URL; KAFKA_BROKERS for replay (default localhost:19092).
// Nothing is printed that could contain secrets; payloads are never shown.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"orchhub/internal/platform/kafkax"
	"orchhub/internal/platform/messaging"
	"orchhub/internal/platform/pg"
)

var schemas = map[string]string{"gateway": "identity", "orchestration": "orchestration", "email": "integrations", "ai": "ai", "application": "applications"}

func main() {
	fs := flag.NewFlagSet("dlqctl", flag.ExitOnError)
	service := fs.String("service", "", "gateway|orchestration|email|ai|application")
	status := fs.String("status", "", "list filter: new|replayed|discarded")
	consumer := fs.String("consumer", "", "list filter: consumer group")
	limit := fs.Int("limit", 50, "list limit")
	force := fs.Bool("force", false, "replay a letter that was already replayed")
	actor := fs.String("actor", os.Getenv("USER"), "who is acting (audit)")
	reason := fs.String("reason", "", "discard reason (audit)")
	if len(os.Args) < 2 {
		fs.Usage()
		os.Exit(2)
	}
	// subcommand first, flags after
	cmd := os.Args[1]
	args := os.Args[2:]
	var id int64
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		n, err := strconv.ParseInt(args[0], 10, 64)
		if err != nil {
			die("bad id %q", args[0])
		}
		id, args = n, args[1:]
	}
	fs.Parse(args)
	schema, ok := schemas[*service]
	if !ok {
		die("-service must be one of gateway|orchestration|email|ai|application")
	}
	url := os.Getenv(strings.ToUpper(*service) + "_DATABASE_URL")
	if url == "" {
		url = os.Getenv("DATABASE_URL")
	}
	if url == "" {
		die("set %s_DATABASE_URL or DATABASE_URL", strings.ToUpper(*service))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	pool, err := pg.Connect(ctx, url, schema)
	if err != nil {
		die("connect: %v", err)
	}
	defer pool.Close()
	r := &messaging.Replayer{Pool: pool}
	switch cmd {
	case "list":
		ls, err := r.List(ctx, *status, *consumer, *limit)
		if err != nil {
			die("%v", err)
		}
		fmt.Printf("%-6s %-12s %-10s %-26s %-11s %-4s %-9s %-8s %s\n", "ID", "CONSUMER", "KIND", "TYPE", "SOURCE", "TRY", "STATUS", "SETTLED", "ERROR")
		for _, l := range ls {
			e := l.Error
			if len(e) > 80 {
				e = e[:80] + "..."
			}
			fmt.Printf("%-6d %-12s %-10s %-26s %-11s %-4d %-9s %-8v %s\n", l.ID, l.Consumer, l.Kind, l.Type, fmt.Sprintf("%d/%d", l.Partition, l.Offset), l.Attempts, l.Status, l.Settled, e)
		}
	case "replay":
		if id == 0 {
			die("replay needs a dead letter id")
		}
		brokers := strings.Split(envOr("KAFKA_BROKERS", "localhost:19092"), ",")
		p, err := kafkax.NewProducer(brokers)
		if err != nil {
			die("kafka: %v", err)
		}
		defer p.Close()
		r.Producer = p
		rid, err := r.Replay(ctx, id, *actor, *force)
		if err != nil {
			die("%v", err)
		}
		fmt.Printf("replayed dead letter %d (replay id %s)\n", id, rid)
	case "discard":
		if id == 0 {
			die("discard needs a dead letter id")
		}
		if err := r.Discard(ctx, id, *actor, *reason); err != nil {
			die("%v", err)
		}
		fmt.Printf("discarded dead letter %d\n", id)
	default:
		die("unknown command %q (list|replay|discard)", cmd)
	}
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func die(f string, a ...any) { fmt.Fprintf(os.Stderr, "dlqctl: "+f+"\n", a...); os.Exit(1) }

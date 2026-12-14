package main

import (
	"context"
	"encoding/json"
	"flag"
	"github.com/AasheeshLikePanner/ci-runner-scheduling/nomadwatch"
	"log"
	"os"
	"os/signal"
	"time"
)

func main() {
	addr := flag.String("address", "http://127.0.0.1:4646", "Nomad HTTP API address")
	ns := flag.String("namespace", "default", "allocation namespace")
	region := flag.String("region", "", "Nomad region")
	flag.Parse()
	c, err := nomadwatch.New(nomadwatch.Config{Address: *addr, Namespace: *ns, Region: *region, Token: os.Getenv("NOMAD_TOKEN"), Poll: 30 * time.Second, MinRefresh: time.Second, Reconnect: time.Second, StreamLifetime: 5 * time.Minute})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	_ = c.Run(ctx, func(ctx context.Context) error {
		inv, err := c.Inventory(ctx)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(inv)
	}, func(err error) { log.Print(err) })
}

package main

import (
	"context"
	"log/slog"

	"go.opentelemetry.io/otel"
	"golang.org/x/sync/errgroup"
	"maragu.dev/errors"
	"maragu.dev/glue/app"

	"app/http"
	"app/s4ql"
	"app/service"
)

func main() {
	app.Start(start)
}

func start(ctx context.Context, log *slog.Logger, eg app.Goer) error {
	c, err := loadConfig()
	if err != nil {
		return err
	}

	sender, err := service.NewLettermint(service.NewLettermintOptions{
		From: c.senderEmailAddress,
		Key:  c.lettermintKey,
		To:   c.recipientEmailAddress,
	})
	if err != nil {
		return errors.Wrap(err, "error creating lettermint sender")
	}

	db := s4ql.NewDatabase(s4ql.NewDatabaseOptions{
		Bucket:          c.bucket,
		Prefix:          c.prefix,
		Endpoint:        c.endpoint,
		Region:          c.region,
		AccessKeyID:     c.accessKeyID,
		SecretAccessKey: c.secretAccessKey,
		PathStyle:       c.pathStyle,
		CacheDir:        c.cacheDir,
		Log:             log.With("component", "s4ql"),
		TracerProvider:  otel.GetTracerProvider(),
	})
	if err := db.Connect(ctx); err != nil {
		return err
	}

	monitor := service.NewMonitor(service.NewMonitorOptions{
		DB:                db,
		DeadMansSwitchURL: c.deadMansSwitchURL,
		Log:               log.With("component", "service.Monitor"),
		Sender:            sender,
	})

	server := http.NewServer(http.NewServerOptions{
		Address: c.serverAddress,
		Log:     log.With("component", "http.Server"),
		Monitor: monitor,
	})

	eg.Go(func() error {
		// The server and the monitor stop together, if either fails, and the database is closed after both
		// have, so nothing uses it after that. Closing releases the lease, so the next instance serves
		// without waiting for it to run out.
		g, ctx := errgroup.WithContext(ctx)
		g.Go(func() error {
			return server.Start(ctx)
		})
		g.Go(func() error {
			return monitor.Start(ctx)
		})
		err := g.Wait()
		return errors.Join(err, db.Close())
	})

	return nil
}

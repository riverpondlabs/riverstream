package main

import (
	"context"
	"flag"
	"io"
	"log/slog"
	"os"

	"github.com/riverpondlabs/riverstream"
	"github.com/riverpondlabs/riverstream/config"
)

// serveRun runs a broker until it is stopped, by a signal or otherwise: the
// configuration comes from a file, the environment and the command line,
// and what came from where is logged at start.
func serveRun(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	var flags config.Flags
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&flags.Config, "config", "", "the configuration file; RIVERSTREAM_CONFIG, or riverstream.yaml when it is there")
	fs.StringVar(&flags.Storage, "storage", "", "the storage URL; RIVERSTREAM_STORAGE, or "+config.DefaultFile().Storage.URL)
	fs.StringVar(&flags.Addr, "addr", "", "where the Kafka listener binds, when the file names none; RIVERSTREAM_ADDR")
	fs.StringVar(&flags.AdminAddr, "admin-addr", "", "where the operations endpoint binds; RIVERSTREAM_ADMIN_ADDR")
	fs.StringVar(&flags.AdminToken, "admin-token", "", "the token the operations endpoint requires; RIVERSTREAM_ADMIN_TOKEN")
	fs.StringVar(&flags.ClusterID, "cluster-id", "", "the cluster's id; RIVERSTREAM_CLUSTER_ID, or the storage's own")
	fs.StringVar(&flags.LogLevel, "log-level", "", "debug, info, warn or error; RIVERSTREAM_LOG_LEVEL, or info")
	positional, err := parse(fs, args)
	if err != nil {
		return usageErrorf("serve: %v", err)
	}
	if len(positional) != 0 {
		return usageErrorf("serve takes no argument")
	}
	loaded, err := config.Load(flags, os.LookupEnv)
	if err != nil {
		return err
	}
	cfg, err := loaded.Broker()
	if err != nil {
		return err
	}
	// The broker logs where this command was given to log.
	level, err := loaded.Level()
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: level}))
	cfg.Logger = logger
	b, err := riverstream.New(cfg)
	if err != nil {
		return err
	}
	logger.Info("riverstream is serving",
		"version", riverstream.VersionString(),
		"storage", cfg.Storage.URL,
		"cluster", b.ClusterID(),
		"config", loaded.Source,
		"overridden", loaded.Overridden,
	)
	for _, l := range cfg.Listeners {
		addr, _ := b.Addr(l.Name)
		logger.Info("listener", "name", l.Name, "protocol", l.Protocol, "addr", addr, "tls", l.TLS != nil, "auth", l.Auth != nil)
	}
	if addr := b.AdminAddr(); addr != "" {
		logger.Info("operations endpoint", "addr", addr)
	}
	if err := b.Run(ctx); err != nil {
		_ = b.Close()
		return err
	}
	logger.Info("riverstream stopped")
	return b.Close()
}

package main

import (
	"context"
	"errors"

	"github.com/mashiro/urdr/cluster"
	ucli "github.com/urfave/cli/v3"
)

func configFlag() ucli.Flag {
	return &ucli.StringFlag{Name: "config", Usage: "cluster YAML with environment references for credentials", Value: "urdr.yaml", Sources: ucli.EnvVars("URDR_CONFIG")}
}

func (c *cli) serverCommand() *ucli.Command {
	return &ucli.Command{Name: "server", Usage: "serve a storage cluster", Flags: []ucli.Flag{configFlag()}, Action: func(_ context.Context, cmd *ucli.Command) error {
		op, err := cluster.Open(c.ctx, cmd.String("config"), true)
		if err != nil {
			return err
		}
		defer op.Close()
		return op.Serve(c.ctx)
	}}
}

func (c *cli) clusterCommand() *ucli.Command {
	action := func(ctx context.Context, cmd *ucli.Command) error {
		op, err := cluster.Open(ctx, cmd.String("config"), false)
		if err != nil {
			return err
		}
		defer op.Close()
		switch cmd.Name {
		case "add":
			if err := op.Add(ctx, cmd.StringArg("database"), cmd.String("dsn-env")); err != nil {
				return errors.New("add failed: check directory access, unique member name and environment reference, and pending drains with cluster status")
			}
		case "remove":
			if err := op.Remove(ctx, cmd.StringArg("database")); err != nil {
				return errors.New("remove failed: check directory access and cluster status for two active members and settled placement")
			}
		case "status":
			if err := op.Status(ctx, c.stdout); err != nil {
				return errors.New("cannot read cluster status: check directory access")
			}
		}
		return nil
	}
	return &ucli.Command{Name: "cluster", Usage: "manage database membership locally", Commands: []*ucli.Command{
		{Name: "add", Usage: "request enrollment and redistribution, then follow cluster status", Arguments: args("database"), Flags: []ucli.Flag{configFlag(), &ucli.StringFlag{Name: "dsn-env", Usage: "name of the database URL environment variable on every server", Required: true}}, Action: action},
		{Name: "remove", Usage: "drain a member, keeping it online until cluster status shows detached", Arguments: args("database"), Flags: []ucli.Flag{configFlag()}, Action: action},
		{Name: "status", Usage: "show placement, local member probes and unacknowledged events by subscriber", Flags: []ucli.Flag{configFlag()}, Action: action},
	}}
}

package main

import (
	"context"
	"errors"

	"github.com/mashiro/urdr/cluster"
	ucli "github.com/urfave/cli/v3"
)

func configFlag() ucli.Flag {
	return &ucli.StringFlag{Name: "config", Value: "urdr.yaml", Sources: ucli.EnvVars("URDR_CONFIG")}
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
			err = op.Add(ctx, cmd.StringArg("database"), cmd.String("dsn-env"))
		case "remove":
			err = op.Remove(ctx, cmd.StringArg("database"))
		case "status":
			err = op.Status(ctx, c.stdout)
		}
		if err != nil {
			return errors.New("cluster operation refused or directory unavailable")
		}
		return nil
	}
	return &ucli.Command{Name: "cluster", Usage: "manage database membership locally", Commands: []*ucli.Command{
		{Name: "add", Arguments: args("database"), Flags: []ucli.Flag{configFlag(), &ucli.StringFlag{Name: "dsn-env", Required: true}}, Action: action},
		{Name: "remove", Arguments: args("database"), Flags: []ucli.Flag{configFlag()}, Action: action},
		{Name: "status", Flags: []ucli.Flag{configFlag()}, Action: action},
	}}
}

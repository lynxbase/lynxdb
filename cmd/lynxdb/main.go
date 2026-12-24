package main

import (
	"os"

	"github.com/lynxbase/lynxdb/pkg/cli"
)

func main() {
	cmd := cli.NewRootCmd()
	if err := cmd.Execute(); err != nil {
		os.Exit(cli.HandleError(cmd, err))
	}
}

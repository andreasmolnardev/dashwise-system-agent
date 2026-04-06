package main

import (
	"fmt"
	"log"
	"os"

	"github.com/henrygd/beszel"
	"github.com/henrygd/beszel/agent"
	"github.com/henrygd/beszel/agent/health"
	"github.com/henrygd/beszel/agent/utils"
	"github.com/spf13/pflag"
)

type cmdOptions struct {
	listen string
	token  string
}

func (opts *cmdOptions) parse() bool {
	subcommand := ""
	if len(os.Args) > 1 {
		subcommand = os.Args[1]
	}

	switch subcommand {
	case "health":
		if err := health.Check(); err != nil {
			log.Fatal(err)
		}
		fmt.Print("ok")
		return true
	case "version", "-v", "--version":
		fmt.Println(beszel.AppName+"-agent", beszel.Version)
		return true
	}

	pflag.StringVarP(&opts.listen, "listen", "l", "", "Address or port to listen on")
	pflag.StringVarP(&opts.token, "token", "t", "", "Bearer token for authentication")
	pflag.Parse()

	if opts.token == "" {
		opts.token, _ = utils.GetEnv("TOKEN")
	}
	return false
}

func (opts *cmdOptions) getAddress() string {
	return agent.GetAddress(opts.listen)
}

func main() {
	var opts cmdOptions
	if opts.parse() {
		return
	}

	a, err := agent.NewAgent()
	if err != nil {
		log.Fatal("Failed to create agent: ", err)
	}

	if err := a.StartHTTP(agent.HTTPServerOptions{Listen: opts.getAddress(), Token: opts.token}); err != nil {
		log.Fatal("Failed to start HTTP server: ", err)
	}
}

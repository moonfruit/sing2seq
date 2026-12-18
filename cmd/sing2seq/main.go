package main

import (
	"os"

	"github.com/spf13/cobra"
)

var version = "main"

func main() {
	pipe := &Pipe{}
	pipeRun := func(cmd *cobra.Command, args []string) { _ = pipe.Run(os.Stdin) }

	pipeCmd := &cobra.Command{
		Use:   "pipe",
		Short: "Read sing-box logs from stdin and forward to Seq",
		Run:   pipeRun,
	}
	pipe.Bind(pipeCmd.Flags())

	runOpts := &RunCmd{}
	runCmd := &cobra.Command{
		Use:   "run [flags] [-- sing-box-args...]",
		Short: "Spawn sing-box and forward its stderr logs to Seq",
		Run:   func(cmd *cobra.Command, args []string) { runOpts.Run(args) },
	}
	runOpts.Pipe.Bind(runCmd.Flags())
	runCmd.Flags().StringVarP(&runOpts.SingBox, "sing-box", "p", "sing-box", "sing-box command to spawn")
	runCmd.Flags().BoolVar(&runOpts.Collect, "collect", false, "collect sing-box traffic in addition to stderr logs")
	runOpts.bindTraffic(runCmd.Flags())
	collector := &RunCmd{}
	collectCmd := &cobra.Command{Use: "collect", Short: "Collect traffic from an existing sing-box API", Args: cobra.NoArgs, SilenceUsage: true,
		RunE: func(*cobra.Command, []string) error { return collector.standalone() }}
	collector.bindTraffic(collectCmd.Flags())
	flags := collectCmd.Flags()
	flags.StringVar(&collector.Instance, "instance", "", "instance name (defaults to hostname)")
	flags.StringVarP(&collector.URL, "url", "u", "", "Seq base URL")
	flags.StringVarP(&collector.APIKey, "api-key", "k", "", "Seq API key (or SEQ_API_KEY)")
	flags.BoolVar(&collector.Insecure, "insecure", false, "skip Seq TLS verification")
	rootCmd := &cobra.Command{
		Use:     "sing2seq",
		Short:   "Forward sing-box logs to Seq",
		Version: version,
		Run:     pipeRun,
	}
	rootCmd.Flags().AddFlagSet(pipeCmd.Flags())
	rootCmd.AddCommand(pipeCmd, runCmd, collectCmd)

	if err := rootCmd.Execute(); err != nil {
		os.Exit(1)
	}
}

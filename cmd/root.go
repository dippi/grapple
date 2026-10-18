package cmd

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/logging/apiv2/loggingpb"
	"github.com/dippi/grapple/internal/auth"
	"github.com/dippi/grapple/internal/logadmin"
	"github.com/googleapis/gax-go/v2/apierror"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

var cliName = "grapple"
var cfgFile string
var Version = "development"

var rootCmd = &cobra.Command{
	Use:   cliName + " [flags] [filter]",
	Short: "Fetch logs from Google Cloud Logging",
	Long: `
Grapple - Get a grip on your logs!

A tiny, fast CLI to fetch entries from Google Cloud Logging and stream them to stdout as JSON lines.
The UX mirrors "gcloud logging read", so filters and flags should feel familiar.

Grapple uses Google Application Default Credentials (ADC) and transparently falls
back to your gcloud CLI credentials when ADC is missing or expired.
See https://cloud.google.com/docs/authentication/provide-credentials-adc for more info.

Authenticate with:
  gcloud auth login --update-adc
Run "grapple auth status" to inspect the available credentials.
`,
	Example: cliName + ` --project=my-project --freshness=1h 'some.property="value"'`,
	Version: Version,
	Args:    cobra.MaximumNArgs(1),
	Run: func(cmd *cobra.Command, args []string) {
		projectId := viper.GetString("project")
		if projectId == "" {
			log.Fatal("Error: required flag \"project\" not set")
		}

		from, to, err := determineTimeWindow(cmd)
		cobra.CheckErr(err)

		filter := ""
		if len(args) > 0 {
			filter = args[0]
		}
		allFilters := buildFilter(from, to, filter)

		order := viper.GetString("order")
		if order != "asc" && order != "desc" {
			cobra.CheckErr(fmt.Errorf("invalid --order %q: valid values are 'asc' or 'desc'", order))
		}
		newestFirst := order == "desc"

		ctx := cmd.Context()

		client, authMethod, err := newLoggingClient(ctx, cmd, projectId)
		cobra.CheckErr(err)
		defer client.Close()

		opts := []logadmin.EntriesOption{
			logadmin.PageSize(1000),
			logadmin.Filter(allFilters),
		}

		if newestFirst {
			opts = append(opts, logadmin.NewestFirst())
		}

		err = fetchAndProcessLogs(ctx, client, projectId, authMethod, opts)
		cobra.CheckErr(err)
	},
}

func Execute() {
	log.SetFlags(0)
	err := rootCmd.Execute()
	cobra.CheckErr(err)
}

func init() {
	cobra.OnInitialize(initConfig)

	configDescription := fmt.Sprintf("config file (default \".%v.yaml\" in the working directory or in the home directory)", cliName)
	rootCmd.Flags().StringVar(&cfgFile, "config", "", configDescription)

	rootCmd.Flags().String("project", "", "Google Cloud Platform project ID (required when not specified in the config file)")
	rootCmd.Flags().String("freshness", "", "maximum age of entries (e.g. \"2h\", \"3d4h\") (default \"1d\")")
	rootCmd.Flags().String("from", "", "start of the time window (mutually exclusive with --freshness)")
	rootCmd.Flags().String("to", "", "end of the time window (mutually exclusive with --freshness)")
	rootCmd.Flags().String("order", "desc", "sort order based on timestamp (valid values: \"asc\", \"desc\")")
	// Used by the e2e suite to point the binary at a fake server.
	rootCmd.Flags().String("endpoint", "", "gRPC endpoint override (host:port); dials plaintext without authentication")
	cobra.CheckErr(rootCmd.Flags().MarkHidden("endpoint"))
	rootCmd.Flags().SortFlags = false

	rootCmd.PersistentFlags().String("auth", auth.ModeAuto, "authentication method (valid values: \"auto\", \"adc\", \"gcloud\")")
	rootCmd.PersistentFlags().String("token", "", "Google Cloud OAuth2 access token (overrides --auth)")
	rootCmd.PersistentFlags().Bool("verbose", false, "print authentication diagnostics to stderr")

	viper.BindPFlag("project", rootCmd.Flags().Lookup("project"))
	viper.BindPFlag("order", rootCmd.Flags().Lookup("order"))
	viper.BindPFlag("auth", rootCmd.PersistentFlags().Lookup("auth"))

	// Completions
	rootCmd.ValidArgsFunction = disableFileCompletion
	cobra.CheckErr(rootCmd.MarkFlagFilename("config", ".yaml", ".yml"))
	cobra.CheckErr(rootCmd.RegisterFlagCompletionFunc("project", disableFileCompletion))
	cobra.CheckErr(rootCmd.RegisterFlagCompletionFunc("freshness", completeFreshness))
	cobra.CheckErr(rootCmd.RegisterFlagCompletionFunc("from", completeFrom))
	cobra.CheckErr(rootCmd.RegisterFlagCompletionFunc("to", completeTo))
	cobra.CheckErr(rootCmd.RegisterFlagCompletionFunc("order", completeOrder))
	cobra.CheckErr(rootCmd.RegisterFlagCompletionFunc("auth", completeAuth))
}

func initConfig() {
	if cfgFile != "" {
		viper.SetConfigFile(cfgFile)
	} else {
		home, err := os.UserHomeDir()
		cobra.CheckErr(err)

		viper.AddConfigPath(home)
		viper.AddConfigPath(".")
		viper.SetConfigType("yaml")
		viper.SetConfigName(fmt.Sprintf(".%v", cliName))
	}

	viper.SetEnvPrefix(cliName)
	viper.AutomaticEnv()

	if err := viper.ReadInConfig(); err == nil {
		log.Println("Using config file:", viper.ConfigFileUsed())
		if viper.InConfig("token") {
			log.Println("Warning: ignoring \"token\" from config file, use --token or GRAPPLE_TOKEN instead")
		}
		if viper.InConfig("verbose") {
			log.Println("Warning: ignoring \"verbose\" from config file, use the --verbose flag")
		}
	} else if _, ok := err.(viper.ConfigFileNotFoundError); !ok {
		log.Fatalf("Error: %v", err)
	}
}

// determineTimeWindow parses time-related flags and returns the appropriate time range
func determineTimeWindow(cmd *cobra.Command) (from, to time.Time, err error) {
	freshness := cmd.Flag("freshness").Value.String()

	fromFlag := cmd.Flag("from").Value.String()
	toFlag := cmd.Flag("to").Value.String()

	if freshness != "" {
		if fromFlag != "" || toFlag != "" {
			return from, to, errors.New("--freshness cannot be used together with --from or --to")
		}

		dur, err := parseFreshness(freshness)
		if err != nil {
			return from, to, err
		}
		to = time.Now()
		from = to.Add(-dur)
		return from, to, nil
	}

	if fromFlag != "" && toFlag != "" {
		from, err = time.Parse(time.RFC3339, fromFlag)
		if err != nil {
			return from, to, fmt.Errorf("invalid --from: %w", err)
		}
		to, err = time.Parse(time.RFC3339, toFlag)
		if err != nil {
			return from, to, fmt.Errorf("invalid --to: %w", err)
		}
		if from.After(to) {
			return from, to, errors.New("--from must be before or equal to --to")
		}
		return from, to, nil
	} else if fromFlag == "" && toFlag == "" {
		// No explicit time window, logadmin will apply its default.
		return from, to, nil
	} else {
		return from, to, errors.New("either specify both --from and --to, or neither")
	}
}

// parseFreshness converts strings like "1d", "2h", "30m" into a time.Duration.
// "d" is interpreted as 24h.
func parseFreshness(expression string) (time.Duration, error) {
	if expression == "" {
		return 0, fmt.Errorf("invalid freshness %q", expression)
	}

	re := regexp.MustCompile(`^(?:(\d+)d)?(.*)$`)
	match := re.FindStringSubmatch(expression)

	var total time.Duration

	if match[1] != "" {
		days, err := strconv.Atoi(match[1])
		if err != nil {
			return 0, fmt.Errorf("invalid freshness %q", expression)
		}
		total += time.Duration(days) * 24 * time.Hour
	}

	if match[2] != "" {
		other, err := time.ParseDuration(match[2])
		if err != nil {
			return 0, fmt.Errorf("invalid freshness %q", expression)
		}
		total += other
	}

	return total, nil
}

// buildFilter combines time filter and user filter into a single filter string
func buildFilter(from, to time.Time, userFilter string) string {
	var timeFilter string
	if !from.IsZero() && !to.IsZero() {
		timeFilter = fmt.Sprintf(
			`timestamp >= %q AND timestamp <= %q`,
			from.Format(time.RFC3339),
			to.Format(time.RFC3339),
		)
	}

	if timeFilter == "" {
		return userFilter
	} else if userFilter == "" {
		return timeFilter
	}
	return fmt.Sprintf("(%s) AND %s", userFilter, timeFilter)
}

// handleRateLimitError processes rate limit errors and returns whether the operation was rate limited
func handleRateLimitError(err error, rateLimited bool) bool {
	// This could handled with status.FromError and err.Code() like the one below
	// with code ResourceExhausted, but it wouldn't give us easy access to the metadata.
	// Another way around would be to use status.FromError, then get the .Details()
	// cast "any" to "google.golang.org/genproto/googleapis/rpc/errdetails.ErrorInfo"
	// and get the metadata from there.
	if apiErr, ok := err.(*apierror.APIError); ok && apiErr.Reason() == "RATE_LIMIT_EXCEEDED" {
		if !rateLimited {
			metadata := apiErr.Metadata()
			quotaLimit := metadata["quota_limit"]
			quotaLimitValue := metadata["quota_limit_value"]
			if quotaLimit != "" && quotaLimitValue != "" {
				log.Printf("Rate limit exceeded (%s: %s), sleeping...", quotaLimit, quotaLimitValue)
			} else {
				log.Println("Rate limit exceeded, sleeping...")
				log.Println(apiErr)
			}
		} else {
			log.Println(".")
		}
		time.Sleep(1 * time.Second)
		return true
	}
	return false
}

// fetchAndProcessLogs fetches logs from the API and processes them
func fetchAndProcessLogs(ctx context.Context, client *logadmin.Client, projectID string, method auth.Method, opts []logadmin.EntriesOption) error {
	rateLimited := false
	currentToken := ""
	firstPage := true

outer:
	for {
		it := client.Entries(ctx, opts...)

		pager := iterator.NewPager(it, 1000, currentToken)
		for {
			var entries []*loggingpb.LogEntry
			nextToken, err := pager.NextPage(&entries)
			if err != nil {
				if errors.Is(err, context.Canceled) || errors.Is(err, iterator.Done) {
					break outer
				}
				if rateLimited = handleRateLimitError(err, rateLimited); rateLimited {
					break
				}
				if st, ok := status.FromError(err); ok {
					switch st.Code() {
					case codes.Unauthenticated:
						return auth.UnauthenticatedError(method, firstPage, err)
					case codes.PermissionDenied:
						return auth.PermissionDeniedError(projectID)
					}
				}
				return err
			}
			firstPage = false

			if rateLimited {
				log.Println("Rate limit expired")
				rateLimited = false
			}

			for _, entry := range entries {
				jsonBytes, err := protojson.MarshalOptions{Multiline: false}.Marshal(entry)
				if err != nil {
					log.Printf("Error marshaling log entry (%s): %v", entry.InsertId, err)
					continue
				}
				fmt.Println(string(jsonBytes))
			}

			if nextToken == "" {
				break outer
			}

			currentToken = nextToken
		}
	}
	return nil
}

// disableFileCompletion disables file completion
func disableFileCompletion(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	return nil, cobra.ShellCompDirectiveNoFileComp
}

// completeFreshness suggests common durations for the --freshness flag, and completes numeric input with appropriate time units.
func completeFreshness(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	if toComplete == "" {
		return []string{"15m", "1h", "3h", "6h", "12h", "1d", "7d", "30d"}, cobra.ShellCompDirectiveNoFileComp | cobra.ShellCompDirectiveKeepOrder
	}

	if n, err := strconv.Atoi(toComplete); err == nil {
		suffixes := []string{"s", "m", "h", "d"}
		out := make([]string, len(suffixes))
		for i, s := range suffixes {
			out[i] = fmt.Sprintf("%d%s", n, s)
		}
		return out, cobra.ShellCompDirectiveNoFileComp | cobra.ShellCompDirectiveKeepOrder
	}

	return nil, cobra.ShellCompDirectiveNoFileComp
}

// completeOrder provides shell completions for the --order flag, suggesting "asc" and "desc".
func completeOrder(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	return completeCandidates([]string{"asc", "desc"}, toComplete)
}

func completeAuth(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	return completeCandidates([]string{auth.ModeAuto, auth.ModeADC, auth.ModeGcloud}, toComplete)
}

func completeCandidates(candidates []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	var out []string
	for _, c := range candidates {
		if toComplete == "" || strings.HasPrefix(c, toComplete) {
			out = append(out, c)
		}
	}
	return out, cobra.ShellCompDirectiveNoFileComp | cobra.ShellCompDirectiveKeepOrder
}

// newLoggingClient builds the Cloud Logging client. An explicit endpoint override
// targets a local or test server over plaintext gRPC without credentials; otherwise
// credentials are resolved from a token, ADC, or the gcloud CLI.
func newLoggingClient(ctx context.Context, cmd *cobra.Command, projectID string) (*logadmin.Client, auth.Method, error) {
	authOpts := authOptions(cmd)
	if err := auth.ValidateMode(authOpts.Mode); err != nil {
		return nil, "", err
	}

	if endpoint := flagOrEnv(cmd, "endpoint", "GRAPPLE_ENDPOINT"); endpoint != "" {
		client, err := logadmin.NewClient(ctx, projectID,
			option.WithEndpoint(endpoint),
			option.WithoutAuthentication(),
			option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
		)
		if err != nil {
			return nil, "", err
		}
		return client, auth.MethodNone, nil
	}

	res, err := auth.Resolve(ctx, authOpts)
	if err != nil {
		return nil, "", err
	}
	client, err := logadmin.NewClient(ctx, projectID, res.ClientOptions(projectID)...)
	if err != nil {
		return nil, "", err
	}
	return client, res.Method, nil
}

func authOptions(cmd *cobra.Command) auth.Options {
	return auth.Options{
		Mode:    viper.GetString("auth"),
		Token:   flagOrEnv(cmd, "token", "GRAPPLE_TOKEN"),
		Verbose: flagBool(cmd, "verbose"),
		Logf:    log.Printf,
	}
}

func flagOrEnv(cmd *cobra.Command, name, env string) string {
	if f := cmd.Flag(name); f != nil {
		if v := f.Value.String(); v != "" {
			return v
		}
	}
	return os.Getenv(env)
}

func flagBool(cmd *cobra.Command, name string) bool {
	f := cmd.Flag(name)
	if f == nil {
		return false
	}
	v, _ := strconv.ParseBool(f.Value.String())
	return v
}

// baseTimeForCompletion suggests a datetime for a flag completion.
// If the complementary flag (otherFlag) is set and valid, its value is used;
// otherwise, it defaults to midnight UTC today.
func baseTimeForCompletion(cmd *cobra.Command, otherFlag string) ([]string, cobra.ShellCompDirective) {
	now := time.Now().UTC()
	base := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	if v := cmd.Flag(otherFlag).Value.String(); v != "" {
		if t, err := time.Parse(time.RFC3339, v); err == nil {
			base = t
		}
	}
	return []string{base.Format(time.RFC3339)}, cobra.ShellCompDirectiveNoFileComp
}

// completeFrom suggests a starting RFC3339 datetime for the --from flag, defaulting to midnight UTC today,
// or using the value of --to (if provided and valid) as a more relevant suggestion.
func completeFrom(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	return baseTimeForCompletion(cmd, "to")
}

// completeTo suggests an ending RFC3339 datetime for the --to flag, defaulting to midnight UTC today,
// or using the value of --from (if provided and valid) as a more relevant suggestion.
func completeTo(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	return baseTimeForCompletion(cmd, "from")
}

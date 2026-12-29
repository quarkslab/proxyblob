package main

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"proxyblob/internal/operator"
	"slices"
	"strings"
	"time"

	"github.com/desertbit/grumble"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

var (
	app              *grumble.App       // grumble app instance for prompt updates
	op               *operator.Operator // proxy control plane, created once the config loads
	selectedAgent    string             // currently selected agent ID
	selectedListener string             // currently selected/default listener ID
)

// CLI banner with version.
const banner = `
     ____                      ____  _       _     
    |  _ \ _ __ _____  ___   _| __ )| | ___ | |__  
    | |_) | '__/ _ \ \/ / | | |  _ \| |/ _ \| '_ \ 
    |  __/| | | (_) >  <| |_| | |_) | | (_) | |_) |
    |_|   |_|  \___/_/\_\\__, |____/|_|\___/|_.__/ 
                         |___/                     

    SOCKS Proxy over Azure Storage services (v2.6)
   ------------------------------------------------

`

// AddCommands registers all CLI commands with the application.
func AddCommands(app *grumble.App) {
	// -l/--long on the list commands shows every column.
	longFlag := func(f *grumble.Flags) {
		f.Bool("l", "long", false, "show every column")
	}

	// Parent command for listener management
	listListeners := func(c *grumble.Context) error {
		listenerInfos := op.Listeners()
		if len(listenerInfos) == 0 {
			c.App.Println("No listeners configured")
			return nil
		}
		c.App.Println(RenderListenerTable(listenerInfos, selectedListener, c.Flags.Bool("long")))
		return nil
	}
	listenerCmd := &grumble.Command{
		Name:  "listener",
		Help:  "manage listeners",
		Flags: longFlag,
		Run:   listListeners, // default action: list
	}

	// Subcommand: listener list
	listenerCmd.AddCommand(&grumble.Command{
		Name:    "list",
		Aliases: []string{"ls"},
		Help:    "list listeners",
		Flags:   longFlag,
		Run:     listListeners,
	})

	// Subcommand: listener start
	listenerCmd.AddCommand(&grumble.Command{
		Name: "start",
		Help: "start a listener",
		Args: func(a *grumble.Args) {
			a.String("listener-id", "ID of the listener to start", grumble.Default(""))
		},
		Completer: CompleteListeners,
		Run: func(c *grumble.Context) error {
			listenerID := c.Args.String("listener-id")
			if listenerID == "" {
				listenerID = selectedListener
			}
			if listenerID == "" {
				log.Error().Msg("No listener specified and no default listener selected. Use 'listener select <id>' first or specify a listener ID")
				return nil
			}
			if err := op.StartListener(listenerID); err != nil {
				log.Error().Err(err).Str("listener_id", listenerID).Msg("Failed to start listener")
				return nil
			}
			selectedListener = listenerID
			return nil
		},
	})

	// Subcommand: listener stop
	listenerCmd.AddCommand(&grumble.Command{
		Name: "stop",
		Help: "stop a listener",
		Args: func(a *grumble.Args) {
			a.String("listener-id", "ID of the listener to stop", grumble.Default(""))
		},
		Completer: CompleteListeners,
		Run: func(c *grumble.Context) error {
			listenerID := c.Args.String("listener-id")
			if listenerID == "" {
				listenerID = selectedListener
			}
			if listenerID == "" {
				log.Error().Msg("No listener specified and no default listener selected. Use 'listener select <id>' first or specify a listener ID")
				return nil
			}
			if err := op.StopListener(listenerID); err != nil {
				log.Error().Err(err).Str("listener_id", listenerID).Msg("Failed to stop listener")
				return nil
			}
			log.Info().Str("listener_id", listenerID).Msg("Listener stopped")
			return nil
		},
	})

	// Subcommand: listener select
	listenerCmd.AddCommand(&grumble.Command{
		Name:    "select",
		Aliases: []string{"use"},
		Help:    "select a default listener",
		Args: func(a *grumble.Args) {
			a.String("listener-id", "ID of the listener to select as default")
		},
		Completer: CompleteListeners,
		Run: func(c *grumble.Context) error {
			listenerID := c.Args.String("listener-id")

			// Verify listener exists in config
			found := false
			for _, lc := range config.Listeners {
				if lc.Name == listenerID {
					found = true
					break
				}
			}

			if !found {
				log.Error().Str("listener_id", listenerID).Msg("Listener not found")
				return nil
			}

			selectedListener = listenerID
			log.Info().Str("listener_id", listenerID).Msg("Listener selected as default")
			return nil
		},
	})

	app.AddCommand(listenerCmd)

	// Command to create a new agent connection string
	app.AddCommand(&grumble.Command{
		Name: "new",
		Help: "generate a new connection string for an agent",
		Flags: func(f *grumble.Flags) {
			f.Duration("d", "duration", 7*24*time.Hour, "bootstrap connection-string validity (default 7 days; independent of session duration)")
			f.String("l", "listener", "", "listener ID to use (defaults to selected listener)")
		},
		Run: func(c *grumble.Context) error {
			listenerID := c.Flags.String("listener")
			if listenerID == "" {
				listenerID = selectedListener
			}

			if listenerID == "" {
				log.Error().Msg("No listener selected. Run 'listener start <id>' first.")
				return nil
			}

			expiry := c.Flags.Duration("duration")
			connString, err := op.ConnectionString(listenerID, expiry)
			if err != nil {
				log.Error().Err(err).Str("listener_id", listenerID).Msg("Failed to generate connection string")
				return nil
			}

			// The string is the command's output, not a log event: print it at any
			// log level, and keep the credential out of the log stream.
			log.Info().Str("listener_id", listenerID).Str("validity", expiry.String()).Msg("Connection string generated")
			c.App.Println(connString)
			return nil
		},
	})

	// Parent command for agent management
	listAgents := func(c *grumble.Context) error {
		agents := op.Agents()
		if len(agents) == 0 {
			c.App.Println("No agents connected")
			return nil
		}
		c.App.Println(RenderAgentTable(agents, time.Now(), c.Flags.Bool("long")))
		return nil
	}
	agentCmd := &grumble.Command{
		Name:  "agent",
		Help:  "manage agents",
		Flags: longFlag,
		Run:   listAgents, // default action: list
	}

	// Subcommand: agent list
	agentCmd.AddCommand(&grumble.Command{
		Name:    "list",
		Aliases: []string{"ls"},
		Help:    "list connected agents",
		Flags:   longFlag,
		Run:     listAgents,
	})

	// Subcommand: agent select
	agentCmd.AddCommand(&grumble.Command{
		Name:    "select",
		Aliases: []string{"use"},
		Help:    "select an agent for subsequent commands",
		Args: func(a *grumble.Args) {
			a.String("agent-id", "ID of the agent to select (a unique prefix is enough)")
		},
		Completer: CompleteAgents,
		Run: func(c *grumble.Context) error {
			agentID, ok := resolveAgent(c, c.Args.String("agent-id"))
			if !ok {
				return nil
			}
			selectedAgent = agentID
			log.Info().Str("agent_id", agentID).Msg("Agent selected")
			c.App.SetPrompt(shortID(agentID) + " » ")
			return nil
		},
	})

	// Subcommand: agent start
	agentCmd.AddCommand(&grumble.Command{
		Name: "start",
		Help: "start the SOCKS proxy for an agent",
		Flags: func(f *grumble.Flags) {
			f.String("l", "listen", "127.0.0.1:1080", "listen address for SOCKS server")
		},
		Args: func(a *grumble.Args) {
			a.String("agent-id", agentArgHelp, grumble.Default(""))
		},
		Completer: CompleteAgents,
		Run: func(c *grumble.Context) error {
			agentID, ok := resolveAgent(c, c.Args.String("agent-id"))
			if !ok {
				return nil
			}
			listenAddr := c.Flags.String("listen")
			addr, err := op.StartProxy(agentID, listenAddr)
			switch {
			case errors.Is(err, operator.ErrProxyRunning):
				log.Warn().Str("agent_id", agentID).Msg("Proxy already running for this agent")
				return nil
			case errors.Is(err, operator.ErrAgentNotFound):
				log.Error().Str("agent_id", agentID).Msg("Agent no longer connected")
				clearSelectionIf(c, agentID)
				return nil
			case errors.Is(err, operator.ErrAgentClosed):
				return err
			case err != nil:
				log.Error().Err(err).Str("listen", listenAddr).Msg("Failed to start proxy")
				return nil
			}
			_, portStr, _ := net.SplitHostPort(addr.String())
			if _, wanted, _ := net.SplitHostPort(listenAddr); wanted != portStr {
				log.Warn().Str("used_port", wanted).Str("selected_port", portStr).Msg("Proxy already running on this port")
			}
			log.Info().Str("agent_id", agentID).Str("port", portStr).Msg("Proxy started")
			return nil
		},
	})

	// Subcommand: agent stop
	agentCmd.AddCommand(&grumble.Command{
		Name: "stop",
		Help: "stop the SOCKS proxy for an agent",
		Args: func(a *grumble.Args) {
			a.String("agent-id", agentArgHelp, grumble.Default(""))
		},
		Completer: CompleteAgents,
		Run: func(c *grumble.Context) error {
			agentID, ok := resolveAgent(c, c.Args.String("agent-id"))
			if !ok {
				return nil
			}
			if err := op.StopProxy(agentID); err != nil {
				log.Warn().Str("agent_id", agentID).Msg("No proxy running for this agent")
				return nil
			}
			log.Info().Str("agent_id", agentID).Msg("Proxy stopped")
			return nil
		},
	})

	// Subcommand: agent remove
	agentCmd.AddCommand(&grumble.Command{
		Name:    "remove",
		Aliases: []string{"rm"},
		Help:    "remove an agent (disconnect and stop proxy)",
		Args: func(a *grumble.Args) {
			a.String("agent-id", agentArgHelp, grumble.Default(""))
		},
		Completer: CompleteAgents,
		Run: func(c *grumble.Context) error {
			agentID, ok := resolveAgent(c, c.Args.String("agent-id"))
			if !ok {
				return nil
			}
			err := op.RemoveAgent(agentID)
			if errors.Is(err, operator.ErrAgentNotFound) {
				log.Error().Str("agent_id", agentID).Msg("Agent not found")
				return nil
			}
			// Selection follows local removal even when remote cleanup fails.
			clearSelectionIf(c, agentID)
			if err != nil {
				return err
			}
			log.Info().Str("agent_id", agentID).Msg("Agent disconnected")
			return nil
		},
	})

	app.AddCommand(agentCmd)
}

// CompleteAgents provides tab completion for agent IDs.
func CompleteAgents(prefix string, _ []string) []string {
	return withPrefix(op.AgentIDs(), prefix)
}

// withPrefix keeps the candidates that start with prefix. grumble strips the
// prefix from every candidate it is given, so one that does not match would be
// shown glued to it (typing "pro" would offer "promyproxyblob").
func withPrefix(candidates []string, prefix string) []string {
	var matches []string
	for _, c := range candidates {
		if strings.HasPrefix(c, prefix) {
			matches = append(matches, c)
		}
	}
	return matches
}

// agentArgHelp describes the optional agent argument of start, stop and remove.
const agentArgHelp = "ID of the agent, or a unique prefix (defaults to selected agent)"

// shortID is the agent ID prefix shown in the prompt and the short listing.
func shortID(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

// resolveAgent maps an agent argument to a connected agent's full ID: an empty
// argument means the selected agent, and a unique prefix (such as the short ID
// in the listing) is enough. It logs why it failed and reports false.
func resolveAgent(c *grumble.Context, arg string) (string, bool) {
	forgetDisconnectedSelection(c)
	if arg == "" {
		if selectedAgent == "" {
			log.Error().Msg("No agent specified and no agent selected. Use 'agent select <id>' first or specify an agent ID")
			return "", false
		}
		return selectedAgent, true
	}
	if op.HasAgent(arg) {
		return arg, true
	}
	matches := matchPrefix(op.AgentIDs(), arg)
	switch len(matches) {
	case 1:
		return matches[0], true
	case 0:
		log.Error().Str("agent_id", arg).Msg("Agent not found")
	default:
		log.Error().Str("agent_id", arg).Strs("matches", matches).Msg("Agent ID prefix is ambiguous")
	}
	return "", false
}

// matchPrefix returns the IDs starting with prefix, sorted.
func matchPrefix(ids []string, prefix string) []string {
	var matches []string
	for _, id := range ids {
		if strings.HasPrefix(id, prefix) {
			matches = append(matches, id)
		}
	}
	slices.Sort(matches)
	return matches
}

// forgetDisconnectedSelection drops a selection whose agent has disconnected,
// so commands never act on a stale ID and the prompt does not keep showing it.
func forgetDisconnectedSelection(c *grumble.Context) {
	if selectedAgent != "" && !op.HasAgent(selectedAgent) {
		log.Warn().Str("agent_id", selectedAgent).Msg("Selected agent disconnected; clearing selection")
		clearSelectionIf(c, selectedAgent)
	}
}

// clearSelectionIf drops the selection when it names agentID.
func clearSelectionIf(c *grumble.Context, agentID string) {
	if selectedAgent == agentID {
		selectedAgent = ""
		c.App.SetPrompt("proxyblob » ")
	}
}

// CompleteListeners provides tab completion for listener IDs.
func CompleteListeners(prefix string, _ []string) []string {
	var names []string
	for _, listenerConfig := range config.Listeners {
		names = append(names, listenerConfig.Name)
	}
	return withPrefix(names, prefix)
}

// setupCLI initializes the command-line interface with basic configuration.
func setupCLI() *grumble.App {
	// Determine history file location
	var histFile string
	home, err := os.UserHomeDir()
	if err != nil {
		histFile = ".proxyblob"
	} else {
		histFile = filepath.Join(home, ".proxyblob")
	}

	// Create and configure the CLI app
	app := grumble.New(&grumble.Config{
		Name:        "proxyblob",
		HistoryFile: histFile,
		Flags: func(f *grumble.Flags) {
			f.String("c", "config", "config.json", "path to configuration file")
			f.String("", "log-level", "", "minimum log level: trace, debug, info, warn, error (overrides config)")
		},
	})

	// Set up banner
	app.SetPrintASCIILogo(func(a *grumble.App) {
		fmt.Print(banner)
	})

	// Initialize configuration when the app starts
	app.OnInit(func(a *grumble.App, flags grumble.FlagMap) error {
		// Before anything is logged, so every line honours it. grumble colors
		// its default prompt before parsing --nocolor, so set it again.
		if flags.Bool("nocolor") || !colorOutput {
			a.Config().NoColor = true
			disableColor()
			a.SetPrompt("proxyblob » ")
		}
		// Load configuration
		var err error
		config, err = LoadConfig(flags.String("config"))
		if err != nil {
			return fmt.Errorf("failed to load configuration: %v", err)
		}
		op = operator.New(config.Listeners)

		// Note: Listeners are not auto-started. User must start them explicitly.
		// When a listener is started, it automatically becomes the default.
		level, err := resolveLogLevel(config.LogLevel, flags.String("log-level"))
		if err != nil {
			return err
		}
		zerolog.SetGlobalLevel(level)

		log.Info().Int("listener_count", len(config.Listeners)).Msg("Configuration loaded. Use 'listener start <id>' to start a listener (it will become the default).")

		return nil
	})

	return app
}

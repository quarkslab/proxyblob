package main

import (
	"fmt"
	"os"
	"strings"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

// resolveLogLevel applies startup override > config > info.
func resolveLogLevel(configured, override string) (zerolog.Level, error) {
	value := configured
	if override != "" {
		value = override
	}
	if value == "" {
		value = "info"
	}
	switch strings.ToLower(value) {
	case "trace":
		return zerolog.TraceLevel, nil
	case "debug":
		return zerolog.DebugLevel, nil
	case "info":
		return zerolog.InfoLevel, nil
	case "warn":
		return zerolog.WarnLevel, nil
	case "error":
		return zerolog.ErrorLevel, nil
	default:
		return zerolog.NoLevel, fmt.Errorf("log_level must be trace, debug, info, warn, or error")
	}
}

// colorOutput reports whether the proxy's own output (logs, table status)
// uses ANSI colors. --nocolor or a non-empty NO_COLOR environment variable
// turns it off; grumble's --nocolor alone only affects grumble's output.
var colorOutput = os.Getenv("NO_COLOR") == ""

// configureLogging sets up zerolog with appropriate formatting and level.
func configureLogging() {
	log.Logger = log.Output(zerolog.ConsoleWriter{
		Out:        os.Stdout,
		TimeFormat: "15:04:05",
		NoColor:    !colorOutput,
	})

	zerolog.SetGlobalLevel(zerolog.InfoLevel)
}

// disableColor turns colors off for the rest of the run.
func disableColor() {
	colorOutput = false
	configureLogging()
}

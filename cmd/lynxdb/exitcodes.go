package main

// Standard exit codes for the LynxDB CLI.
const (
	exitInterrupted  = 130 // Query interrupted by SIGINT or SIGTERM.
	exitGeneral      = 1   // Unspecified failure.
	exitUsage        = 2   // Invalid flags or missing arguments.
	exitConnection   = 3   // Cannot reach server.
	exitQueryParse   = 4   // The query does not compile.
	exitQueryTimeout = 5   // Server timeout or --timeout exceeded.
	exitNoResults    = 6   // Query returned 0 results (with --fail-on-empty).
	exitAuth         = 7   // Missing or invalid authentication token.
)

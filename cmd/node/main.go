package main

import (
	"os"

	"github.com/YuriyVodyasov/llm-router/internal/app"
)

// main is a thin shell around the composition root: the app owns flags,
// logging, the cluster control plane, the transport roles and the ordered
// shutdown; this file only turns the exit code into the process exit.
func main() {
	a := app.New()

	os.Exit(a.Run())
}

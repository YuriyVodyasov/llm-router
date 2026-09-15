// Command noconcat is a go vet -vettool binary wrapping the project's
// hot-path analyzers:
//
//	noconcat    — no string self-concatenation in loops
//	preallocate — slice literals / make([]T, 0) must not receive later appends
//
// Usage: `go vet -vettool=bin/noconcat ./...`.
package main

import (
	"golang.org/x/tools/go/analysis/multichecker"

	"github.com/YuriyVodyasov/llm-router/tools/noconcat"
)

func main() {
	multichecker.Main(
		noconcat.Analyzer,
		noconcat.PreallocateAnalyzer,
	)
}

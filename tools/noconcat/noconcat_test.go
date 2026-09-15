package noconcat

import (
	"testing"

	"golang.org/x/tools/go/analysis/analysistest"
)

func TestNoConcat(t *testing.T) {
	analysistest.Run(t, analysistest.TestData(), Analyzer, "a")
}

func TestPreallocate(t *testing.T) {
	analysistest.Run(t, analysistest.TestData(), PreallocateAnalyzer, "b")
}

// Package units holds the shared unit conversions used across telemetry
// packages: the byte→MB divisor and the 0..100 percentage ceiling.
package units

const (
	// BytesPerMB converts a byte count to megabytes (1024-based, matching
	// the telemetry fields' unit).
	BytesPerMB = 1024 * 1024

	// MaxPercent is the 0..100 ceiling applied to utilization readings
	// before they are reported to the cluster.
	MaxPercent = 100
)

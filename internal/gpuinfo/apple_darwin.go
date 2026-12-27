//go:build darwin && cgo

package gpuinfo

// #cgo CFLAGS: -x objective-c
// #cgo LDFLAGS: -framework Metal -framework Foundation -framework CoreFoundation -framework IOKit
//
// #import <Metal/Metal.h>
// #import <Foundation/Foundation.h>
// #import <IOKit/IOKitLib.h>
//
// // Same source of truth as nvtop's extract_gpuinfo_apple.m: the
// // PerformanceStatistics dictionary of the AGXAccelerator IOService node.
// typedef struct {
//   long long util;
//   long long alloc_sys;
//   long long inuse_sys;
//   int ok;
// } PerfStats;
//
// static void *copy_all_devices(void) { return (void *)MTLCopyAllDevices(); }
//
// static unsigned long arr_count(void *a) { return [(NSArray *)a count]; }
//
// static void *arr_obj(void *a, unsigned long i) {
//   return (void *)[(NSArray *)a objectAtIndex:i];
// }
//
// static void arr_release(void *a) { [(NSArray *)a release]; }
//
// static void dev_name(void *d, char *out, int n) {
//   NSString *name = [(id<MTLDevice>)d name];
//   strncpy(out, [name UTF8String], n - 1);
//   out[n - 1] = '\0';
// }
//
// static unsigned long long dev_registry_id(void *d) {
//   return [(id<MTLDevice>)d registryID];
// }
//
// static unsigned long long dev_total_mem(void *d) {
//   return [(id<MTLDevice>)d recommendedMaxWorkingSetSize];
// }
//
// static PerfStats read_perf_stats(unsigned long long registry_id) {
//   PerfStats s = {-1, -1, -1, 0};
//   io_service_t svc =
//       IOServiceGetMatchingService(kIOMainPortDefault,
//                                   IORegistryEntryIDMatching(registry_id));
//   if (!svc)
//     return s;
//   CFMutableDictionaryRef props = NULL;
//   kern_return_t kr =
//       IORegistryEntryCreateCFProperties(svc, &props, kCFAllocatorDefault,
//                                         kNilOptions);
//   IOObjectRelease(svc);
//   if (kr != KERN_SUCCESS || !props)
//     return s;
//   NSDictionary *ps = (__bridge NSDictionary *)
//       CFDictionaryGetValue(props, CFSTR("PerformanceStatistics"));
//   if (ps) {
//     id v;
//     if ((v = ps[@"Device Utilization %"]) != nil)
//       s.util = [v longLongValue];
//     if ((v = ps[@"In use system memory"]) != nil)
//       s.inuse_sys = [v longLongValue];
//     s.ok = 1;
//   }
//   CFRelease(props);
//   return s;
// }
import "C"

import (
	"log/slog"
	"sync"

	"github.com/YuriyVodyasov/llm-router/internal/units"
)

const appleNameBufSize = 128

// appleEntry caches the stable identity of one Metal device; counters are
// re-read through the IORegistry on every sample.
type appleEntry struct {
	name       string
	registryID uint64
	totalMB    uint64
}

var (
	appleOnce sync.Once
	appleGPUs []appleEntry
)

// appleDevices lists Metal devices and refreshes their counters; nil on
// non-Apple-Silicon Macs or when enumeration yields nothing. A per-device
// IORegistry stat failure leaves the device listed with zeroed utilization
// (identity preserved), so it is not a discovery failure — the node stays
// ok=true and only that device's util blinks.
func appleDevices() ([]Device, error) {
	appleOnce.Do(func() {
		appleGPUs = discoverApple()
		if len(appleGPUs) == 0 {
			slog.Info("gpuinfo: no Metal devices found, Apple backend idle")
		}
	})

	if len(appleGPUs) == 0 {
		return nil, nil
	}

	out := make([]Device, 0, len(appleGPUs))

	for i := range appleGPUs {
		entry := &appleGPUs[i]

		util, usedMB := readAppleStats(entry.registryID)

		out = append(out, Device{
			Vendor:      VendorApple,
			Name:        entry.name,
			PciID:       "", // Apple Silicon exposes no PCI bus
			UtilPct:     util,
			VRAMTotalMB: entry.totalMB,
			VRAMUsedMB:  usedMB,
		})
	}

	return out, nil
}

func discoverApple() []appleEntry {
	arr := C.copy_all_devices()
	defer C.arr_release(arr)

	count := int(C.arr_count(arr))

	entries := make([]appleEntry, 0, count)

	for i := range count {
		dev := C.arr_obj(arr, C.ulong(i))

		name := make([]C.char, appleNameBufSize)
		C.dev_name(dev, &name[0], C.int(len(name)))

		entries = append(entries, appleEntry{
			name:       C.GoString(&name[0]),
			registryID: uint64(C.dev_registry_id(dev)),
			totalMB:    uint64(C.dev_total_mem(dev)) / units.BytesPerMB,
		})
	}

	return entries
}

// readAppleStats fetches the PerformanceStatistics counters; a failed read
// keeps the device listed with zeroed utilization.
func readAppleStats(registryID uint64) (uint8, uint64) {
	stats := C.read_perf_stats(C.ulonglong(registryID))
	if stats.ok == 0 {
		return 0, 0
	}

	return clampUint8(uint64(stats.util)), uint64(stats.inuse_sys) / units.BytesPerMB
}

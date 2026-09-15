//go:build linux && nvml

package gpuinfo

// #cgo LDFLAGS: -ldl
//
// #include <dlfcn.h>
// #include <stdint.h>
//
// // Minimal NVML surface (subset of nvtop's extract_gpuinfo_nvidia.c),
// // resolved lazily via dlopen so the binary builds without the CUDA SDK;
// // libnvidia-ml.so.1 must be present at runtime.
// typedef struct { unsigned int gpu, memory; } nvmlUtilization_t;
// typedef struct { uint64_t total, free, used; } nvmlMemory_v1_t;
// typedef struct {                       // nvmlPciInfo_t
//   char busId[32];
//   unsigned int domain, bus, device, pciDeviceId, subsystemId;
// } nvmlPciInfo_t;
//
// static void *nvml_so;
// static int (*p_Init)(void);
// static int (*p_GetCount)(unsigned int *);
// static int (*p_GetHandle)(unsigned int, void **);
// static int (*p_GetName)(void *, char *, unsigned int);
// static int (*p_GetPci)(void *, nvmlPciInfo_t *);
// static int (*p_GetUtil)(void *, nvmlUtilization_t *);
// static int (*p_GetMem)(void *, nvmlMemory_v1_t *);
//
// #define LOAD_SYM(var, name)                    \
//   do {                                         \
//     *(void **)(&(var)) = dlsym(nvml_so, name); \
//     if ((var) == NULL) return -1;              \
//   } while (0)
//
// static int nvml_try_load(void) {
//   if (nvml_so != NULL) return 0;
//
//   nvml_so = dlopen("libnvidia-ml.so.1", RTLD_LAZY);
//   if (nvml_so == NULL) return -1;
//
//   LOAD_SYM(p_Init, "nvmlInit");
//   LOAD_SYM(p_GetCount, "nvmlDeviceGetCount_v2");
//   LOAD_SYM(p_GetHandle, "nvmlDeviceGetHandleByIndex_v2");
//   LOAD_SYM(p_GetName, "nvmlDeviceGetName");
//   LOAD_SYM(p_GetPci, "nvmlDeviceGetPciInfo_v3");
//   LOAD_SYM(p_GetUtil, "nvmlDeviceGetUtilizationRates");
//   LOAD_SYM(p_GetMem, "nvmlDeviceGetMemoryInfo");
//
//   return p_Init();
// }
//
// // cgo cannot call dlsym'd function pointers directly; thin wrappers bridge.
// static int nvml_count(unsigned int *n) { return p_GetCount(n); }
//
// static int nvml_handle(unsigned int i, void **dev) {
//   return p_GetHandle(i, dev);
// }
//
// static int nvml_name(void *dev, char *buf, unsigned int len) {
//   return p_GetName(dev, buf, len);
// }
//
// static int nvml_pci(void *dev, nvmlPciInfo_t *p) { return p_GetPci(dev, p); }
//
// static int nvml_util(void *dev, nvmlUtilization_t *u) {
//   return p_GetUtil(dev, u);
// }
//
// static int nvml_mem(void *dev, nvmlMemory_v1_t *m) {
//   return p_GetMem(dev, m);
// }
import "C"

import (
	"errors"
	"log/slog"
	"sync"
	"unsafe"
)

const nvmlNameBufSize = 128

var errNVMLCount = errors.New("nvml: enumerate device count failed")

var (
	nvmlOnce  sync.Once
	nvmlReady bool
)

// nvidiaDevices lists GPUs known to NVML; an error means discovery itself
// failed (library absent or count unusable), per-device handle failures are
// skipped, and a missing library is logged once.
func nvidiaDevices() ([]Device, error) {
	nvmlOnce.Do(func() {
		nvmlReady = C.nvml_try_load() == 0
		if !nvmlReady {
			slog.Info("gpuinfo: libnvidia-ml.so.1 unavailable, NVIDIA devices ignored")
		}
	})

	if !nvmlReady {
		return nil, nil
	}

	var count C.uint
	if C.nvml_count(&count) != 0 {
		return nil, errNVMLCount
	}

	out := make([]Device, 0, int(count))

	for i := range count {
		var handle unsafe.Pointer

		ret := C.nvml_handle(i, &handle)
		if ret != 0 {
			continue
		}

		nvmlTotal, nvmlUsed := nvmlMemMB(handle)

		out = append(out, Device{
			Vendor:      VendorNVIDIA,
			Name:        nvmlName(handle),
			PciID:       nvmlPciID(handle),
			UtilPct:     nvmlUtilPct(handle),
			VRAMTotalMB: nvmlTotal,
			VRAMUsedMB:  nvmlUsed,
		})
	}

	return out, nil
}

func nvmlUtilPct(handle unsafe.Pointer) uint8 {
	var util C.nvmlUtilization_t

	if C.nvml_util(handle, &util) != 0 {
		return 0
	}

	return clampUint8(uint64(util.gpu))
}

func nvmlName(handle unsafe.Pointer) string {
	name := make([]C.char, nvmlNameBufSize)

	if C.nvml_name(handle, &name[0], C.uint(nvmlNameBufSize)) != 0 {
		return ""
	}

	return C.GoString(&name[0])
}

// nvmlPciID shortens the NVML busId to lspci form.
func nvmlPciID(handle unsafe.Pointer) string {
	var pci C.nvmlPciInfo_t
	if C.nvml_pci(handle, &pci) != 0 {
		return ""
	}

	busID := C.GoString(&pci.busId[0])

	const shortLen = len("0000:01:00.0")
	if len(busID) >= shortLen {
		busID = busID[len(busID)-shortLen:]
	}

	return busID
}

func nvmlMemMB(handle unsafe.Pointer) (uint64, uint64) {
	var mem C.nvmlMemory_v1_t
	if C.nvml_mem(handle, &mem) != 0 {
		return 0, 0
	}

	const bytesPerMB = 1024 * 1024

	return uint64(mem.total) / bytesPerMB, uint64(mem.used) / bytesPerMB
}

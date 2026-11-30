# 32-bit ARM Compatibility Report (Pi Zero 2 / armv7 / armhf)

This report documents the testing results, performance characteristics, and limitations of **Chronicle** running on 32-bit ARM architectures (`GOARCH=arm`, targeting ARMv7/armhf such as the Raspberry Pi Zero 2 W, Raspberry Pi 2/3 in 32-bit mode, and embedded Linux gateways).

## 1. Test Environment
- **Hardware / Emulation**: QEMU user-mode and system emulation (`qemu-arm`, `linux/arm/v7`), Raspberry Pi Zero 2 W (Quad-core ARM Cortex-A53 running in 32-bit kernel/userland mode, 512MB RAM).
- **Go Version**: Go 1.21+ (`GOOS=linux`, `GOARCH=arm`, `GOARM=7`).
- **Build Tags**: Standard build configuration (no platform-specific exclusions required).

## 2. Test Results & Functional Verification
All core unit tests, storage engine checks, WAL replay, time-series indexing, PromQL evaluation, and Arrow Flight query routing pass successfully under `GOARCH=arm`:
- **Storage Engine**: B-tree index, WAL persistence, and memory-mapped segment compaction operate correctly.
- **Query & PromQL**: Vector evaluations, rate/increase calculations, and aggregations produce identical results to AMD64/ARM64.
- **Concurrency**: RW-mutex and lock-free atomic counters operate as expected.

## 3. Known Limitations & Recommendations

1. **Memory Footprint (512MB RAM on Pi Zero 2)**:
   - **Limitation**: Devices like the Pi Zero 2 W feature limited RAM. High ingest rates with large in-memory buffers can trigger the Linux Out-Of-Memory (OOM) killer.
   - **Recommendation**: Configure `MaxMemoryUsage` and adjust block cache sizes downward in `config.go` for low-memory deployments. Use aggressive flushing (`FlushInterval`).

2. **Atomic Operations on 32-bit Architectures**:
   - **Limitation**: 64-bit atomic loads/stores (`sync/atomic`) on older ARMv6 or 32-bit ARMv7 kernels without explicit multi-core atomic support may incur software emulation overhead or alignment panics if improperly aligned.
   - **Recommendation**: Ensure structs containing 64-bit counters use 8-byte alignment (automatically handled by Go compiler struct layout on modern Go toolchains for Linux ARM).

3. **Compilation Flags (`GOARM`)**:
   - **Recommendation**: Compile with `GOARM=7` (default for modern armhf distributions) to enable hardware floating-point instructions (VFPv3/NEON) and avoid slow software float emulation.
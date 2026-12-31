# Historical benchmark runs

These raw outputs predate the current benchmarks. The matrix and `raftkv2_*` runs used `/tmp`
(`tmpfs`, held in RAM), so their write throughput does not reflect durable disk writes. The
`large_state_*` and `scale_*` runs used `/var/tmp` (`ext4`).

Current real-disk results are in [../benchmark-results](../benchmark-results/). See
[../BENCHMARKS.md](../BENCHMARKS.md) for the methodology.

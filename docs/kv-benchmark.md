# Indexed KV benchmarks

Run the controller from a workstation with Python 3.10+, Git, OpenSSH and access to the machines in the topology. It builds the **checked-out commit** on the first replica with GCC 10, CMake and libibverbs, deploys matching binaries and reuses the repository's trial runner. All launches and log collection use workstation SSH. The two modes use separate build directories and wire versions.

```sh
python experiments/kv_benchmark.py flat --plan
python experiments/kv_benchmark.py twitter --plan
python experiments/kv_benchmark.py flat --ssh-user masondkl
python experiments/kv_benchmark.py twitter --ssh-user masondkl
python experiments/plot_kv.py results/<run-directory>
```

The default allocation is `experiments/topologies/apt13.json`. Use `--topology FILE` for another allocation and `--identity FILE` for an SSH key. Use `--smoke` with either mode to exercise all four backends at one load per distribution. Plotting requires Matplotlib.

## Flat KV

The 112-point sweep uses 10,000 preassigned record indices, 16-byte keys, 100-byte values and 50% GET. Each GET reads the entire key and value with one RDMA READ. Each SET copies both into the registered slot buffer after the operation timer starts and posts one RDMA WRITE. All clients use the same key at each index. Records are striped across the three memory nodes by index. The completion of the transfer precedes lock release.

CAS, Mu, Handoff and DecLock use client-to-memory read/atomic depth 4. Handoff and DecLock use cohort cap 4 under uniform access and cap 16 under Zipf 0.99, including the owner. Handoff permits local GETs to borrow. DecLock serves waiting GETs and SETs in sequence. Five and ten client hosts each run four logical workers. The seven cluster-wide outstanding-request windows are 40, 80, 160, 320, 640, 960 and 1,280. There is one second of warmup and six seconds of measurement per point.

```sh
python experiments/kv_benchmark.py flat --ssh-user masondkl --get-percent 0 50 100 --key-bytes 64 --value-bytes 512 --distributions uniform zipf_0.5 zipf_0.99
```

GET percentages are integers from 0 to 100. SETs make up the remainder. Use `--locks 1000` for a smaller keyspace with larger records. Widths are in bytes, and each shard's portion of the table and each client's slot buffers must fit their registered memory. The optional Zipf 0.5 distribution uses the Zipf cap of 16. `--depth N` overrides the read/atomic limit for all four locks.

## Twitter profiles

The Twitter mode reproduces the earlier DecLock-artifact workload generation for clusters 14 and 53. Requests are generated from the cluster statistics. Raw trace timestamps and ordering are not replayed. Each operation transfers the full fixed-width record, including the key.

| Profile | Zipf exponent | GET | Key bytes | Value payload bytes | Total RDMA bytes |
|---|---:|---:|---:|---:|---:|
| Cluster 14 | 1.2959 | 65% | 96 | 318 | 414 |
| Cluster 53 | 1.2061 | 89% | 36 | 9,177 | 9,213 |

The previous Twitter sweep used 100,000 objects on one memory host, two outstanding operations per worker, zero warmup and a two-second measurement. One host runs 1, 2, 4, 6, 8, 10, 12, 14 and 16 workers. Two through eight hosts then run 16 workers each. The two profiles, 16 loads and four locks give 128 trials. CAS and DecLock keep their lock tables on the primary. Mu and Handoff replicate lock metadata over three nodes. Handoff and DecLock use cap 16. The historical lock depths are 1 for CAS, Mu and Handoff and 4 for DecLock. To compare all four at depth 4, add `--depth 4`.

The optional Twitter build reserves one GiB for records, uses 17 lock-ID bits in compact log words, and downloads the pinned DecLock random generator with SHA-256 verification. For an offline CMake build, pass `-DLOCK_TWITTER_KV=ON -DLOCK_DECLOCK_RANDOM_HEADER=/path/to/random.h`. The normal build retains the upstream compact encoding and memory offsets.

[Twitter March 2020 statistics](https://github.com/twitter/cache-trace/blob/1c503676d6972d4394a360e09162149a6c00f516/stat/2020Mar.md) · [DecLock workload generator](https://github.com/dracit7/declock/blob/f9d06bf99cbfd8e8fc258bb985545e6d1d15ad7f/lib/random.h) · [DecLock store evaluation](https://arxiv.org/pdf/2505.17641#page=12)

## Results

Each invocation writes a new directory under `results/`. It includes the source archive, deployed binary hashes, topology, trial settings, manifests, original node logs and `measurements.csv`. Throughput counts completed GETs and SETs per second. The flat graph uses the highest client's end-to-end p99. The Twitter graph uses the pooled p99 reconstructed from lossless per-client latency histograms. The CSV also records worst-client p99 for Twitter, the measured operation mix, queue-pair depth checks and the number of completions using locally shared grants.

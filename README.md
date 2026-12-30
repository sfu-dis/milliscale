## Milliscale

Milliscale is a high-performance database system optimised for object storage and main memory. 
It offers low-latency, high throughput and low cost OLTP by leveraging low-latency object storage (AWS S3 Express One Zone) and in-memory and multicore optimisations.

## Environment configurations
Step 1: Software dependencies
* cmake
* python3
* gcc-10
* libnuma
* libgflags
* libgoogle-glog
* liburing
* libzstd
* Only for the S3 backend (`-DWITH_S3=ON`): AWS SDK for C++ (s3)
* Only for the BtrLog backend (`-DWITH_BTRLOG=ON`): a Rust nightly toolchain (https://rustup.rs; the pinned nightly is installed automatically). BtrLog itself is vendored in `third-party/btrlog`, its C API in `io/btrlog/ffi`.

Example for Ubuntu
```
$ sudo apt-get install cmake gcc-10 g++-10 libnuma-dev libgflags-dev libgoogle-glog-dev liburing-dev libzstd-dev
# S3 backend only (to build the AWS SDK):
$ sudo apt-get install libcurl4-openssl-dev libssl-dev
```

Install AWS SDK for C++ (S3 backend only): https://docs.aws.amazon.com/sdk-for-cpp/v1/developer-guide/setup-linux.html

Step 2: Make sure you have enough huge pages

Milliscale uses `mmap` with `MAP_HUGETLB` (available after Linux 2.6.32) to allocate huge pages. Almost all memory allocations come from the space carved out here. Assuming the default huge page size is 2MB, the command below will allocate 2x MB of memory:
```
$ sudo sh -c 'echo [x pages] > /proc/sys/vm/nr_hugepages'
```

Step 3: Set mlock limits. Add the following to `/etc/security/limits.conf` (replace "[user]" with your username):
```
[user] soft memlock unlimited
[user] hard memlock unlimited
```
Step 4: Re-login to apply the changes

## Build
We do not allow building in the source directory:

```
$ mkdir build
$ cd build
$ cmake ../ -DCMAKE_BUILD_TYPE=[Debug|Release|RelWithDebInfo] [-DWITH_S3=ON] [-DWITH_BTRLOG=ON]
$ make
```

Storage backends live in `io/` behind one interface (`io/io.h`). The local
(io_uring) backend is always built; cloud backends are opt-in, so their SDKs are
only needed when enabled:

| CMake option | Backend | Runtime flag |
|---|---|---|
| (always) | local files + io_uring | default |
| `-DWITH_S3=ON` | Amazon S3 | `-enable_s3` |
| `-DWITH_BTRLOG=ON` | BtrLog cluster (write-only) | `-enable_btrlog` |

Running with a backend flag on a binary built without its CMake option exits
with an error asking you to rebuild.

BtrLog is write-only: log writes are acknowledged once a majority of loggers
has them, but nothing can be read back, so `-recovery` and cold records are not
supported (both exit with an error). Flags: `-btrlog_servers=ip1,ip2,ip3`
(default `127.0.0.1,127.0.1.1,127.0.2.1`), `-btrlog_self_ip` (default
`127.0.3.1`), `-btrlog_port` (0 = 3000), `-btrlog_journals` (journals per log
stream, 0 = 8), `-btrlog_threads` (client threads the log streams are spread
over, 0 = 4). A local test cluster on loopback (three loggers, this node is
the fourth member, 127.0.3.1):
```
(cd third-party/btrlog && cargo build --release --bin logger)
cp third-party/btrlog/target/release/logger .
for n in 0 1 2; do
  ( export JOURNAL_PLATFORM=local JOURNAL_NODE_ID=$n JOURNAL_CLUSTER_SIZE=4
    for i in 0 1 2 3; do export JOURNAL_NODE_IP_$i=127.0.$i.1; done
    exec ./logger ) &
done
```
## Run
Required options:
* -log_data_dir=[path] (path to the directory where the log files will be stored)
* -node_memory_gb=[#] (the amount of memory in GB per NUMA socket)
* -seconds=[#]
* -threads=[#]

YCSB
```
./benchmarks/ycsb/ycsb_SI_sequential \
-node_memory_gb=40 \
-null_log_device=0 \
-pcommit=1 \
-tls_alloc=1 \
-log_compress=0 \
-ycsb_workload=F \
-ycsb_hot_table_size=30000000 \
-ycsb_cold_table_size=0 \
-ycsb_ops_per_tx=10 \
-ycsb_cold_ops_per_tx=10 \
-ycsb_ops_per_hot_tx=10 \
-ycsb_hot_tx_percent=1 \
-ycsb_update_per_tx=10 \
-ycsb_log_update_delta=1 \
-threads=16 \
-seconds=10 \
-log_buffer_kb=1024 \
-log_direct_io=0 \
-n_combine_log=1 \
-enable_s3 \
-flusher_thread=1 \
-s3_bucket_names=[bucket_1, bucket_2] \
-optimize_dequeue=1 \
-dependency_aware=0
```

TPC-C
```
./benchmarks/tpcc/tpcc_SI_sequential \
-null_log_device=0 \
-pcommit=1 \
-node_memory_gb=40 \
-tpcc_scale_factor=36 \
-seconds=10 \
-threads=16 \
-log_buffer_kb=2048 \
-tpcc_wh_spread=1 \
-log_compress=0 \
-tls_alloc=1 \
-tpcc_new_order_remote_item_pct=1 \
-tpcc_payment_remote_wh_pct=15 \
-tpcc_new_order_fast_id_gen=1 \
-enable_s3 \
-flusher_thread=1 \
-s3_bucket_names=[bucket_1, bucket_2] \
-tpcc_log_update_delta=1 \
-dependency_aware=0 \
-n_combine_log=2 \
-optimize_dequeue=0
```

## Logging optimization parameters
* `-n_combine_log`: Specify the number of workers per log, n_combine_log = 2 means each log is shared by 2 workers
* `-optimize_dequeue`: 0: Dequeue transactions based on their CSN. 1: Dequeue transactions based on their maximum dependency CSN. 2: Dequeue transactions based on their start timestamp.
* `-dependency_aware`: Dequeue a transaction if it is the head of the queue and all of its **direct** predcessors are local. Also try to place the transaction's log records to the same log as its dependencies'.
* `-enable_s3=1 -flusher_thread=1 -s3_bucket_names=[bucket_1, bucket_2]`: Using S3 Express One Zone for log storage.
* `-auto_detect`: Atomically detect the log count base on the buffer filling time and I/O latency.

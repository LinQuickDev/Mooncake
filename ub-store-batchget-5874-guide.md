# Store BatchGet 对齐测试（复现 #5874 表格）

两台鲲鹏，A 机提供内存，B 机读写。规格同对方：100k × 4 KB，batch 64，8~128 读线程，每档 20 秒，含逐字节校验。每个后端跑 3 遍。

程序来源：`qs-ftw/Mooncake@82505365` 的 `store_kv_bench_native.cpp`，测量逻辑未改，只加了 `--device_name`。

## 0. 占位符

| 占位符 | 含义 |
|---|---|
| `<A_IP>` `<B_IP>` | 两台机器互通的 IP |
| `<A_UB>` `<B_UB>` | 各自的 URMA 设备名，对方用的是 `udma1`，每台只用一个 |
| `<A导出>` `<B导出>` | 各自 OBMM 导出设备的编号 |
| `<A的镜像>` | A 的导出设备在 B 上的镜像编号 |

A 的导出设备必须大于 4 GiB（4 GiB segment 之外还要 4 KiB 头部），建议 8 GiB。两端须为 NC 映射并关闭 write relay。

## 1. 编译（A、B 都做，同一提交）

代码在 LinQuickDev/Mooncake 的 `ub/obmm-review-fixes` 分支，已包含压测程序，不用打补丁。

```bash
cd Mooncake
git remote -v                              # origin 应指向 LinQuickDev/Mooncake
git fetch origin ub/obmm-review-fixes
git checkout --detach FETCH_HEAD
git submodule update --init --recursive
git log -1 --oneline                       # 两台显示的提交号必须相同

mkdir -p build && cd build
cmake .. -DUSE_UB=ON -DBUILD_UNIT_TESTS=ON -DCMAKE_BUILD_TYPE=RelWithDebInfo
make -j64 store_kv_bench_native mooncake_client mooncake_master
```

cmake 输出里**不能**出现 `building ub_transport with Mock URMA library`。出现就说明没找到 `liburma.so`，URMA 组无法测试，先装好 URMA 库，再清空 `build/` 重新配置。

如果编译报 `Killed signal terminated program cc1plus`，是内存不足，把 `-j64` 调小后重试。

以下命令都在 `build/` 目录执行。

## 2. OBMM 组

**A 机，窗口 1：master**

```bash
./mooncake-store/src/mooncake_master --enable_http_metadata_server=true \
  --http_metadata_server_host=0.0.0.0 --http_metadata_server_port=8080
```

**A 机，窗口 2：提供内存**

```bash
unset MC_UB_TRANS_MODE MC_STORE_USE_HUGEPAGE
export MC_UB_BACKEND=obmm
export MC_UB_OBMM_DEV_PATH=/dev/obmm_shmdev<A导出>
numactl --cpunodebind=0 --membind=0 ./mooncake-store/src/mooncake_client \
  --host=<A_IP> --protocol=ub \
  --metadata_server=http://<A_IP>:8080/metadata \
  --master_server_address=<A_IP>:50051 \
  --global_segment_size="4 GB" --threads=32
```

**B 机：写入并读取**

```bash
unset MC_UB_TRANS_MODE MC_STORE_USE_HUGEPAGE
export MC_UB_BACKEND=obmm
export MC_UB_OBMM_DEV_PATH=/dev/obmm_shmdev<B导出>
export MC_UB_OBMM_PEER_MAP="<A_IP>:/dev/obmm_shmdev<A导出>=/dev/obmm_shmdev<A的镜像>"
TAG=obmm; PREFIX=ob1; DEV=""
```

然后执行第 4 节。

## 3. URMA RC 组

先停掉 A 的 `mooncake_client` 和 master，再重启 master（命令同上），避免留下上一组的数据。

**A 机，窗口 2**

```bash
unset MC_UB_BACKEND MC_UB_OBMM_DEV_PATH MC_UB_TRANS_MODE MC_STORE_USE_HUGEPAGE
numactl --cpunodebind=0 --membind=0 ./mooncake-store/src/mooncake_client \
  --host=<A_IP> --protocol=ub --device_names=<A_UB> \
  --metadata_server=http://<A_IP>:8080/metadata \
  --master_server_address=<A_IP>:50051 \
  --global_segment_size="4 GB" --threads=32
```

**B 机**

```bash
unset MC_UB_BACKEND MC_UB_OBMM_DEV_PATH MC_UB_OBMM_PEER_MAP MC_UB_TRANS_MODE MC_STORE_USE_HUGEPAGE
TAG=urma_rc; PREFIX=ur1; DEV=<B_UB>
```

然后执行第 4 节。

可选的 RM 组：重启 master，A、B 两端都 `export MC_UB_TRANS_MODE=rm`，其余同本节，B 上用 `TAG=urma_rm; PREFIX=um1`。

## 4. B 机公共压测命令

在设置过变量的同一个窗口执行。

```bash
run() { numactl --cpunodebind=0 --membind=0 \
  ./mooncake-store/benchmarks/store_kv_bench_native \
  --master_server=<A_IP>:50051 --metadata_server=http://<A_IP>:8080/metadata \
  --protocol=ub --device_name="$DEV" --key_prefix="$PREFIX" \
  --num_objects=100000 --value_size=4096 --batch_size=64 \
  --local_buffer_size=268435456 "$@"; }

# 写入 100k 条，单线程
run --local_hostname=<B_IP>:23001 --read_threads=1 --runtime=1 2>&1 | tee ${TAG}_fill.log
grep -c "put failed" ${TAG}_fill.log      # 必须是 0

# 读取，3 遍
port=23011
for R in 1 2 3; do for T in 8 16 32 64 128; do
  run --skip_fill --local_hostname=<B_IP>:$port --read_threads=$T --runtime=20 \
    2>&1 | tee ${TAG}_r${R}_t${T}.log
  port=$((port+1))
done; done

grep -H "^RESULT" ${TAG}_r*.log | tee ${TAG}_summary.txt
```

每个后端约 5 分钟，外加启动时间。`PREFIX` 最多 4 个字符，超出会被截断。

## 5. 判断结果

- 每行 `failed` 和 `verify_fail` 都必须是 0，否则该组作废。
- 取 3 遍的中位数填表，单位 MiB/s：

| 读线程 | 8 | 16 | 32 | 64 | 128 |
|---|---:|---:|---:|---:|---:|
| 对方 URMA | 2213 | 3028 | 1967 | 1595 | 1323 |
| 对方 `ubmem` | 2953 | 4994 | 7543 | 8185 | 8267 |
| 我方 URMA RC | | | | | |
| 我方 OBMM | | | | | |

如果 OBMM 在 64、128 线程不升反降，在 128 线程压测期间抓一次热点，看是否落在 `send_notifies_lock_` 相关的 `getBatchTransferStatus` / `freeBatchID`：

```bash
perf record -g -p $(pgrep -f store_kv_bench_native | tail -1) -- sleep 10
perf report --stdio | head -60
```

## 6. 与对方仍有的差异

- 我方本地 buffer 在 DRAM，对方在 OBMM 设备上。
- 我方代码较新，含对方提到的通知锁改动。
- 对方 URMA 组是否绑 NUMA 0 无法确认，这里两个后端统一绑定，便于我方内部对比。
- `numactl` 的 NUMA 0 照搬对方；若我方 UB 设备或 OBMM 内存不在 NUMA 0，两个后端一起改，并记录下来。

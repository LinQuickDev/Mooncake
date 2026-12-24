# UB OBMM 真机测试指南（#6160）

> 仅供内部测试，只放在 `ub/obmm-review-fixes` 分支，不进社区 PR。本文命令按代码编写，尚未在真机上跑过；报错时请保留完整日志。

## 1. 测什么

| 部分 | 目的 | 工具 | 是否需要 master |
|---|---|---|---|
| 性能（第 4 节） | 对比 URMA 和 OBMM 的吞吐、延迟、CPU 占用 | `ub_backend_bench` | 不需要 |
| 功能（第 5 节） | 读写校验、设备独占 | `store_kv_bench.py` | 需要 |
| 故障（第 6 节） | 重启、unexport、断电时 B 不崩、数据不错 | `ub_backend_bench`；F3 另用 `store_kv_bench.py` | 仅 F3b 需要 |

建议顺序：单测 → 性能 → 功能 → 故障。故障测试可能让内核崩溃，放最后。

**代码分支**：`LinQuickDev/Mooncake` 的 `ub/obmm-review-fixes`。两台机器必须用同一个提交编译，不能和旧版混跑（地址格式已变）。该仓库是公开的，不要把机器名、IP、日志提交进去。

## 2. 准备

约定：**A 机提供内存，B 机发起读写。** 下文 `<...>` 都要替换成实际值。

| 占位符 | 含义 |
|---|---|
| `<A_IP>` / `<B_IP>` | 两台机器的 IP |
| `<UB设备名>` | URMA 设备名，两台机器可能不同 |
| `<A导出>` / `<B导出>` | 各自导出的 OBMM 设备编号 |
| `<A的镜像>` | A 的导出设备在 B 上对应的镜像设备编号 |

检查清单：

- [ ] A、B 各有一个已导出的 OBMM 设备，B 上有 A 设备的镜像。程序不会创建设备。
- [ ] A 的导出设备大于 1 GiB，并留余量，设备前 4 KiB 被程序占用。Store 的 local buffer 在普通内存里，不占导出设备。
- [ ] 当前用户对这些设备有读写权限。
- [ ] 导出设备没有被其他进程占用。一个导出设备同一时间只能给一个进程用。
- [ ] B 机有 2 GiB 以上空闲内存。
- [ ] 两台机器网络互通，防火墙放行程序打印的端口。

## 3. 编译和单测（A、B 都做）

```bash
git fetch origin
git checkout ub/obmm-review-fixes && git pull origin ub/obmm-review-fixes
git submodule update --init --recursive
git rev-parse HEAD        # 两台必须一致，记到测试记录里

mkdir -p build && cd build
cmake .. -DUSE_UB=ON -DBUILD_UNIT_TESTS=ON -DCMAKE_BUILD_TYPE=RelWithDebInfo
make -j$(nproc)
./mooncake-transfer-engine/tests/ub_obmm_unit_test
```

期望：50 个单测全部通过。单测用普通文件模拟设备，不碰真实设备。

第 5、6 节还需要按平时的方式安装 Python 包。

## 4. 性能测试

直接运行程序即可，不用重启机器，也不用启动 `mooncake_master`。以下命令都在 `build/mooncake-transfer-engine/tests` 目录执行。

### 4.1 URMA

```bash
# A 机：保持运行，等它打印 TARGET READY，记下 segment=IP:端口
unset MC_UB_BACKEND
./ub_backend_bench --mode=target \
  --local_server_name=<A_IP>:12001 --device_name=<UB设备名>

# B 机
unset MC_UB_BACKEND
./ub_backend_bench --local_server_name=<B_IP>:12002 --device_name=<UB设备名> \
  --target_server=<A打印的segment> --csv=urma.csv 2>&1 | tee urma.log
```

端口可能不是 12001，以 A 打印的为准。跑完后在 A 上按 Ctrl+C。

### 4.2 OBMM

```bash
# A 机：保持运行，记下新的 segment
export MC_UB_BACKEND=obmm
export MC_UB_OBMM_DEV_PATH=/dev/obmm_shmdev<A导出>
./ub_backend_bench --mode=target --local_server_name=<A_IP>:12001

# B 机
export MC_UB_BACKEND=obmm
export MC_UB_OBMM_DEV_PATH=/dev/obmm_shmdev<B导出>
export MC_UB_OBMM_PEER_MAP="<A_IP>:/dev/obmm_shmdev<A导出>=/dev/obmm_shmdev<A的镜像>"

# 第一遍：默认配置（4 个拷贝线程）
./ub_backend_bench --local_server_name=<B_IP>:12002 \
  --target_server=<A新打印的segment> --csv=obmm.csv 2>&1 | tee obmm.log

# 第二遍：关闭拷贝线程池，A 不用重启
MC_UB_OBMM_COPY_THREADS=1 ./ub_backend_bench --local_server_name=<B_IP>:12002 \
  --target_server=<A新打印的segment> --csv=obmm_ct1.csv 2>&1 | tee obmm_ct1.log
```

`MC_UB_OBMM_PEER_MAP` 里的 IP 必须和 A 打印的 segment 中的 IP 一致。

跑两遍的原因：默认配置下，1 MiB 及以上的拷贝共用一个线程池，一次只处理一个请求，多线程时要排队。第二遍用来确认这是不是瓶颈。

### 4.3 怎样算跑完

- 每条命令默认测 42 组，每组 5 秒，约 4 分钟，三条共约 12 分钟。
- 看到 `ALL CASES DONE` 才算完整跑完。
- 默认配置有 6 组打印 `SKIP`，因为所需内存超过 1 GiB，属正常。
- 每组计时前会写入并读回校验。出现 `data mismatch` 或 `FAIL` 时程序立即退出，这属于严重问题，请保留日志。

### 4.4 结果怎么看

| 列 | 含义 |
|---|---|
| `backend` | 实际测的后端，先核对这一列 |
| `op` / `size` / `threads` | 读或写、单个请求字节数、线程数 |
| `batch` | 一次提交多少个请求，64 就是"合批" |
| `batches_done` / `seconds` | 完成的批次数、实际耗时 |
| `MiB_per_s` / `requests_per_s` | 吞吐、每秒请求数 |
| `avg_us` / `p50_us` / `p99_us` | **每批**的延迟，不是每个请求的延迟 |
| `cpu_cores` | B 机程序平均占用的 CPU 核数，不含 A 机 |

- 只比较 `op`、`size`、`threads`、`batch` 都相同的行。
- URMA 等待完成时默认忙等，也会占满 CPU，所以 `cpu_cores` 不代表它的最低开销。要看低 CPU 的情况，可加 `--poll_sleep_us=50` 另测一遍，延迟会变高。
- 结果不能直接和 RFC #5874 的表比较，那张表经过 Store，这里只测传输层。

### 4.5 常用参数

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--ops` | `read,write` | 测试的操作 |
| `--sizes` | `4096,65536,1048576,8388608` | 请求大小（字节） |
| `--threads` | `1,8,32` | 线程数 |
| `--batches` | `1,64` | 每次提交的请求数 |
| `--seconds` | `5` | 每组时长 |
| `--pool_mb` | `1024` | A 机内存大小，**A、B 必须相同**；B 会占用两倍 |

先快速试跑可加 `--seconds=1 --threads=1 --sizes=4096`。正式数据建议每条命令跑 3 遍，用不同的 CSV 文件名，以免覆盖。

### 4.6 跨节点写后可见性（单独运行，不计性能）

先确认两端均为 NC 且创建共享内存时已禁用写接力；记录配置依据。沿用 4.2 的环境变量，停止旧 target。两端通知端口要双向可达。以下 A 是目标机，B 是写入机。替换尖括号参数。

```bash
# A：启动后 120 秒内启动 B
./ub_backend_bench --mode=target --local_server_name=<A_IP>:12001 \
  --pool_mb=16 --sizes=8388608 --visibility_rounds=1000 --timeout_seconds=120

# B：一次提交一个 8 MiB 请求，由拷贝线程池分段写入
MC_UB_OBMM_COPY_THREADS=4 MC_UB_OBMM_PARALLEL_THRESHOLD=1048576 \
  ./ub_backend_bench --local_server_name=<B_IP>:12002 --target_server=<A新打印的segment> \
  --pool_mb=16 --sizes=8388608 --visibility_rounds=1000 --timeout_seconds=120
```

B 每轮更换数据，WRITE 完成后立即发通知。A 收到通知后直接比较本机导出区的全部字节，不重试；校验后才回执，B 收到后才能覆盖。两端均打印 VISIBILITY PASS 才通过，随后 Ctrl+C 停止 A。超时、内容不符或异常退出均需保留双方日志。重启两端，用 1 个拷贝线程做对照；另用两端同设 --sizes=4096 测小块。测试只能发现部分可见性问题，不验证第三方读取，也不能证明硬件保序。

## 5. 功能测试

先停掉第 4 节的程序，释放设备。

**A 机：**

```bash
mooncake_master --enable_http_metadata_server=true \
  --http_metadata_server_host=0.0.0.0 --http_metadata_server_port=8080 &

export MC_UB_BACKEND=obmm
export MC_UB_OBMM_DEV_PATH=/dev/obmm_shmdev<A导出>
cat > holder.py <<'EOF'
import sys, time
from mooncake.store import MooncakeDistributedStore
ip, dev, port = sys.argv[1:4]
s = MooncakeDistributedStore()
rc = s.setup(f"{ip}:{port}", f"http://{ip}:8080/metadata",
             1 << 30, 64 << 20, "ub", dev, f"{ip}:50051")
print("setup:", rc, flush=True)
if rc:
    sys.exit(1)
time.sleep(10**6)
EOF
python3 holder.py <A_IP> <UB设备名> 50071     # 期望打印 setup: 0
```

**B 机**（在 Mooncake 仓库根目录）：

```bash
export MC_UB_BACKEND=obmm
export MC_UB_OBMM_DEV_PATH=/dev/obmm_shmdev<B导出>
export MC_UB_OBMM_PEER_MAP="<A_IP>:/dev/obmm_shmdev<A导出>=/dev/obmm_shmdev<A的镜像>"
run() {
  python3 mooncake-store/benchmarks/store_kv_bench.py \
    --local-hostname <B_IP>:50072 --metadata-server http://<A_IP>:8080/metadata \
    --master-server <A_IP>:50051 --protocol ub --device-name <UB设备名> \
    --global-segment-size 0 --local-buffer-size 268435456 --io-api zcopy \
    --value-size 1048576 --key-prefix t$(date +%s) "$@"
  echo "exit=$?"
}
```

| # | 场景 | 操作 | 期望 |
|---|---|---|---|
| F1 | 基本读写 | B：`run --scenario verify_write --nr-objects 256` | `exit=0`，校验失败为 0 |
| F2 | 抢占设备 | A 另开窗口，设同样的环境变量，运行 `python3 holder.py <A_IP> <UB设备名> 50073` | 第二个报错退出；第一个不受影响，再跑 F1 仍通过 |

## 6. 故障测试

> **可能导致内核崩溃，A、B 两台都有风险。** 只用能随时重启、没有别人在用的机器，并先保存好前面的结果。

### 6.1 传输过程中制造故障（F3a、F4、F5）

用压测程序持续读写，保证故障发生时 B 正在访问 A 的内存，不需要 master。先停掉第 5 节的程序。

```bash
# A 机：按 4.2 节启动 OBMM 的 target，记下 segment 和进程号
pgrep -f ub_backend_bench

# B 机：环境变量同 4.2 节。读、写各做一遍，把 read 换成 write
./ub_backend_bench --local_server_name=<B_IP>:12002 --target_server=<A打印的segment> \
  --ops=read --sizes=1048576 --threads=8 --batches=1 --seconds=120 > fault.log 2>&1
echo "exit=$?"
```

B 启动约 10 秒后，在 A 上制造故障。每做完一项都要重新启动 A 的 target，并用新的 segment。

| # | 场景 | 在 A 上操作 | 期望 |
|---|---|---|---|
| F3a | 重启 | `kill -9` 掉 target，再用原命令启动 | B 打印 `FAIL`，`exit=1` |
| F4 | unexport | `kill -9` 掉 target，马上执行 `obmm_unexport` | B 打印 `FAIL`，`exit=1` |
| F5 | 断电 | 直接断电 | B 打印 `FAIL`，`exit=1` |

| B 的结果 | 含义 |
|---|---|
| `exit=1` 且有 `FAIL` | 通过：传输报失败，进程没有崩 |
| `exit=135` | 不通过：被 SIGBUS 杀掉，保护没有生效 |
| `exit=0` | 没测到：故障没有影响传输，确认操作时间后重做 |
| 卡住超过 3 分钟 | 不通过：记录现象，用 `gdb -p <进程号> -batch -ex "thread apply all bt"` 保存堆栈 |
| B 机死机或重启 | 内核崩溃：保存 `dmesg` 或 kdump，这本身就是需要的结论 |

- 只 kill、还没重启或 unexport 时，B 可能继续正常读写。这不算错，因为设备内存还在。
- 如果 `obmm_unexport` 因为设备正在使用而被拒绝，记下返回的错误，这也是有用的结论。

### 6.2 重启后的数据校验（F3b）

压测程序计时阶段不校验数据，所以重启场景要再用 Store 验证一次。按第 5 节启动 A，然后在 B 上执行：

```bash
run --scenario mixed_rw --runtime 180 --verify --nr-objects 256 --write-objects 100000
```

跑起来后，在 A 上 `kill -9` 掉 `holder.py`，再用原命令启动。期望：可以有请求失败，但**校验失败必须为 0**；B 不崩；之后新写入能恢复。`exit=135` 或 `-7` 表示被 SIGBUS 杀掉。

## 7. 常见报错

| 日志关键字 | 可能原因和处理 |
|---|---|
| `target ... is unknown or has no registered memory` | A 没启动，或 `--target_server` 不是 A 最新打印的 segment |
| `Address not registered by any device(s)` | 测 URMA 时没找到 UB 设备。检查 `--device_name` 和 `/sys/class/ubcore` |
| `uses UB backend '...', which this transport does not run` | A、B 的 `MC_UB_BACKEND` 不一致 |
| `cannot determine the size of` | 无法识别设备大小，设置 `MC_UB_OBMM_DEV_SIZE`（字节） |
| `has no free range of` | 导出设备太小；性能测试可在两端同时减小 `--pool_mb` |
| `cannot export` | 看同一行后面的原因，常见的是设备已被其他进程占用 |
| `malformed entry` | `MC_UB_OBMM_PEER_MAP` 格式错误，应为 `IP:/dev/A设备=/dev/镜像` |
| `is not in an OBMM buffer of segment ... reachable from this host` | `MC_UB_OBMM_PEER_MAP` 的 IP 或设备编号不对，或缺少镜像 |
| `no longer shows the device exported by segment` | A 重启过，或镜像映射到了别的设备。F3 中短暂出现属正常 |

## 8. 测试记录

| 项目 | A 机 | B 机 |
|---|---|---|
| 提交号 | | |
| CPU 型号 / 核数 | | |
| 内核版本（`uname -r`） | | |
| UB 设备 | | |
| OBMM 设备及大小 | | |

| 测试 | 结果（通过/失败） | 备注 |
|---|---|---|
| 单测（A / B） | | |
| 性能：URMA | | |
| 性能：OBMM 默认 | | |
| 性能：OBMM `COPY_THREADS=1` | | |
| F1 基本读写 | | |
| F2 抢占设备 | | |
| F3a 传输中重启（读 / 写） | | |
| F3b 重启后数据校验 | | |
| F4 传输中 unexport（读 / 写） | | |
| F5 传输中断电（读 / 写） | | |

需要收集：

- `urma.csv`、`obmm.csv`、`obmm_ct1.csv` 和对应的 `.log`
- F1～F5 的终端输出，包括 `exit=` 的值，以及 `fault.log`（每项另存，避免覆盖）和 B 端含 `ObmmContext` 的日志
- F4、F5 两台机器的 `dmesg`

## 9. 测完之后

- 修复代码经确认后，更新到 PR 分支 `ub/obmm-backend`。
- 以下内容**不进 PR**，更新时排除对应的提交：
  - 压测程序：提交 `8dc103196`，含 `ub_backend_bench.cpp` 和对应的 CMake 改动。
  - 本文档：`mooncake-transfer-engine/tests/ub_obmm_test_guide.md`，单独一个提交。

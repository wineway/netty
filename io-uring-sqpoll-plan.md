<!--
Copyright 2026 The Netty Project

The Netty Project licenses this file to you under the Apache License,
version 2.0 (the "License"); you may not use this file except in compliance
with the License. You may obtain a copy of the License at:

  https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
License for the specific language governing permissions and limitations
under the License.
-->

# Netty 4.2 SQPOLL 支持计划（复审版）

讨论草案

**复审结论：保留已选的公开 API 和回退策略，修改队列满、超时和关闭的实现。** 上版计划有三个会直接影响正确性的缺口。

| 优先级 | 上版计划的缺口 | 修订 |
|---|---|---|
| P0 | `SQ_WAIT` 只保证满队列腾出至少一个槽。已有一个空槽时它可以立即返回。当前配置还允许 `ringSize=1`，因此关闭时等待两个槽可能空转或永远无法满足。 | SQPOLL 关闭路径只提交一个带 `IOSQE_IO_DRAIN` 的 NOP，把 200 ms 作为等待 CQE 的系统调用参数。[单槽关闭流程](#sqpoll-final-drain) · [SQ_WAIT 语义](https://man7.org/linux/man-pages/man3/io_uring_sqring_wait.3.html) |
| P0 | “提交失败就释放资源”缺少关键边界。tail 一旦发布，SQ 线程就可能读到操作，即使随后的唤醒或等待系统调用报错。此时回滚 tail、重新入队或提前释放内存都有风险。 | 以 **tail 发布**作为所有权转移点。发布前可以撤销，发布后按在途操作处理。SQPOLL 下 `submit()` 的返回值不能证明内核已经消费了多少项。[liburing 提交语义](https://man7.org/linux/man-pages/man3/io_uring_submit.3.html) |
| P1 | 上版只点出了关闭时的 linked SQE。UDP 批量接收也会根据 `remaining()` 决定一组 hard-linked `recvmsg` 的长度。容量计算错误会拆散链，改变接收和关闭行为。 | 用实际可用槽位限制 UDP 批大小，整条链写好后一次发布，并复用已有 hardlink 回归测试。[UDP 提交路径](transport-classes-io_uring/src/main/java/io/netty/channel/uring/IoUringDatagramChannel.java#L479) |

## 开发要求

- 只在实现 SQPOLL 功能所必需时修改现有代码，避免顺带重构、改名或调整格式。
- 编码风格以同一模块中处理同类操作的现有代码为准，沿用其命名、控制流程和错误处理方式。
- 防御性代码的程度与现有同类路径保持一致。新增校验或保护分支应对应 SQPOLL 引入的具体条件。

## 1. 配置、探测与回退

- 在 `IoUringIoHandlerConfig` 增加 `setSqPoll(boolean)` 和 `setSqPollIdleMillis(int)`，配置快照复制两个值。默认关闭，idle 接受非负毫秒值，`0` 交给内核选择默认值。Javadoc 说明每个启用的 ring 会占用一个内核轮询线程。首版由内核调度 CPU。
- 复用现有普通探测 ring 读取 `IORING_FEAT_SQPOLL_NONFIXED` 和 `IORING_FEAT_EXT_ARG`。前者用于 Netty 的普通 socket fd，后者用于下面的限时等待。两者均在上游 Linux 5.11 引入，按实际 feature bit 判断。仅在显式开启时尝试创建 SQPOLL ring，保留 `R_DISABLED` 和现有 `singleIssuer` 配置，去掉与 SQPOLL 冲突的 `DEFER_TASKRUN`、`TASKRUN_FLAG`。[内核 feature 定义](https://man7.org/linux/man-pages/man2/io_uring_setup.2.html) · [内核 flags 校验](https://github.com/torvalds/linux/blob/master/io_uring/io_uring.c)
- 缺少所需 feature 时直接选普通模式。实际 SQPOLL **setup syscall** 返回 `EPERM`、`EACCES`、`EINVAL` 或 `EOPNOTSUPP` 时，使用原配置重新计算普通 flags，重试一次。JNI 保留结构化 errno。普通 ring 成功后记录回退原因；两次均失败则报告普通 ring 错误并附首次错误。`ENOMEM`、mmap、注册和运行期错误直接向上传递。后续所有行为取决于 ring 的实际模式。

## 2. 提交与内存所有权

- `SubmissionQueue` 区分本地 tail、已发布 tail 和内核 head。待发布数决定是否 flush，`ringEntries - (localTail - kernelHead)` 决定可写槽位。容量不足时刷新 head，满时发布并按需唤醒，再用 `SQ_WAIT` 等到至少一个槽后重新检查。覆盖自动 flush、UDP 容量查询和 32 位计数器回绕。
- SQPOLL 提交依次执行 **release 发布 tail → `VarHandle.fullFence()` → 读取 `NEED_WAKEUP`**。活跃轮询时跳过纯提交 syscall。需要唤醒、等待 CQE 或处理 CQ overflow 时才 enter，并复用现有 registered-ring fd 和适用的 enter flags。SQPOLL 的 wake/wait 使用 `to_submit=0`，绕开普通模式的部分提交重试循环。[liburing 参考实现](https://github.com/axboe/liburing/blob/liburing-2.9/src/queue.c)
- SQPOLL 下，复用 stream channel 当前只允许一个主写批次在途的约束，让该批次持有 gathering write、TCP Fast Open 或 `sendmsg_zc` 使用的 `iovec`，直到主 CQE。零拷贝 payload 按现有通知 CQE 规则释放。取消请求完成时继续等待原操作的完成事件。普通模式沿用 handler 的共享 `iovec`。在公开的 `IoUringIoOps` 文档中写明自定义操作传入裸地址时的生命周期。[现有写批次状态](transport-classes-io_uring/src/main/java/io/netty/channel/uring/AbstractIoUringChannel.java#L522)

## 3. 限时等待与关闭

- SQPOLL 的 event-loop deadline 使用 `GETEVENTS | EXT_ARG`，由 JNI 在本次调用栈上构造 `__kernel_timespec`。这样连续 deadline 不再共享一个由异步 SQE 引用的地址，也无需为每次 timeout 分配 token。将 `-ETIME` 作为正常到期处理；遇到 `EINTR` 按原 deadline 计算剩余时间。[io_uring_enter(2)](https://man7.org/linux/man-pages/man2/io_uring_enter.2.html)

<a id="sqpoll-final-drain"></a>

### SQPOLL 的单槽关闭流程

现有 `destroy()` 在 `drainEventFd()` 之后提交两条相连的 SQE。第一条是带 `IOSQE_IO_DRAIN | IOSQE_IO_LINK` 的 NOP，它等排在前面的请求完成。第二条是 `IORING_OP_LINK_TIMEOUT`，到期后内核尝试取消前一条 NOP。两条必须在同一批提交。SQPOLL 分支把期限放进 `io_uring_enter` 的参数，两步分别由一个 SQ 槽和一次限时等待承担。普通 ring（含初始化回退）沿用现有路径。[现有 destroy()](transport-classes-io_uring/src/main/java/io/netty/channel/uring/IoUringIoHandler.java#L448) · [内核操作语义](https://man7.org/linux/man-pages/man2/io_uring_enter.2.html)

1. **先收束在途工作。** 保留 `prepareToDestroy()` 关闭各 handle 的步骤，让关闭所需的取消请求排在最终 NOP 前面。进入 `destroy()` 后先执行 `drainEventFd()`。如果已提交 eventfd read，就处理到它自己的 CQE，且关闭期间不再重挂这个 read。这样内核完成对 eventfd 缓冲区的写入后，Java 才可能释放它。准备阶段可以执行多次，其 NOP 使用的 `RINGFD_TOKEN` 要与最终 NOP 区分。[eventfd 处理](transport-classes-io_uring/src/main/java/io/netty/channel/uring/IoUringIoHandler.java#L479)
2. **取得一个 SQ 槽。** 如果全部槽位都在使用，先发布已有的 SQE，以 acquire 语义重新读取内核 head。仍满时按需唤醒 SQ 线程，用 `IORING_ENTER_SQ_WAIT` 等它消费至少一项，返回后再检查 head。只剩一个空槽时即可继续。`SQ_WAIT` 等的是提交空间，即使刚被消费的网络请求仍在等待数据，也能让出 SQ 槽。[SQ_WAIT 手册](https://man7.org/linux/man-pages/man3/io_uring_sqring_wait.3.html)
3. **发布一次最终 NOP。** 从 `pendingOps.nextToken()` 取一个唯一 token，在 handler 中记录它，写入 `opcode=IORING_OP_NOP`、`flags=IOSQE_IO_DRAIN`、`user_data=该 token`。紧接着在发布 tail 前用 `System.nanoTime()` 记下 200 ms 的截止点，按第 2 节的顺序发布并在需要时唤醒 SQ 线程。此后所有重试都针对等待或唤醒；重复入队会产生第二个 drain。200 ms 是此次最终 drain 的等待预算，取槽、之前的 eventfd 收尾和之后的安全回收各有自己的完成条件。[token 分配](transport-classes-io_uring/src/main/java/io/netty/channel/uring/PendingOpMap.java#L46)
4. **按 token 等待。** 先处理已有 CQE，并沿用 CQ overflow 处理。让 `handle(...)` 在普通 token 分派前匹配最终 NOP：只有对应 CQE 且 `res == 0` 才记录 drain 成功；对应的负结果记录为失败。其他 CQE 正常分派，包括准备阶段的 NOP、socket 完成和零拷贝通知。若仍在等待且有剩余时间，调用下表所示接口；每次返回后重复检查 CQ 和截止点。[完成分派入口](transport-classes-io_uring/src/main/java/io/netty/channel/uring/IoUringIoHandler.java#L290)

| 限时 `io_uring_enter` 参数 | 取值与原因 |
|---|---|
| `fd`、`to_submit`、`min_complete` | 使用当前 `enterRingFd`，传 `0, 1`。SQE 已发布，等待任意一个 CQE 可读，再由 Java 核对 token。 |
| `flags` | `IORING_ENTER_GETEVENTS \| IORING_ENTER_EXT_ARG` 加当前 ring 适用的 enter flags。若用已注册的 ring fd 索引，保留 `IORING_ENTER_REGISTERED_RING`。 |
| `arg`、`argsz` | JNI 在栈上将 `io_uring_getevents_arg` 清零，以剩余纳秒构造 `__kernel_timespec`，让 `arg.ts` 指向它。系统调用的最后两个参数传 `&arg, sizeof(arg)`。现有 syscall 封装把最后一个参数固定为信号掩码大小，需要为扩展参数提供相应入口。[现有 syscall 封装](transport-native-io_uring/src/main/c/syscall.c#L38) · [EXT_ARG 接口](https://man7.org/linux/man-pages/man2/io_uring_setup.2.html) |

**返回和资源回收。** `enter` 返回成功时检查 CQ；`-EINTR` 时按同一截止点重算剩余时间（现有 JNI 会自动重试，限时入口须把中断交回上述循环）。遇到 `-ETIME` 或剩余时间耗尽，再做一次非阻塞 CQ 检查，以处理与超时同时到达的 NOP。仍未见目标 CQE 就结束这次限时等待，保留在途状态，允许接收迟到的 CQE。其他系统调用错误记录 errno 并进入错误清理，已经发布的 NOP 仍按在途处理。[现有 JNI 中断处理](transport-native-io_uring/src/main/c/netty_io_uring_native.c#L189)

超时只表明这次等待结束，内核仍可能执行 NOP 以及它之前的 I/O。关闭阶段必须先发出会解除长期挂起操作的取消请求，避免让一个读请求一直等数据、而取消它的请求又排在 drain 后面。之后继续处理原请求的完成事件：取消请求的 CQE 只报告取消尝试的结果，多次完成的请求要等最后一个 CQE，零拷贝发送若承诺了通知则要收到通知才能释放 payload。处理 NOP 之后通过回调产生的清理工作也要单独结算。等仍由内核引用的资源都可安全释放，再注销 buffer ring、执行 `completeRingClose()`。因此，整个 `destroy()` 可能超过 200 ms。[现有终态 CQE 计数](transport-classes-io_uring/src/main/java/io/netty/channel/uring/IoUringIoHandler.java#L695) · [现有资源关闭顺序](transport-classes-io_uring/src/main/java/io/netty/channel/uring/IoUringIoHandler.java#L466)

**单槽示例。** 容量为 1，唯一的槽里已有一条正在发布的取消请求。SQ 线程取走它后，head 前进，Netty 就能在同一个槽写入最终 NOP。假设第一个到达的 CQE 属于取消请求，Netty 会处理它，再用剩余预算等待；若随后收到最终 NOP 的成功 CQE，就结束 drain 等待。整个过程中只提交一条最终 NOP，定时等待本身占用零个 SQ 槽。

## 4. 验收

- **确定性测试**覆盖配置快照、回退错误分类、两次 setup 均失败、tail 发布后 enter 失败、队列恰满与只剩一槽、计数器回绕。验证发布后没有重复 SQE 或提前复用内存。
- **关闭路径回归**覆盖单槽已满后发布一次最终 NOP、重复 `prepareToDestroy()` 产生的旧 NOP 先完成、无关 CQE 或 `-EINTR` 多次返回、目标 CQE 在超时边界或超时后到达，以及 NOP 返回负结果。验证剩余预算逐次重算、只有匹配 token 的成功 CQE 能标记 drain 成功、迟到 CQE 不触发二次释放。针对取消和零拷贝分别检查实际资源引用，以可控的事件顺序验证，无需断言墙钟耗时恰为 200 ms。[现有 eventfd 关闭回归测试](transport-native-io_uring/src/test/java/io/netty/channel/uring/IoUringIoHandlerTest.java#L168)
- **真实内核测试**在支持 SQPOLL 的 Linux 主机上断言 handler 的实际模式。用 `ringSize=1/2/4` 验证关闭和连续提交；观察到 `NEED_WAKEUP` 后提交首个请求；覆盖 UDP hardlink、多通道 gathering write、零拷贝通知、跨线程 eventfd 唤醒和 `singleIssuer=false` 的线程迁移。回退环境单独验证普通 socket I/O，不能计作 SQPOLL 测试通过。
- **构建与性能**运行两个 io_uring 模块的 Maven 测试、`-Pleak` 检查及 `./mvnw verify -DskipTests`。在 `microbench` 用同一 loopback 负载对比开关，分别报告持续批量写与间歇请求的吞吐、延迟、`io_uring_enter` 次数和包含 SQ 线程的 CPU 消耗。基准启动时也断言实际模式，避免测到两组普通 ring。

## 5. 实现与验证进度

`4.2` 工作区已实现配置、setup 回退、SQ 发布与唤醒、每通道写入用的 `iovec`，以及带限时等待的单槽关闭流程。配置入口见 [IoUringIoHandlerConfig](transport-classes-io_uring/src/main/java/io/netty/channel/uring/IoUringIoHandlerConfig.java)，关闭实现见 [IoUringIoHandler](transport-classes-io_uring/src/main/java/io/netty/channel/uring/IoUringIoHandler.java)。

[SqPollTest](transport-native-io_uring/src/test/java/io/netty/channel/uring/SqPollTest.java) 中已实际通过的用例覆盖配置默认值与校验、已发布和已消费位置在计数器回绕时的区分、最后一个空槽提交 drain，以及唤醒失败后重试。真实 ring 用例还覆盖回退后的 UDP 收发、两次 setup 失败、限时等待到期后收到原 drain 的 CQE，以及容量为 1、2、4 时的 SQ 线程唤醒和连续提交。

运行 Maven `-pl microbench -am verify -DskipTests` 已通过，包含 Java、JNI、JMH 编译、Checkstyle 和 Revapi。两组 io_uring 模块测试中，classes 模块的 22 个测试通过。native 模块的新增用例 4 个通过、6 个跳过；该模块全套测试另有 9 个现有 socket 或文件传输用例在初始化普通 ring 时出错。泄漏检查脚本未在该次测试日志中发现泄漏。

本次运行环境的内核启用了 io_uring，`kernel.io_uring_disabled=0`。沙箱中的 `io_uring_setup` 返回 `EPERM`，沙箱外同一容器中返回 `ENOSYS`。真实 SQPOLL 行为、吞吐、延迟、系统调用次数和包含 SQ 线程的 CPU 消耗仍待在可创建 ring 的 Linux 主机上实测。[JMH loopback 基准](microbench/src/main/java/io/netty/channel/uring/IoUringSqPollBenchmark.java)

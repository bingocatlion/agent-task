# Linux 与 Windows RF3 发布验收

Linux 单机运行每库三个独立容器，承担双库容量和故障恢复验收。Windows Docker Desktop 运行同一候选的每库三个独立 Linux 容器，验收运行、兼容和故障恢复。两个环境使用同一个 Linux amd64 Execution、Runner 与控制制品摘要，记录版本、镜像、容器身份、独立数据卷和测试网络。

| 验收 | Linux | Windows |
| --- | --- | --- |
| 原生 Execution 和 Runner，认证 TLS，三成员持久 RF3 | 必须 | 必须 |
| 真实派发、同键重放、原 Runner 结算 | 必须 | 必须 |
| 四轮 A/B/B/A，每轮 100 项，并发 20，24 项独立预热 | 容量验收 | 可用于回归 |
| MongoDB 新派发与重放服务端 p95 < 100 ms | 发布门槛 | 诊断观察 |
| ScyllaDB 新派发与重放服务端 p95 < 150 ms、p99 < 200 ms | 发布门槛 | 诊断观察 |
| 三成员→两成员→失去多数派→原三成员，原 Runner 恢复、撤权、清理 | 必须 | 必须 |

Linux 恢复复用完成容量四轮的原 Runner，候选 Writer 从故障前保持到恢复完成。多数派失效时四类请求须收到结构化 HTTP 503。保留 MongoDB 45 秒和 ScyllaDB 8 秒的原拒绝时限。复员后核对 400 个独立派发及 1 个探针，保留旧派发键、原 Run ID 和 Runner 结算凭证。关闭时检查 Runner 退出、凭证撤销和本轮归属资源清理。

正式发布同时要求同一候选的 Platform **105/105** 项和实际 Go 语句覆盖率 **≥84.8%**。逐轮性能门槛使用 Execution 服务端计时，客户端往返另列。单机三容器验证范围是容器和多数派故障，历史物理三机回执继续提供对应环境的证据。

首轮集成候选为 `a2e1f4af56d745f7a2be6047e72d98ddafe2cdce`。同提交 Platform 已启动。未插桩原生归档来自构建制品 `18458355736`，两个后端及两个环境按此制品复验。 [同提交 Platform](https://github.com/bingocatlion/agent-task/actions/runs/53278042487) [冻结制品与 Linux 性能对照](https://github.com/bingocatlion/agent-task/actions/runs/53278435555) [Linux 四轮原 Runner 故障恢复](https://github.com/bingocatlion/agent-task/actions/runs/53279379400)

a2e1f4af 的 Platform 有 103/105 项通过。覆盖率门槛和所依赖的总检查失败，因为 ScyllaDB 新增三协调节点回归未纳入 Platform 分片。已为 store-3 指定真实三节点拓扑并收录该用例。Linux ScyllaDB 首次恢复已验证两成员降级时读取 400 项。进入少数派阶段后进程身份采集失败，已按归属清理。复验先保存四轮原件，再核对少数派拒绝及进程连续性。修正后的候选 57b2dde2 重新冻结原生制品并运行 Platform、Linux 双库容量与恢复，Windows 串行复验同一制品。 [覆盖分片修正](https://github.com/bingocatlion/agent-task/commit/57b2dde283822886a277f4448516f543be220168) [新版 Platform](https://github.com/bingocatlion/agent-task/actions/runs/53283808269) [新版 Linux 容量与恢复](https://github.com/bingocatlion/agent-task/actions/runs/53284242927)

已核对候选 57b2dde2 的冻结 Linux amd64 制品。构建制品为 18459599816，Execution 和 Runner 的内嵌提交、源码树和二进制摘要均已复核。正式 Linux 和 Windows 复验使用这同一归档。 [冻结制品回执](mantis-57b2dde2-linux-amd64-release-build.json)

a2e1f4af 的 Windows ScyllaDB 运行与恢复已通过。原 Runner 完成 400 项派发及 24 项独立预热。多数派丢失时四类请求拒绝，原成员复员后核对 401 项结算、凭证撤销、4 个容器、4 个卷、1 个网络和两份暂存制品清理。 [Windows ScyllaDB 回执](mantis-a2e1f4af-windows-scylladb-compatibility-recovery.json)

57b2dde2 的 Linux MongoDB 完成四轮容量和故障恢复。候选新派发服务端 p95 为 **57.674、54.261 ms**，同键重放为 **37.116、28.827 ms**。失去多数派后核对四类拒绝、复员后 401 项原 Runner 结算、撤权和按归属清理。同候选的 Linux ScyllaDB 新派发 p95/p99 为 **128.784/132.120、115.253/134.513 ms**，两轮重放也达标。原进程在少数派拒绝探针前后均有证据。三成员重新启动后缺少原进程的身份回执，恢复仍开放，按归属清理通过。 [Linux MongoDB 回执](mantis-57b2dde2-linux-mongodb-capacity-recovery.json) [Linux ScyllaDB 诊断](mantis-57b2dde2-linux-scylladb-recovery-diagnostic.json)

57b2dde2 的 Platform 复算确认 222 项 ScyllaDB 存储测试和 15 项 HTTP 测试均已分配，store-3 的两项 RF3 真库测试通过。汇总器中的旧名单仍使整仓止于 **103/105**。31e49d67 使分片和汇总读取同一清单，缺少 RF3、拓扑不符、测试分配变更的校验均能拒绝。同提交 Platform、未插桩构建和 Linux 双库四轮复验已启动。Windows 将串行使用同一新制品。 [Platform](https://github.com/bingocatlion/agent-task/actions/runs/53288426006) [冻结构建](https://github.com/bingocatlion/agent-task/actions/runs/53288777115) [Linux 容量与恢复](https://github.com/bingocatlion/agent-task/actions/runs/53289654647)

31e49d67 的冻结制品 **18463145301** 已核对 Linux amd64 Execution、Runner 和归档摘要。首个 Linux 复验作业在检查制品元数据时遇到 jq 语法错误，未启动数据库。修复后仍使用该冻结制品复验；Windows MongoDB 三容器开始启动。 [冻结制品回执](mantis-31e49d67-linux-amd64-release-build.json) [修复后的 Linux 复验](https://github.com/bingocatlion/agent-task/actions/runs/53290579931)

修正后的汇总器已使用 57b2dde2 全套已归档真库和 Go 覆盖制品完成独立复算。核对 1,405 个源文件的逐块和逐文件计数，Go 语句覆盖率为 **147,829 / 174,197（84.8631%）**。复算通过覆盖门槛，31e49d67 仍需同提交 Platform 105/105。 [全量覆盖复算回执](mantis-57b2dde2-platform-full-coverage-recount.json) [独立汇总作业](https://github.com/bingocatlion/agent-task/actions/runs/53290369541)

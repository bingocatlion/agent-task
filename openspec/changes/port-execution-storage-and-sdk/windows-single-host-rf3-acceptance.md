# Windows 单机三容器 RF3 运行与恢复记录

**当前口径。** Linux 三容器承担正式容量和恢复。Windows 三容器保留运行、兼容和恢复，历史容量数据用于定位性能。两边绑定同一集成制品，4.3 继续开放。 [Linux 与 Windows 发布验收范围](linux-windows-rf3-release-policy.md)

## 原 Windows 容量验收及历史对照

本轮以一台 Windows 主机上的 Docker Desktop Linux 引擎作为正式验收环境。MongoDB 和 ScyllaDB 各运行三个独立数据库容器，共用同一台宿主机。报告记录 Docker 主机身份、容器 ID、数据库成员身份和副本集或机架。三个容器的独立故障验证范围包括进程退出、选主和多数派失效。此前物理三机回执继续作为对应提交及环境的历史记录。

**当前验收进度。** OpenSpec 4.3 仍开放。`95e5272b` 的同提交 Platform 已通过 **105/105** 项，原始 Go 覆盖率为 **84.8692%**。最终 Windows 四轮容量与发布复验仍须绑定同一制品。 [Platform 回执](mantis-95e5272b-platform-coverage-53174262944-attempt-2.json)

双库正式复验登记共同制品组合，对照为 `5499a976`，候选为 `95e5272b`。两份 Linux amd64 归档与其中四个二进制已复核压缩包摘要、内包清单、ELF 架构及 Go 内嵌提交信息。候选同提交 Platform 第二次执行通过 **105/105** 项。`5499a976` 与此前 ScyllaDB 诊断对照 `014a35ca` 的 ScyllaDB 存储源码树一致，归档摘要不同。正式双库复验将使用登记的同一对归档，并采集逐库容量、原 Runner 恢复与归属清理回执。发布、恢复与清理校验器本地 **37 项**检查通过，三个真实诊断样本均被发布范围校验拒绝。 [共同制品预检回执](mantis-95e5272b-windows-rf3-common-build-pair-preflight.json)

**MongoDB Windows。** 候选两轮新派发服务端 p95 为 **98.745、106.298 ms**，同键重放为 **24.940、33.080 ms**。第二轮超过严格的 100 ms 门槛。四轮派发、3→2→1→3 恢复、原 Runner 的 401 项结算复核、撤权和归属清理已完成。首次 Windows 归因试验在第二个候选轮采样前中止，保全了 200 项结算并完成归属清理。随后一次归因试验的三个投票成员已通过认证 TLS 和多数派日志核对。真实主节点在 profiler 关闭时完成过滤器安装、校验和还原。对照首轮和首个候选轮各完成 100 项测量，均在 profiler 开启前完成。新派发服务端 p95 为 **124.542、110.512 ms**，同键重放 p95 为 **27.783、29.747 ms**。原 Runner 已结算前两轮共 **200 项**正式派发及 **18 项**预热。第二个候选轮保全 **100 项**测量，新派发服务端 p95 为 **165.967 ms**，该轮缺少结算回执。 [Windows 预检及前两轮回执](mantis-95e5272b-windows-mongodb-profiler-filter-preflight-and-unprofiled-rounds.json) [Windows 正式恢复回执](mantis-95e5272b-windows-mongodb-rf3-preverification.json) [诊断中止回执](mantis-95e5272b-windows-mongodb-runner-trace-aborted-observation.json) [诊断清理回执](mantis-95e5272b-windows-mongodb-runner-trace-abort-closure.json)

第二个候选轮成功开启 profiler，采样后已关闭并还原过滤器状态。归因汇总失败于 Writer 覆盖校验。只读复核在原夹具读到 **40 条** `mantis-execution` 记录和 **1 条**采样锚点。制品在解析连接串后覆盖 `appName`，按连接串附加的 Writer 和 Worker 标签没有出现在采样中。首个候选轮的 **57 项**新派发达到或超过 **100 ms**，仅 **1 项**记录到重试耗时。第二个候选轮的原始样本中 **40 项**记录到重试耗时，具体竞争来源仍未证实。 逐条扣除已记录的准入等待和重试耗时后，两轮候选的复算 p95 仍为 **107.622、107.538 ms**。三个成员已核实 profiler 关闭，原 Runner 已退出并撤权，按归属清理 **4 个容器、4 个卷、1 个网络**，并校验移除 **2 份**暂存归档。正式容量门槛仍开放。 [采样中止、根因及清理回执](mantis-95e5272b-windows-mongodb-profiler-post-arm-abort.json)

按原始回执摘要对齐五个未开启 profiler 的候选轮。`95e5272b` 两次首次候选轮的新派发服务端 p95 为 **98.745、110.512 ms**。较慢一轮的请求准备 p95 从 **19.355 ms** 升至 **28.430 ms**，其中工作流读取 p95 从 **3.329 ms** 升至 **9.491 ms**。事务总耗时 p95 从 **62.555 ms** 升至 **65.409 ms**。较慢轮仅 **1 项**记录到重试耗时。不同批次的分段分位数分别统计，下一轮同时核对事务前读取与重试。 [未插桩时段对照](mantis-windows-mongodb-unprofiled-dispatch-phase-comparison.json)

冻结提交 `95e5272b` 的 MongoDB Windows 复查已启动。起跑时没有其他测试容器。三个独立成员确认强制 TLS、两票多数派日志写入，未认证读取被拒绝。测量期间采样已观察到另一项测试同时消耗 CPU 并增加磁盘写入量。四轮完成 **400 项**正式派发和 **24 项**预热，候选新派发 p95 为 **83.840、109.663 ms**，同键重放 p95 为 **27.385、35.892 ms**。较慢候选轮没有事务重试，事务体 p95 为 **67.306 ms**，另一轮为 **40.124 ms**。第二候选轮开始约 2 秒后记录到同宿主机的另一项测试。该观测用于解释负载环境，未单独确认延迟归因。失去多数派时四类请求按期拒绝，恢复后核对 **401 项**原 Runner 结算，撤权和归属清理已核验。使用诊断制品 febeee38 的下一轮已在 Windows 建立独立夹具，将分别记录事务内派发预留、准备和持久化耗时。启动前的资源快照未发现其他测试容器。 [启动及并行负载回执](mantis-95e5272b-windows-mongodb-idle-recheck-startup-observation.json) [四轮及恢复回执](mantis-95e5272b-windows-mongodb-rf3-idle-recheck.json) [容量与压力观测](mantis-95e5272b-windows-mongodb-idle-recheck-capacity-checkpoint.json)

Windows MongoDB 诊断制品 febeee38 完成 A/B/B/A 四轮，原 Runner 结算 400 项派发与 24 项预热。两轮候选的新派发服务端 p95 为 **113.430、111.586 ms**，同键重放为 **31.862、28.699 ms**。每轮 100 个样本都记录到事务阶段。预留 p95 为 **3.865、4.044 ms**，准备为 **38.035、40.316 ms**，持久化为 **10.102、12.309 ms**。首个候选轮 20 个超标请求均有 Runner 写围栏冲突，第二个候选轮 23 个超标请求中有 20 个记录到项目写围栏冲突。阶段耗时按事务尝试累加。逐请求扣除已记录的重试耗时，两轮剩余服务端 p95 仍为 **100.820、100.761 ms**。失去多数派时四类请求均拒绝，服务端最慢 **10,000.966 ms**，低于 **45,000 ms** 的故障探针时限。恢复后原 Runner 结算 **401 项**，退出撤权通过。已清理本轮 4 个容器、4 个卷、1 个网络及 2 份暂存制品。正式容量门槛仍开放。 [MongoDB 四轮与故障恢复回执](mantis-febeee38-windows-mongodb-group-timing-abba-diagnostic.json) [MongoDB 分段计时与原 Runner 结算](mantis-febeee38-windows-mongodb-group-timing-capacity-checkpoint.json)

按事务和各子阶段的计时组合归组，两个 MongoDB 候选轮各观察到 **5 组、每组 20 项**。最慢两组分别记录 Runner 写围栏冲突和项目写围栏冲突。第二个候选轮另有 3 项在未重试的组内超标。候选 69c0d764 将 MongoDB 8.0 新派发前的缺失查找改为一次多数派快照读取。已存在的记录继续通过原事务确认，真正创建时仍在写事务内重新校验同键。MongoDB 8.0.32 副本集通过 8 项回归及 4 项子用例，夹具清理通过。已独立核对同提交未插桩的 Linux amd64 Execution 和 Runner。Linux 认证 TLS 三副本四轮完成，候选新派发服务端 p95 为 **105.225、100.068 ms**，对照为 **123.722、120.046 ms**。候选同键重放 p95 为 **51.065、55.948 ms**，对照为 **45.086、44.875 ms**。两轮候选新派发仍超过 100 ms，原 Runner 结算 **400 项派发及 24 项预热**，退出撤权和夹具清理通过。未安排该候选单独进入 Windows 发布复验。 [MongoDB Linux 四轮与原 Runner 结算回执](mantis-69c0d764-linux-mongodb-53244041083-abba-diagnostic.json) [MongoDB 回归及原生制品回执](mantis-69c0d764-mongodb-replay-snapshot-53244041083-regression.json) [批次计时回执](mantis-febeee38-windows-mongodb-transaction-cohort-witness.json) [MongoDB 候选 CI](https://github.com/bingocatlion/agent-task/actions/runs/53244041083)

MongoDB 候选 5c19d496 在固定 Runner 派发中复用请求已授权的同项目工作流版本，写事务仍校验权威版本和归属。MongoDB 8.0.32 真库 HTTP 回归在首次读取后修改工作流，旧快照返回 409，同键未创建记录。使用最新版本重试只读两次工作流，分别为 HTTP 授权读取和事务校验。本轮 **9 项**顶层回归与 **10 项**子用例通过，夹具已清理。同制品 Linux amd64 以 69c0d764 为对照完成认证 TLS 三副本四轮。候选新派发服务端 p95 为 **59.774、117.267 ms**，对照为 **113.500、74.163 ms**。候选引擎准备 p95 为 **4.679、6.928 ms**，较同场对照的 **9.261、8.923 ms** 短。较慢候选轮 20 个样本有事务重试记录，其中 6 个记录到项目写冲突。原 Runner 完成 **400 项派发及 24 项预热**并撤权，夹具清理通过。新派发容量门槛仍开放，本制品未进入 Windows 复验。 [四轮容量与结算回执](mantis-5c19d496-linux-mongodb-53249005648-abba-diagnostic.json) [MongoDB 真库回执](mantis-5c19d496-mongodb-dispatch-workflow-snapshot-53249005648-regression.json) [四轮容量 CI](https://github.com/bingocatlion/agent-task/actions/runs/53249005648)

MongoDB 慢候选轮的准入等待 p95 为 **29.385 ms**，事务 p95 为 **46.658 ms**。快轮对应为 **12.823 ms** 和 **18.830 ms**。历史归档仅保留分位数和项目冲突计数。逐请求对照复用这两个冻结制品，按同一个派发键配对创建与重放，只保留服务端计时和冲突阶段字段。 [MongoDB 逐请求计时对照](https://github.com/bingocatlion/agent-task/actions/runs/53255294551)

逐请求 Linux 对照已完成。候选两轮新派发 p95 为 **68.118、96.954 ms**，同键重放 p95 为 **48.501、43.858 ms**。两轮均低于 **100 ms**。首轮对照有 37 个请求达到 100 ms，其中 32 项记录到 Runner 写冲突，17 项记录到项目写冲突。同一请求可同时计入两项。原 Runner 结算 400 项测量和 24 项预热，撤权及夹具清理通过。先用同制品验证 Windows，再评估集成发布。 [逐请求计时回执](mantis-5c19d496-mongodb-53255294551-rf3-dispatch-retry-causes.json) [MongoDB Linux 对照作业](https://github.com/bingocatlion/agent-task/actions/runs/53255294551)

同一对原生制品的 Windows 认证 TLS 三副本已完成四轮。候选两轮新派发服务端 p95 为 **184.015、100.738 ms**，同键重放为 **57.349、57.277 ms**。较慢轮有 79 项达到 100 ms，其中 22 项记录到 Runner 写冲突。逐请求扣除重试与准入等待后，服务端 p95 仍为 **141.246 ms**。该轮事务体 p95 为 **79.834 ms**，多数派提交 p95 为 **36.896 ms**。两轮客户端额外往返 p95 为 **74.691、57.153 ms**，单独列示。原 Runner 结算 400 项派发和 24 项预热。多数派丢失时四类请求拒绝，恢复后核对 401 项结算。撤权、归属清理和两份暂存制品移除均已核验。Windows 新派发容量门槛仍开放。 [Windows 容量与恢复回执](mantis-5c19d496-windows-mongodb-dispatch-retry-diagnostic.json) [同制品跨环境分段对照](mantis-5c19d496-mongodb-exact-linux-windows-dispatch-timing.json)

MongoDB 诊断候选 506931c0 增加 Runner 写围栏、主节点时钟和批次准入读取计时。事务一致性和提交策略维持原样。18 项容量解析测试与 8 项真库回归通过。已构建该提交的原生制品，下一轮用来细分事务体耗时。 [MongoDB 细分计时回归](https://github.com/bingocatlion/agent-task/actions/runs/53262137814)

506931c0 同制品双环境对照已完成。Windows 候选两轮新派发 p95 为 **96.885、106.116 ms**，Linux 为 **122.631、117.558 ms**。Windows 首轮通过，第二轮超过 100 ms。Windows 原 Runner 完成 400 项派发和 24 项预热。故障恢复后核对 401 项结算，撤权、归属清理及暂存归档移除通过。 [Windows 容量与恢复](mantis-506931c0-windows-mongodb-transaction-phase-diagnostic.json) [Linux 容量与分段](mantis-506931c0-linux-mongodb-53270157773-transaction-phases.json)

Windows 两轮准入等待 p95 为 **9.311、9.685 ms**，Linux 为 **36.847、32.566 ms**。Runner 主节点时钟读取在 Windows 为 **30.692、26.017 ms**，Linux 为 **13.596、14.391 ms**。Windows 慢轮 20 项超限请求均记录到 Runner 写冲突。逐请求扣除已记录的重试耗时后，该轮 p95 为 **95.831 ms**。Windows 有 4 次宿主采样观察到其他测试。两边的慢请求应分别核对准入排队和 Runner 冲突。 [同制品事务分段对照](mantis-506931c0-mongodb-exact-linux-windows-transaction-phases.json)

MongoDB 候选 eaa824a7 将确认持续到达的批次最长合并窗口从 **9.5 ms** 调整为 **14 ms**。单请求与窄批等待沿用原设定，FIFO、配额和授权规则维持原样。确定性时序和真库回归通过，同提交未插桩 Linux amd64 Execution、Runner 已构建。以 506931c0 为对照的 Linux 认证 TLS RF3 四轮用于验证拆批、等待和端到端变化。 [真库回归与制品](https://github.com/bingocatlion/agent-task/actions/runs/53273890756) [同制品 Linux 对照](https://github.com/bingocatlion/agent-task/actions/runs/53274912776)

eaa824a7 在 Linux 认证 TLS 三副本完成 A/B/B/A 四轮。新派发候选 p95 为 **92.743、63.207 ms**，同键重放 p95 为 **46.037、36.819 ms**，均低于 100 ms。对照新派发 p95 为 **127.196、64.109 ms**。两轮候选观察到 6 和 5 组批次计时组合，对照为 8 和 7 组。候选准入等待 p95 为 **27.776、13.530 ms**，对照为 **19.868、15.294 ms**。原 Runner 结算 400 项派发及 24 项预热，凭证撤销及夹具清理通过。同制品 Windows 复验待当前 ScyllaDB 夹具清理。 [四轮与批次回执](mantis-eaa824a7-linux-mongodb-53274912776-sustained-window.json) [Linux 对照作业](https://github.com/bingocatlion/agent-task/actions/runs/53274912776)

集成制品 a2e1f4af 的 Linux MongoDB 容量对照已完成四轮、400 项正式派发、24 项预热、撤权和清理。两轮候选新派发 p95 为 **110.700、70.898 ms**，重放 p95 为 **43.475、50.241 ms**。首轮 20 项超限请求中，17 项记录到 Runner 写围栏冲突，3 项记录到项目写围栏冲突。逐请求扣除已实测的重试耗时后，诊断复算 p95 为 **84.239 ms**。现行门槛使用原始服务端时长。带多数派恢复的同制品正式轮次继续运行。 [集成容量对照回执](mantis-a2e1f4af-linux-mongodb-capacity-only-diagnostic.json) [Linux 容量对照](https://github.com/bingocatlion/agent-task/actions/runs/53278435555)

Linux MongoDB 正式轮次使用集成制品 a2e1f4af，认证 TLS 三副本下两轮候选新派发服务端 p95 为 **86.098、53.519 ms**，同键重放为 **37.852、32.474 ms**。四轮 400 项及 24 项预热均由原 Runner 结算。失去多数派时四类请求受控拒绝，复员后结算 401 项，核验凭证撤销和按归属清理。 [正式 MongoDB 回执](mantis-a2e1f4af-linux-mongodb-capacity-recovery.json) [真实恢复作业](https://github.com/bingocatlion/agent-task/actions/runs/53279379400)

同集成制品的 Linux ScyllaDB 容量对照中，两轮候选新派发 p95/p99 为 **73.041/74.719、88.474/91.925 ms**。四轮均结算 100 项，预热 24 项，Runner 撤权和归属清理通过。该作业曾误读采集输出未包含的汇总字段，已改成逐轮检查源数据，两轮新派发与重放均满足门槛。Linux 正式恢复作业还在采集。 [ScyllaDB 对照原件](mantis-a2e1f4af-linux-scylladb-capacity-only-diagnostic.json)

Windows MongoDB 使用 a2e1f4af 原生制品通过运行及故障恢复。认证 TLS 三成员确认两票多数派和日志持久化，四轮 400 项及 24 项预热由原 Runner 结算。从失去多数派恢复后核对 401 项，撤权、4 个容器、4 个卷、1 个网络和两份暂存制品均核对清理。 [Windows 运行与恢复回执](mantis-a2e1f4af-windows-mongodb-compatibility-recovery.json)

a2e1f4af 的 Platform 有 103/105 项通过。覆盖率门槛和所依赖的总检查失败，因为 ScyllaDB 新增三协调节点回归未纳入 Platform 分片。已为 store-3 指定真实三节点拓扑并收录该用例。Linux ScyllaDB 首次恢复已验证两成员降级时读取 400 项。进入少数派阶段后进程身份采集失败，已按归属清理。复验先保存四轮原件，再核对少数派拒绝及进程连续性。修正后的候选 57b2dde2 重新冻结原生制品并运行 Platform、Linux 双库容量与恢复，Windows 串行复验同一制品。 [覆盖分片修正](https://github.com/bingocatlion/agent-task/commit/57b2dde283822886a277f4448516f543be220168) [新版 Platform](https://github.com/bingocatlion/agent-task/actions/runs/53283808269) [新版 Linux 容量与恢复](https://github.com/bingocatlion/agent-task/actions/runs/53284242927)

独立候选 `fa7ff838` 为 MongoDB 工作流后台快照读取加入有界合并。数据库读取开始前封闭批次，每个调用者独立解码；显式上下文、旧版读取回退和派发事务校验继续走各自既有路径。5 个确定性用例在本机离线 Go 环境完成 50 轮竞态检查。`503b2b0b` 的 Linux 认证 TLS RF3 原生包验收通过 **12 项**测试，包含 **5 项**新增用例，夹具清理成功。Linux amd64 执行和原生 Runner 制品已构建，归档 ID 为 `18427108411`。独立无 profiler Linux 四轮均完成，原 Runner 结算 **400 项派发及 24 项预热**并撤权，夹具清理通过。候选两轮的新派发服务端 p95 为 **48.578、40.987 ms**，同键重放为 **19.962、21.956 ms**，工作流读取为 **3.413、2.601 ms**。`95e5272b` 对照两轮的新派发 p95 为 **45.414、50.130 ms**，工作流读取为 **3.223、4.204 ms**。结果未确认候选能缩小 Windows 延迟差距，发布候选仍为 `95e5272b`。 [Linux 容量对照回执](mantis-503b2b0b-linux-mongodb-cohort-53206256779-abba.json) [Linux 容量 CI](https://github.com/bingocatlion/agent-task/actions/runs/53206256779) [工作流读取候选](https://github.com/bingocatlion/agent-task/commit/fa7ff838e6e5ed75e48ac22ef13145f1d2912608) [原生包验收回执](mantis-503b2b0b-mongodb-workflow-cohort-53205330888-replica-qa.json) [原生包测试和构建](https://github.com/bingocatlion/agent-task/actions/runs/53205330888)

复算 `95e5272b` 四轮未开启 profiler 的 Windows MongoDB 样本。逐请求扣除全部工作流读取耗时，原本超标的三轮估算 p95 仍为 **104.149、107.342、111.878 ms**。只扣除全部已测准入等待，三轮估算为 **97.580、107.622、96.768 ms**。两条路径都需要核查，阶段扣减只用于定位。诊断候选 `febeee38` 在现有详情计时中分开记录事务内的派发预留查询、授权与准入及编码、持久化阶段。时段按实际事务尝试累加。**18 项**解析器用例和 MongoDB 8.0.32 单副本的 **8 项**回归及 **9 项**子用例通过，夹具清理通过。精确 Linux amd64 Execution 和 Runner 制品已独立校验，Linux 认证 TLS RF3 已完成四轮，原 Runner 结算 **400 项派发和 24 项预热**，撤权和夹具清理通过。两轮候选新派发服务端 p95 为 **51.987、54.784 ms**，同键重放 p95 为 **27.216、25.972 ms**。本次容量回执记录了总事务与事务体，新增三段耗时仍需用更新后的采集器采证。 [Linux 容量回执](mantis-febeee38-linux-mongodb-group-timing-53213854610-rf3.json) [逐请求复算回执](mantis-95e5272b-windows-mongodb-unprofiled-request-phase-budget.json) [真库回执](mantis-febeee38-mongodb-fixed-group-timing-53213854610-replica.json) [制品回执](mantis-febeee38-mongodb-fixed-group-timing-amd64-build.json) [MongoDB 诊断 CI](https://github.com/bingocatlion/agent-task/actions/runs/53213854610)

归因采集已改用同一 MongoDB 会话和事务内的预留查询及 Runner 围栏识别派发。18 项本地用例已通过，包括等待取消后的 profiler 恢复，以及无法识别角色的记录保留。Linux 认证 TLS RF3 已用同一对冻结制品完成四轮，真实 Runner 结算 **400 项正式派发和 24 项预热**。修复后的采集器记录 **3 条**冲突，其中 **2 条**与派发事务的预留查询关联，竞争来源仍待证据。三个成员的 profiler 均已关闭，Runner 撤权和夹具清理通过。两轮候选的新派发服务端 p95 为 **132.271、134.412 ms**，该组用于归因诊断。Windows 完成归因四轮，原 Runner 结算 **400 项派发及 24 项预热**。首个候选轮未开启 profiler，新派发和同键重放服务端 p95 为 **114.553、27.449 ms**，19 项新派发达到或超过 100 ms，未记录请求重试耗时。该轮工作流读取、准入等待、事务 p95 分别为 **4.854、19.073、57.834 ms**，各阶段分位数单独统计。第二个候选轮开启归因采样，分别为 **113.597、29.543 ms**，确认 1 次冲突，竞争来源仍待证实。profiler 已还原，恢复后验证 **401 项**原 Runner 结算，Runner 已退出并撤权，已核验清理归属内 **4 个容器、4 个卷、1 个网络**。Windows 容量门槛仍开放。 [Windows 四轮、分段延迟与恢复回执](mantis-95e5272b-windows-mongodb-frozen-roles-verified-summary.json) [Windows 中途回执](mantis-95e5272b-windows-mongodb-frozen-roles-candidate-rounds.json) [Linux 真库归因回执](mantis-95e5272b-mongodb-owned-trace-linux-53200900104-qa.json) [Linux CI](https://github.com/bingocatlion/agent-task/actions/runs/53200900104)

**MongoDB Linux 对照。** 同一候选在认证 TLS RF3 上完成四轮、400 项正式派发、24 项预热、撤权与归属清理。候选两轮的新派发服务端 p95/p99 为 **77.265/83.449、76.887/77.571 ms**，同键重放 p95 为 **38.469、35.253 ms**。四轮三成员计数和 40 个压力窗口已核验。这些结果用于比较运行环境，正式发布归档仍需 Windows 证据。 [Linux 对照回执](mantis-linux-mongodb-pressure-53185082858-diagnostic.json)

**ScyllaDB Windows。** `95e5272b` 两个候选的新派发服务端 p95/p99 为 **245.213/264.414、268.723/280.666 ms**，均高于 **150/200 ms**。四轮原 Runner 结算 400 项正式派发和 24 项预热。三成员恢复后核对 401 项原任务及探针，撤权和归属清理通过。主机 H 盘物理时延待采证。 [四轮、恢复与清理回执](mantis-95e5272b-windows-scylladb-native-cpu.json) [四轮匹配计数](mantis-95e5272b-windows-scylladb-native-cpu-matched-pressure.json)

逐请求复算，两轮候选即使去除全部实际入队等待，服务端 p95 仍为 **221.593、227.445 ms**。假设目标校验、写入命令和入队三段完全重叠，且各段耗时维持实测值，复算 p95 仍为 **160.162、159.801 ms**。同一个协调节点在两轮分别承担 **77.29%、80.67%** 的条件读，其 p95 桶均为 **98.304–114.688 ms**。当前 packed 队列每批最多 8 项，共用一个 Runner 分区。分位数复算用于定位耗时，容量门槛使用实际服务端样本。 [逐请求复算回执](mantis-95e5272b-windows-scylladb-native-cpu-same-request-latency-audit.json)

**ScyllaDB Linux 对照。** 托管 Linux 使用与 Windows 完全相同的两份归档，四轮均由原 Runner 结算，共 **400 项正式派发和 24 项预热**，凭证已撤销，测试资源已清理。候选两轮的新派发服务端 p95/p99 为 **60.262/61.900、110.604/111.382 ms**，同键重放 p95 为 **17.159、18.007 ms**。Linux 两轮达容量指标，Windows 两轮仍超标。目标校验 p95 在 Linux 为 **11.892、12.919 ms**，在 Windows 为 **46.739、52.388 ms**。入队 p95 在 Linux 为 **12.613、17.847 ms**，在 Windows 为 **59.792、72.587 ms**。Linux 两轮采样的 I/O 全停顿增量均为 **0 μs**，Windows Linux 客体为 **301.381、334.531 ms**。采样范围分别是 Linux 主机和 Windows 的 Linux 客体，H 盘物理时延仍待实测。 [同制品 Linux 回执](mantis-95e5272b-linux-scylladb-single-host-rf3-53192521854-diagnostic.json) [逐轮环境对照](mantis-95e5272b-scylladb-windows-linux-exact-artifact-comparison.json) [Linux CI](https://github.com/bingocatlion/agent-task/actions/runs/53192521854)

ScyllaDB 来宾 I/O 采集器通过 28 项本地测试。使用同一份采集器和 ScyllaDB 2025.1.17 单成员 Linux 容器实测，五类计数器各得到 **8 条**同一序列的前后增量，**3 条**写操作序列有实际增量，测试容器已清理。该次检查覆盖指标名称、标签和增量计算。Windows 已用相同采集器完成 `014a35ca` 对照和 `95e5272b` 候选的四轮诊断。两个候选轮的新派发服务端 p95/p99 为 **270.561/299.048、350.881/368.045 ms**，均超过 **150/200 ms**。同键重放 p95/p99 为 **50.648/65.500、52.498/65.078 ms**。原 Runner 结算 **400 项派发和 24 项预热**。3→2→1→3 恢复中，失去多数派时四类请求按预期拒绝，恢复后核验 **401 项**结算。已核验 Runner 退出和撤权，清理归属内 **4 个容器、4 个卷、1 个网络**及两份暂存制品。 [四轮与恢复回执](mantis-95e5272b-windows-scylladb-native-io-queue-verified-summary.json)

两轮三个成员的五项来宾 I/O 计数器各有 8 条可核对序列，非零增量集中在 commitlog。三成员的累计排队时间按各自测量窗折算，每秒为 **47.646、47.236 ms**，来宾 I/O 全停顿占比分别为 **6.006%、8.366%**。H 盘设备级时延无可用计数。较慢轮的项目和账号校验 p95 从 **21.822 ms** 增至 **55.177 ms**，入队等待从 **33.821 ms** 增至 **54.123 ms**。逐请求扣除整个目标校验和入队阶段后，估算新派发 p95 仍为 **197.895、235.473 ms**。该估算用于定位，容量门槛仍开放。 [同窗口 I/O 回执](mantis-95e5272b-windows-scylladb-two-candidate-io-observation.json) [逐请求阶段复算](mantis-95e5272b-windows-scylladb-native-io-queue-candidate-request-stage-budget.json)Windows 的容量门槛仍开放。 [指标实测回执](mantis-95e5272b-scylla-linux-real-io-queue-shape-53210935513.json) [Linux 指标 CI](https://github.com/bingocatlion/agent-task/actions/runs/53210935513)

两轮 Windows 原始请求的票据关联服务端 p95 为 **46.793、113.942 ms**。逐请求扣除整个关联阶段，估算新派发 p95 仍为 **246.017、263.290 ms**。候选 `72ef1886` 在队列持久化确认原始票据后，并行清理提交恢复索引和执行受保护的票据关联，等两步结束才确认派发。Linux amd64 原生构建通过。三副本专项首轮一项通过，另一项在既有同键重放用例的不同协调节点断言失败，三节点夹具清理通过。同提交复跑的 **2 项**真库回归全部通过，核对三成员在用例前后均为正常状态，夹具清理通过。Linux 四轮同制品对照已验完 **400 项**原 Runner 结算及 **24 项**预热，确认撤权并清理夹具。候选两轮服务端新派发 p95/p99 为 **235.637/243.719、190.597/194.679 ms**，对照为 **122.102/128.356、98.233/99.450 ms**。票据关联 p95 从对照的 **14.406、12.011 ms** 降至 **10.799、11.359 ms**。第一候选轮的同键预查 p95 为 **105.395 ms**，第二候选轮的项目写权限及 Runner 复核 p95 分别为 **47.525、67.180 ms**。两份原生归档及内嵌源码均已核验。Windows 对照在宿主机有另一项测试时处于排队，Linux 结果确认后取消了这次尚未启动的 Windows 候选复跑。发布冻结提交仍为 `95e5272b`，Windows 正式容量项仍开放。 [逐请求复算回执](mantis-95e5272b-windows-scylladb-attach-stage-budget.json) [首轮 RF3 回执](mantis-72ef1886-scylladb-attach-cleanup-53222189299-attempt-1.json) [原生构建和专项复跑](https://github.com/bingocatlion/agent-task/actions/runs/53222189299) [复跑 RF3 回执](mantis-72ef1886-scylladb-attach-cleanup-53222189299-attempt-2.json) [Linux 四轮对照](https://github.com/bingocatlion/agent-task/actions/runs/53227289072) [Linux 四轮回执](mantis-72ef1886-linux-scylladb-53227289072-abba.json) [成对制品与复跑决定](mantis-72ef1886-verified-native-build-pair-and-windows-decision.json)

从冻结提交分出的候选 `1f24cdc4` 合并同一项目、Runner 或其他索引作用域下同月同分片的目录标记写入。每条原始索引行先独立取得多数派确认，参加合并的请求等同一个目录写入确认后才继续发布命令。后到请求使用新的目录写入。已加入三副本回归，覆盖两条独立索引行、物理写入次数及后到请求。未插桩原生构建通过。首轮真库专项通过 packed 执行用例，新加的索引目录用例在等待两个写入方加入同一批次时超时。夹具已清理。提交 `a02b9d8b` 给真库测试加入索引行写入确认后的同步点，随后再检查一次目录写入与两条可独立读回的索引行。修订版 a02b9d8b 的首次测试在写入前拒绝了一个缺派发键的测试命令，原有重放用例也未满足不同协调节点断言。已核对失败作业与夹具清理。305203da 补齐派发键并先验证 Run 身份，同时为重放断言分别记录缺少节点、成员身份重复和端点重复。候选再次执行真实 RF3，专项通过后才启动 Linux 同制品四轮对照。对照采样补入脱敏的逐请求阶段耗时及协调端写入次数。 [首轮真库回执](mantis-1f24cdc4-scylladb-bucket-writes-53232043612-rf3-failure.json) [修订版失败回执](mantis-a02b9d8b-scylladb-bucket-writes-53234748957-rf3-failure.json) [最新真库和原生构建](https://github.com/bingocatlion/agent-task/actions/runs/53237275688)

ScyllaDB 候选 `305203da` 的原生构建和 packed 运行用例通过。真实三副本试验确认同桶两条索引行可分别读回、目录写入可合并，缺失派发的重放用例也通过。既有派发的慢重放读回原 Run，但两次驱动回调报告同一数据库成员，因此不同协调节点断言失败。夹具清理通过，Linux 四轮容量对照未启动。 [ScyllaDB 真库回执](mantis-305203da-scylladb-bucket-writes-53237275688-rf3-failure.json)

ScyllaDB 诊断提交 b3ebbc2f 的原生制品及两项真库专项通过，三个指定子用例均通过。同桶目录写入和两条独立索引行已核对。已有记录和缺失记录的慢重放均观察到同一查询的第 0、1 次尝试，各由不同协调节点成功完成。上一次同成员结果暂未复现。夹具清理通过。同制品 Linux 认证 TLS 三副本完成四轮，原 Runner 结算 **400 项派发及 24 项预热**，退出撤权与夹具清理通过。候选新派发服务端 p95/p99 为 **82.937/84.071、89.095/95.315 ms**，两轮均通过 **150/200 ms** 的 Linux 对照指标。候选索引阶段 p95 为 **10.919、10.709 ms**，对照为 **10.528、9.653 ms**。全链路时延下降的具体归因仍待核对。相同制品的 Windows 单机三容器认证 TLS RF3 已完成四轮。候选新派发服务端 p95/p99 为 **567.179/575.728、332.145/343.611 ms**，两轮超过 **150/200 ms**。对照新派发服务端 p95 为 **287.684、301.653 ms**。原 Runner 结算 400 项正式派发、24 项预热。3→2→1→3 故障恢复通过，失去多数派时 4 项请求按期拒绝，恢复后复核 401 项原任务及探针。Runner 已退出撤权，4 个容器、4 个卷、1 个网络及 2 份暂存制品按归属清理。 [Windows 四轮、恢复与清理回执](mantis-b3ebbc2f-windows-scylladb-index-buckets-abba-diagnostic.json) [Linux 四轮与原 Runner 结算回执](mantis-b3ebbc2f-linux-scylladb-53242219635-abba-diagnostic.json) [ScyllaDB 真库回执](mantis-b3ebbc2f-scylladb-replay-attempts-53240219269-rf3.json) [Linux 四轮对照](https://github.com/bingocatlion/agent-task/actions/runs/53242219635)

使用两边相同的 Execution 与 Runner 制品按轮次核对，Windows 两轮候选的命令、准入入队与目标校验均更慢。逐请求扣除整个运行索引阶段后，Windows 候选新派发服务端 p95 仍为 **524.042、314.206 ms**。两轮客户端额外往返 p95 为 **37.097、32.639 ms**。Windows 宿主 CPU 窗口利用率分别为 **84.260%、15.605%**，两轮均无 H 盘设备级计数，不能由已有采样单独归因到磁盘或宿主调度。相同制品的 Linux 通过容量诊断，Windows 发布门槛仍开放。 [同制品跨环境对照](mantis-b3ebbc2f-windows-scylladb-index-buckets-abba-diagnostic-exact-linux-comparison.json) [同一请求分段复算](mantis-b3ebbc2f-windows-scylladb-index-buckets-abba-diagnostic-phase-sensitivity.json)

Windows 四轮协调节点计数齐全。scylla2 承担了每轮 **73.3%–74.4%** 的条件读。候选两轮在该节点的条件读 p95 分别落在 **229.376–262.144 ms** 和 **131.072–163.840 ms**。候选两轮的三节点普通写入 p95 上界分别为 **12.288 ms** 和 **7.168 ms**。两轮对照也集中到同一节点。这些数据库计数无法细分到每条派发查询。候选 341e3979 针对固定派发的 Project 和 Runner 权威读分流。读写一致性和授权检查维持原样。 [协调节点计数](mantis-b3ebbc2f-windows-scylladb-serial-coordinator-skew.json) [Linux 三副本回归](https://github.com/bingocatlion/agent-task/actions/runs/53253384999)

341e3979 原生制品已构建。Linux 三副本回归有两处断言失败，分别是新增的读协调节点计数和既有的重放换节点。三节点启动和夹具清理均已核验。该轮归档仅记录断言位置。4078429b 单独运行新用例，并保留可选副本、实际响应节点和首轮尝试计数。 [首轮回归回执](mantis-341e3979-scylladb-serial-replica-rf3-53253384999-regression.json) [独立三副本回归](https://github.com/bingocatlion/agent-task/actions/runs/53256081792)

ScyllaDB 独立回归确认 108 次读均各取得三项可选副本。首轮实际响应只覆盖两个节点。第二轮确认三节点连接池可用，并逐一查询节点身份。Runner 的 54 次首轮尝试覆盖三节点，Project 的 54 次仍覆盖两个。两次夹具均已清理。下一轮同时记录驱动首选节点和实际响应节点。 [分流回归计数](mantis-scylladb-53256081792-53257288856-serial-replica-response-comparison.json)

第三轮在三个节点均可定向读回身份的情况下，Project 和 Runner 的首选仍分别只覆盖两个节点。两类读各 54 项，首选节点没有连接池缺失。实际响应分布与首选一致。gocql v1.20.0 的 vnode 副本映射允许重复追加同一主机。231e802a 按节点身份去重，重复位置可由驱动的下一个本地协调节点补足。慢重放复用这套选址，两次读仍保持 LOCAL_SERIAL。复验覆盖重复条目、单副本优先及三副本真实授权与重放。 [首选与应答节点回执](mantis-scylladb-53258445825-serial-replica-slot-diagnostic.json) [去重候选回归](https://github.com/bingocatlion/agent-task/actions/runs/53259900498)

231e802a 通过重复副本测试和三副本专项。Project、Runner 各 **54 次**首轮读取均覆盖三个节点。完整固定准入和慢重放的 **2 项**真库回归通过，夹具已清理。已冻结同提交的原生 Execution 和 Runner 制品，Linux 四轮容量对照正在运行。 [真库回归及制品回执](mantis-231e802a-scylladb-53259900498-serial-replica-regression.json) [ScyllaDB Linux 容量对照](https://github.com/bingocatlion/agent-task/actions/runs/53260680867)

同制品 Linux 认证 TLS 三副本完成四轮。候选新派发服务端 p95/p99 为 **130.740/134.316、129.555/132.070 ms**，两轮均低于 **150/200 ms**。对照 p95 为 **124.607、133.070 ms**，未观察到稳定的端到端时延下降。条件读最多的节点在两轮候选中的占比为 **68.1% 和 68.0%**，对照为 **73.5% 和 70.2%**。原 Runner 结算 400 项派发和 24 项预热，撤权和清理通过。相同制品已排队做 Windows 复验，启动前检查宿主机是否有并行测试负载。 [Linux 容量及节点分布](mantis-231e802a-linux-scylladb-53260680867-abba-diagnostic.json)

同制品 Windows 四轮完成。候选新派发服务端 p95/p99 为 **575.169/575.974、423.569/433.906 ms**。同键重放 p95 为 **53.128、67.723 ms**。原 Runner 结算 400 项派发和 24 项预热。失去多数派时四类请求拒绝，恢复后核对 401 项结算。撤权、归属清理及两份暂存归档移除通过。 [Windows 容量、恢复与清理](mantis-231e802a-windows-scylladb-serial-replicas-abba-diagnostic.json)

Windows 两轮候选中，条件读最多的 scylla1 承担 **88.1% 和 83.5%**。同制品 Linux 对应为 **68.1% 和 68.0%**。Windows 目标校验 p95 为 **295.059、114.347 ms**。逐请求扣除目标校验阶段后，服务端 p95 仍为 **280.254、368.390 ms**。命令与入队阶段也需要核查。三个 Windows 容器的 io.conf 使用队列参数，未读取到实测属性文件。本轮采集了宿主 CPU 和 guest 压力，待独立测量 H 盘命名卷的 I/O。 [同制品分段与条件读分布](mantis-231e802a-windows-scylladb-serial-replicas-abba-diagnostic-exact-linux-comparison.json) [夹具 I/O 配置回执](mantis-231e802a-windows-scylladb-serial-replicas-abba-diagnostic-io-options.json) [ScyllaDB 2025.1 磁盘测量说明](https://docs.scylladb.com/manual/branch-2025.1/getting-started/install-scylla/install-on-linux.html)

Windows 使用验收所用的 ScyllaDB 镜像与 Docker 命名卷实测单卷和三卷并发。每个卷使用 256 MiB 文件和直接 I/O。1 MiB 顺序写 p99 从单卷的 **6.527 ms**，变为三卷并发中的 **108.835、101.403、8.253 ms**。4 KiB 随机写单卷约 **12,127 IOPS**，三卷每卷约 **7,194–7,414 IOPS**。测试卷、容器和暂存脚本已清理。结果确认共享命名卷路径出现顺序写长尾。实测值已转换为隔离诊断参数，供同制品复跑。该探针单独测量卷 I/O，正式业务容量仍以 HTTP 服务端和原 Runner 为准。 [直接 I/O 回执](mantis-scylladb-windows-bounded-volume-calibration.json) [独立诊断参数](mantis-scylladb-windows-experimental-io-profile.json)

Windows 使用实测 I/O 参数的同制品诊断已完成，三个成员的进程均核对配置摘要。两轮候选新派发服务端 p95/p99 为 **247.359/251.487、288.135/300.720 ms**，同制品默认配置为 **575.169/575.974、423.569/433.906 ms**。目标校验 p95 降至 **61.511、57.223 ms**，命令和入队也缩短。两轮仍高于 Linux 容量门槛，Windows 该组数据用于诊断。两场试验的时间窗不同。失去多数派拒绝、恢复后 401 项原 Runner 结算、凭证撤销和归属清理均通过。 [同配置回执](mantis-231e802a-windows-scylladb-calibrated-io-abba-diagnostic.json) [同制品默认与实测参数对照](mantis-231e802a-windows-scylladb-calibrated-io-abba-diagnostic-versus-default.json)

Windows 两轮候选的四个原始主机快照均标为仅 CPU 采样。此前现场探针也确认 Windows PerfDisk 查询失败，H 盘设备延迟仍未实测。同一探针在正式 Windows 主机按 H 盘目录、Docker 命名卷、Docker 命名卷、H 盘目录顺序完成 **960 次**独立 4 KiB 写入与 fsync 测量，每条路径 **480 次**，包括单写入线程和三个并发写入线程。Windows 原生 H 盘 p95 为 **0.303–0.601 ms**，同盘 Docker 命名卷为 **2.404–3.900 ms**。托管 Linux 原生路径 p95 为 **0.467、0.749 ms**，命名卷为 **0.421、0.805 ms**。各轮临时测试文件、Windows 测试容器及两边命名卷清理均核验。该探针测量同步写入的存储路径耗时，ScyllaDB 的业务尾延迟还需用真实请求与数据库计数器确认。 [快照追溯回执](mantis-95e5272b-windows-storage-path-evidence-gap.json) [Windows 实测回执](mantis-windows-h-docker-volume-storage-flush-abba.json) [同探针 Linux 对照](mantis-windows-linux-storage-path-probe-cross-check.json) [托管验证](https://github.com/bingocatlion/agent-task/actions/runs/53228523062)

**较早候选。** `5499a976` 已通过 14 项 MongoDB 副本集回归及 11 项子场景。Windows 两轮新派发 p95 为 **126.136、100.088 ms**，四轮恢复和401 项原任务和探针结算复核通过。Linux 同制品的两轮新派发 p95 为 **43.372、41.250 ms**。 [Windows 恢复回执](mantis-5499a976-windows-mongodb-rf3-preverification.json) [Linux 对照回执](mantis-5499a976-linux-mongodb-single-host-rf3-53167398546-diagnostic.json) [真库回执](mantis-5499a976-mongodb-bulk-expiry-replica-regression.json)

**历史同提交对照。**MongoDB `e4b43fff` 已完成四轮及故障恢复，两轮候选的新派发服务端 p95 为 98.632 和 81.774 ms，达到 100 ms 容量门槛。同提交 Platform 105 项通过，Go 语句覆盖率为 84.8335%。ScyllaDB 同提交已完成四轮和故障恢复，两轮候选新派发的 p95/p99 为 349.544/379.944 和 354.383/388.146 ms，超过 150/200 ms 门槛。 [MongoDB 回执](mantis-e4b43fff-windows-mongodb-rf3-preverification.json) [整仓回执](mantis-e4b43fff-platform-coverage-53044960050.json) [ScyllaDB 四轮回执](mantis-e4b43fff-windows-scylladb-v43-rf3-preverification.json)

## 发布候选与试验环境

- 第一轮诊断使用 `132acc88384ae955fa3d97c80ad86c0e5043e96d`。正式验收以最终发布提交及其对应制品为准。该次 Platform 作业 `52684668499` 的 Go 覆盖率为 146,276 / 172,473。采用构建作业 `52684668309` 生成的 Linux amd64 Execution 和 Runner，校验 Git 源码树、压缩包和两个二进制的摘要。A/B 对照沿用已登记的控制制品。
- 先经授权的 SSH 连接验证 Windows、OpenSSH 和 Docker Server。记录 Linux 引擎、amd64、CPU、内存、可用磁盘、镜像版本与摘要。每个数据库使用独立的 Docker 网络及三个独立卷。容器、卷、网络携带当前验收标识。数据库端口保留在测试网络内。
- 保持认证 TLS，核对 MongoDB 的副本集与多数派日志设置和 ScyllaDB 的三机架 RF3。Execution、Worker、真实 Runner 和压测客户端运行在 Linux 环境中。压测与故障切换使用可持续观察的 Docker 进程，SSH 断开后接回原试验。

## 两库共用的验收门槛

- 每库按 A/B/B/A 跑四轮，每轮 100 次独立新派发，并发 20。真实 Runner 按原派发键及 Run ID 结算 400 项，另记 24 项预热。每轮保留原始服务端和客户端耗时，同键重放单列。MongoDB 候选两轮新派发与重放的服务端 p95 严格低于 100 ms。ScyllaDB 候选两轮的服务端 p95 严格低于 150 ms，p99 严格低于 200 ms。
- 停一个容器后验证健康成员和选主，查询原 400 个 Run、派发键与尚不存在的恢复探针。停第二个容器后验证四类请求均在相应期限内被拒绝，逐项核对 HTTP 503 和业务错误码。MongoDB 的多数派观察时限为 45 秒，ScyllaDB 为 8 秒。
- 启动原容器及卷后核对成员身份。使用同一恢复 Writer 和真实 Runner，验证原 400 个 Run、原派发键及唯一恢复探针，核对 401 项结算。撤销 Runner 凭证，并核对只清理本轮创建的容器、卷、网络及配置文件。
- 将正式 Platform、两库原始样本、容器拓扑、制品摘要和清理证据绑定同一发布提交。同步 OpenSpec 与 HTML 回执。全部门槛通过后快进 `man/main`，再核对远端 SHA。发布提交或运行时制品变化时，重跑受影响的验收。

## 预热原始证据

每个数据库的正式 `evidence/` 目录保留驱动产生的 `round-N-warm.capacity.json` 与 `round-N-warm.settlement.json`，每轮两份。归一化回执为两份原始字节分别登记 `warmup_capacity_sha256`、`warmup_settlement_sha256`。验证器检查同轮项目、工作流、原生 Runner、批次和拓扑，逐轮核对 6 项创建与原生结算。24 项预热使用独立派发键和 Run ID，不计入 400 项延迟或 401 项故障恢复。


## Windows 验收证据采集

- 数据库启动并确认认证 TLS 后，在夹具的独立网络仍存在时，从 Docker Desktop 所属账户运行 `scripts/capture-mantis-windows-rf3-host-network.ps1`。提供夹具标识、数据库类型、已核验的 Docker Engine ID 和配置中的 Docker 数据盘路径。脚本核查数据盘所在 SSD、引擎身份和内部网络，保留一份独立的主机与网络回执。MongoDB 短测夹具已在 Windows 实测，确认 H 盘 NVMe、Docker Linux 引擎及本轮独立网络。
- 使用 `scripts/normalize-mantis-windows-rf3-capacity.py` 收集四轮的容量、结算和独立预热原件。旧 MongoDB 归档可核对 400 个正式 Run 与 24 个预热 Run，留下两轮候选仍超门槛的实测记录。
- 根据 [Windows RF3 故障恢复证据](windows-rf3-recovery-evidence.md) 收集三个成员各阶段的真实快照。两库旧归档分别核对了 400 个原 Run 和 1 个恢复探针的原生结算。最终候选仍须采集本轮的容量、恢复、授权撤销与资源删除回执。

- 三个数据库容器与执行容器结束后，运行 `scripts/cleanup-mantis-windows-rf3-docker.ps1` 生成清理审计。脚本将本轮的容量、恢复、Runner 正常退出与撤权证据绑定到原 Docker 标识。应用审计计划时按精确标识删除，并复查资源已不存在。归属无法证实的挂载单列，仍需处理后才能关闭清理验收。Windows PowerShell 5.1 已检查该脚本的语法。MongoDB 四轮诊断已取得计划执行和资源不存在的现场回执，最终发布候选仍需重新采集。详见 [拓扑与清理证据](windows-rf3-closure-evidence.md)。

新建正式 MongoDB 夹具时，将未使用的 `/data/configdb` 挂载为 tmpfs。三个成员的 `/data/db` 继续使用独立命名卷。Windows 上使用固定 MongoDB 镜像的独立容器实测确认了 tmpfs 挂载、零匿名卷和该容器删除。

## 当前实测回执

MongoDB 使用 Docker Desktop 的 NVMe 数据盘和三个独立命名卷。认证 TLS 副本集、原发布制品和真实 Runner 已核对。四轮 A/B/B/A 完成 400 项独立派发和 24 项预热。表中的服务端 p95 来自请求处理耗时，客户端往返单独保留。

| 轮次 | 新派发服务端 p95 | 重放服务端 p95 | 新派发准入等待 p95 | 新派发事务 p95 |
| --- | ---: | ---: | ---: | ---: |
| 第一轮候选 | 285.294 ms | 33.040 ms | 189.476 ms | 47.057 ms |
| 第二轮候选 | 326.821 ms | 41.356 ms | 242.776 ms | 58.291 ms |

MongoDB 新派发容量门槛未通过。两轮候选都有约九成请求进入同一固定 Runner 的分组派发通道。服务端准入等待是当前样本中的主要耗时。对照两轮的新派发服务端 p95 为 277.099 ms 和 293.432 ms。

MongoDB 首次故障恢复流程停止在单成员失效后的状态查询。SSH 恢复后通过 Docker Engine 核对，原运行容器及另外两个 MongoDB 成员在同一时刻以 255 退出，未标为内存耗尽。原 Writer 和 Runner 已终止。降级读取、失去多数派、恢复和清理仍无通过回执。

MongoDB 修订候选 `2a5ddfab319d56a8227ececdccaa0a36d7353ddc` 在同一多数派事务中按集合合并全新派发组的写入。三请求组的四类插入命令由 12 次降至 4 次。回归校验逐请求授权、FIFO 名额、提交前无回执、同键跨客户端重放及事务失败语义。MongoDB 8.0.32 专项 5 项全过，无跳过，夹具清理成功。

已独立校验 Linux amd64 归档、二进制摘要和未插桩构建信息。同提交 Platform 105 项全部通过，独立重算语句覆盖率为 84.8158%（146,331 / 172,528）。候选制品已在 Windows H 盘核对，四轮复测结果见下文。 [真库回归](https://github.com/bingocatlion/agent-task/actions/runs/52719024574) · [Linux amd64 制品](https://github.com/bingocatlion/agent-task/actions/runs/52719314662) · [同提交 Platform](https://github.com/bingocatlion/agent-task/actions/runs/52720858645)

ScyllaDB 固定镜像已在 Windows H 盘独立校验并加载。首次启动时三个容器各自成为单节点环。已保留首次启动日志和卷，为三个容器显式配置同一个 seed，并用新命名卷依次启动。

已核对同一个环上的三个成员、三个机架和三个命名卷，认证 TLS 与持久 RF3 已通过。首轮诊断已完成四轮容量和故障恢复。最终同提交发布验收仍开放。 [ScyllaDB Docker 配置](https://docs.scylladb.com/manual/stable/operating-scylla/procedures/tips/best-practices-scylla-on-docker.html)

ScyllaDB 第一轮候选的 100 次新派发中，服务端 p95 为 603.615 ms，p99 为 616.475 ms，均超过门槛。客户端往返 p95 为 613.981 ms。同键重放的服务端 p95 为 98.006 ms，p99 为 111.074 ms。样本中的主要耗时包括 Runner 授权的两次 LOCAL_SERIAL 读取、固定 Runner 准入等待和工作流读取。

该轮在已独立验证的 Windows RF3 夹具上实际运行，原始压测文件沿用了旧物理机拓扑标签。保留原始文件及摘要作为诊断证据，后续同提交正式复测使用 Windows 拓扑标签。

ScyllaDB 四轮诊断共核对 400 项正式派发与 24 项预热。两轮候选的新派发服务端 p95 分别为 603.615 和 658.210 ms，p99 分别为 616.475 和 678.454 ms。两轮对照的新派发 p95 分别为 709.293 和 698.175 ms。

同一 Writer 和 Runner 在副本可用数依次为 3、2、1、3 的情况下通过故障恢复。单副本失效后仍可按 ID 和派发键读取 400 项原任务。失去多数派时四类请求均返回结构化 503，最长客户端往返为 64.920 ms。恢复后按原标识核对 400 项任务及唯一恢复探针，共 401 项真实 Runner 结算。运行容器退出码为 143，Runner 退出与凭证撤销缺少回执，ScyllaDB 清理验收仍开放。测试容器和数据卷已保留以供核对。

MongoDB 修订版 `2a5ddfab` 在并发 20 下完成四轮容量复测。两轮候选新派发服务端 p95 为 282.306 和 270.561 ms，同键重放分别为 33.755 和 36.134 ms。第一轮候选的准入等待 p95 为 202.192 ms，事务 p95 为 47.703 ms。100 ms 门槛仍未通过。

MongoDB 单节点失效后选出新主节点，并核对全部 400 个原任务及派发键。失去多数派时，四类请求均按约定返回 503，最长客户端往返为 10,069.465 ms。恢复后原 Runner 和 Writer 完成 401 项核对，Runner 正常退出，凭证已撤销。测试容器已停止，卷仍保留。

MongoDB 候选 `803f1173` 将同一固定 Runner 的兼容批次上限从 3 提到 8。每项仍使用独立的数据库时间和 Runner 授权围栏，整批以多数派事务提交。真实 MongoDB 七项回归通过，同提交未插桩 Linux amd64 制品已独立校验。先跑 40 项并发 20 的短测，再根据结果决定是否进入四轮正式验收。 [MongoDB 真实回归](https://github.com/bingocatlion/agent-task/actions/runs/52733403284) · [Linux amd64 制品](https://github.com/bingocatlion/agent-task/actions/runs/52733402940)

ScyllaDB 的静态 CPU 试验已在同一 Windows H 盘启动。三个数据库容器各使用四个互不重叠的逻辑 CPU，执行服务与真实 Runner 使用另一组逻辑 CPU。一致性级别、认证和 RF3 门槛保持原样。20 项并发诊断与正式四轮验收分开记录。

ScyllaDB 固定 CPU 的 20 项诊断已完成。新派发服务端 p95 为 591.813 ms，p99 为 615.482 ms。20 项均由真实 Runner 完成，Runner 正常退出并撤销凭证。固定 CPU 后仍未达到门槛。后续将对比不同并发下的串行一致性读取与应用排队耗时。

MongoDB 八项批次诊断在并发 20 下完成 40 项新派发，服务端 p95 为 192.498 ms。准入等待 p95 为 100.524 ms，事务 p95 为 47.789 ms。批次变宽后，阶段数据仍显示显著的准入等待，100 ms 门槛未通过。40 项均由真实 Runner 结算，Runner 正常退出并撤销凭证。

在 Windows H 盘的同一认证三副本上，关闭执行服务和 Runner，使用产品连接配置做了 1,200 次直接读取。单并发 p95 为 4.99 至 8.18 ms，并发 20 下同一分区的 p95 为 87.56 至 100.52 ms。Runner 权威行、工作流双头和普通头都出现并发尾延时。

该诊断隔离了应用队列，读取仍使用 LOCAL_SERIAL。下一轮验证同键合并与新鲜读取排队，保留原一致性与授权检查。单次读取结果用于定位瓶颈，正式门槛继续按端到端派发衡量。

候选 `803f1173` 的整仓 Platform 暴露一个 FIFO 回归用例依赖旧三项上限，非浏览器测试和 MongoDB 仓储分片均被拦住。同一次 CI 的 ScyllaDB rework 用例也失败，归因待核对。修订候选 `4c9c4aae` 已修正 FIFO 测试边界，并合并工作流索引快照读取。真实数据库和整仓 CI 复验已触发。

MongoDB 候选 `4c9c4aae` 的 9 项真实数据库回归全过，包含不同项目的 FIFO、一次索引查询及通用头墓碑优先。Windows H 盘的精确制品在并发 20 下完成 40 项诊断，四类操作均读回原 Run 与派发键。新派发服务端 p95 为 228.523 ms，重放为 34.563 ms。

与上一轮诊断相比，HTTP 准备 p95 由 48.806 降至 40.098 ms，准入等待为 121.631 ms，事务为 66.575 ms，11 项记录到事务重试。100 ms 门槛仍未通过。原生 Runner 结算 40 项，正常退出且凭证已撤销。下一轮从事务冲突和共享写入定位准入队列。 [真实 MongoDB 回归](https://github.com/bingocatlion/agent-task/actions/runs/52742375762) · [Linux amd64 制品](https://github.com/bingocatlion/agent-task/actions/runs/52742375606)

ScyllaDB 候选 `b2753836` 在 Runner 和工作流当前头读取上限制同键物理请求的重叠，后续批次仍发起新的 LOCAL_SERIAL 查询，其他键可并发。已提交候选并发测试和精确 Linux amd64 制品工作流。当前没有该候选的真实容量结果。 [候选验证分支](https://github.com/bingocatlion/agent-task/actions?query=branch%3Acodex%2Fmantis-integrated-rf3-b2753836-build)

`b2753836` 的未插桩 Linux amd64 制品构建作业通过。首个并发测试作业在 Go 加载 `web/embed.go` 前缺少 `native-chat` 嵌入资源，用例本身尚未运行。修正 CI 后，同一产品提交的 Go 1.26.12 竞态测试已通过，精确 Linux amd64 制品的归档与二进制摘要已独立核对。 [制品构建](https://github.com/bingocatlion/agent-task/actions/runs/52745582945) · [修正后的并发测试](https://github.com/bingocatlion/agent-task/actions/runs/52746472673)


MongoDB 候选 `7c0db802` 将无任务的 Runner 轮询改为主节点多数派读取，有候选任务时仍在新事务中复核撤权并按 FIFO 取得租约。13 项真实 MongoDB 回归已通过，包含空轮询、撤权竞态、独占 FIFO 和租约恢复。测试环境已清理，具体重试冲突仍待逐操作归因。 [真实 MongoDB 回归](https://github.com/bingocatlion/agent-task/actions/runs/52747707310)

`4c9c4aae` 的 Platform 105 个作业全过。已从同次归档逐块复算 Go 语句覆盖率 84.8220%（146,346 / 172,533），通过 84.8% 门槛。MongoDB 在该提交的 Windows 短测仍超过容量门槛。 [Platform CI](https://github.com/bingocatlion/agent-task/actions/runs/52742376567)

`b2753836` 在 Windows NVMe 上使用认证 TLS、三个独立容器与命名卷，按上一短测的 CPU 分配完成并发 20 的原生诊断。新派发 p95 为 587.844 ms、p99 为 599.754 ms。重放 p95 为 169.513 ms、p99 为 170.011 ms。相比上一短测，工作流读取、Runner 权威读取和入队的尾延时下降，认证和项目账号校验的尾延时上升。新派发仍超标，重放也超过 p95 门槛。

已逐项核对该轮 20 个 Run、派发键及原生结算。Runner 正常退出并撤销凭证，三个数据库容器已停止。该轮以定位瓶颈为目的，正式四轮容量、故障恢复和发布门禁仍开放。

MongoDB `7c0db802` 的 Linux amd64 制品已核对精确提交、未插桩二进制与 Windows H 盘摘要。ScyllaDB 短测关闭后，MongoDB 启动隔离的 TLS RF3 夹具，按同样的并发 20、40 项流程复验。 [Linux amd64 构建](https://github.com/bingocatlion/agent-task/actions/runs/52748815856)

MongoDB `7c0db802` 的 Windows 短测已完成。并发 20 下的 40 项新派发服务端 p95 从上一轮的 228.523 ms 降至 178.356 ms，重放 p95 为 31.654 ms。事务 p95 为 40.532 ms，准入排队 p95 为 87.732 ms，本轮没有记录到事务重试。40 项原 Run 和派发键一致，由真实 Runner 结算。Runner 正常退出，凭证已撤销，三个夹具容器已停止。

100 ms 门槛未通过。逐条从服务端耗时扣除该条准入等待后重算 p95，仍为 107.017 ms。再扣除事务耗时后为 66.486 ms。请求体读取 p95 为 0.013 ms。短测结果指向准入排队与事务前后的多个数据库往返。下一轮会核对减少往返的方案及原有授权、撤权和多数派提交语义。

历史 Windows 归档已补齐两库各 4 轮共 24 项预热的创建及结算原件。每组均核对原派发键、Run ID 与 400 项正式测量互不重复。MongoDB 通过新版预热校验。ScyllaDB 的历史文件保留原物理机标签，新的 Windows 发布校验明确拒绝该标签；这些样本用于历史诊断。21 项验收验证器测试通过。

MongoDB 重试明细专项在修正顶层测试与子场景的计数后正式通过。16 个顶层测试、2 个子场景全部通过，已核对生产源码版本、真实数据库测试和夹具清理。 [专项复验](https://github.com/bingocatlion/agent-task/actions/runs/52757724959)

ScyllaDB `4e597226` 将同账号身份查询，以及派发初始项目读取和执行准入内的项目版本复核纳入新鲜读合并。`LOCAL_SERIAL`、原有复核顺序与权限边界保持约束。精确 Linux 制品的构建已通过。真实 ScyllaDB 的 6 项回归全部通过，已独立核对账号与项目成员撤权、源码版本和夹具清理。首轮 CI 的回执检查漏掉版本字段的 `commit=` 前缀，已修正并提交同源码复验。 [首轮精确制品与原始事件](https://github.com/bingocatlion/agent-task/actions/runs/52757723424) · [修正后的真库复验](https://github.com/bingocatlion/agent-task/actions/runs/52760561431)

ScyllaDB `4e597226` 的真库复验已通过。Windows H 盘的三容器 TLS RF3 短测已结束。并发 20 下，新派发 p95/p99 为 408.189/408.698 ms，重放为 80.940/81.105 ms。20 项均按原派发键由真实 Runner 结算，Runner 正常退出并撤销凭证。重放短测通过，新派发仍超标。 [真库复验](https://github.com/bingocatlion/agent-task/actions/runs/52760561431)

MongoDB 固定派发将 Runner 在线状态和项目使用权限从同一快照读回，移除预检中的一次重复查询。同键重放继续先于目标预检，入队继续在写事务里复核权限。合并候选 `38e8f2ad` 的真实 MongoDB 仓储、HTTP 和精确 Linux 制品作业均通过。Windows 容量复测使用该提交。 [集成 CI](https://github.com/bingocatlion/agent-task/actions/runs/52762514759)

ScyllaDB 候选 `2c50d429` 在普通目录派发时复用同一请求已确认的命令行缺失结果，省去条件插入前一次查询。项目和 Runner 复核、索引持久化和条件插入仍按原顺序执行。保存已存在的命令和封存记录，冲突及未知提交继续走权威复核。真实 ScyllaDB 仓储与 HTTP 专项已通过。 [候选 CI](https://github.com/bingocatlion/agent-task/actions?query=branch%3Acodex%2Fmantis-integrated-rf3-2c50d429-build)

MongoDB `38e8f2ad` 在真实 TLS RF3、并发 20 的 40 项短测中，新派发服务端 p95/p99 为 183.608/186.165 ms。同键重放为 38.300/38.701 ms。目标预检 p95 从上一轮的 17.251 降至 13.491 ms，整体新建仍高于 100 ms。排队 p95 为 87.367 ms，事务为 41.626 ms，本轮无重试记录。40 项由原 Runner 结算，凭证撤销和测试容器停止已核对。

ScyllaDB 普通派发候选 `2c50d429` 已通过真实存储与 HTTP 验证，精确 Linux 构建成功。新候选 `1182fcce` 纳入同一沙箱的读取合并，新批次仍读取最新沙箱，逐请求校验可见性。真实 ScyllaDB 仓储和 HTTP 已验证撤销共享、保留名称迁移及版本复核。同提交 Linux 制品已独立核对归档与 ELF 摘要。SSH 恢复后使用这个制品完成 Windows 短测，实测见下文。 [普通派发专项](https://github.com/bingocatlion/agent-task/actions/runs/52763640369) · [集成 CI](https://github.com/bingocatlion/agent-task/actions/runs/52764833113)

MongoDB 8.0.32 的认证副本集探针使用 `mantis_execution` 的 `readWrite` 账号。四集合有序批写在多数派事务提交后可见。跨库写入返回权限错误 13。第三项出现重复键时返回索引 2 和错误码 11000，事务全部回滚，夹具已清理。该探针已验证四集合批写的权限与回滚，容量收益待测。 [认证真库探针](https://github.com/bingocatlion/agent-task/actions/runs/52771330598)

ScyllaDB 下一轮诊断通过现有可选计时记录拆分命令索引、条件插入、绑定前读取、绑定条件更新和索引清理。18 项压测解析测试和 8 项真实 ScyllaDB 仓储测试通过，已核对源码与夹具清理。 [计时专项](https://github.com/bingocatlion/agent-task/actions/runs/52771208594)

MongoDB `46cdf003` 将兼容的新建派发批次合并为一条跨四集合的有序批写。批写在 MongoDB 8.0 上仍逐项校验 Runner 权限和数据库时间，等原多数派事务提交后才返回成功。14 项顶层回归和 4 项故障子场景通过，核对能力回退、权限拒绝、瞬时失败、提交回执丢失和派生键冲突回滚。真库夹具已清理，Linux amd64 归档与两份 ELF 摘要也已核对。

同提交 Platform 的 105 个作业全部通过。原始覆盖归档独立复算为 84.8247%（146,511 / 172,722），通过 84.8% 门槛。Windows 短测已完成，实测见下文。 [真库专项与制品](https://github.com/bingocatlion/agent-task/actions/runs/52774280975) · [整仓 Platform](https://github.com/bingocatlion/agent-task/actions/runs/52774857382)

MongoDB `ca5a9734` 在启用跨集合批写的空闲派发队列上，将首批收集限制在 2.5 ms。批宽为 8。满批、首个不兼容请求或窗口内的截止时间会结束收集。后续积压批次直接处理。15 项顶层回归与 6 项新收集场景通过，已核对原生真库、源码和清理结果。 [首批收集专项](https://github.com/bingocatlion/agent-task/actions/runs/52778122143)

该候选的 Linux amd64 压缩包和两份 ELF 已独立核对精确源码版本、摘要与未插桩构建。同提交 Platform 的 105 个作业全部通过。原始覆盖归档独立复算为 84.8338%（146,547 / 172,746），通过 84.8% 门槛。Windows 短测已完成，实测见下文。 [Linux 制品构建](https://github.com/bingocatlion/agent-task/actions/runs/52779256864) · [同提交 Platform](https://github.com/bingocatlion/agent-task/actions/runs/52785521220)

ScyllaDB `1182fcce` 已在 Windows H 盘的三容器 TLS RF3 上完成并发 20 的短测。新派发服务端 p95/p99 从 408.189/408.698 ms 降至 269.546/273.286 ms，仍高于 150/200 ms 门槛。同键重放 p95/p99 为 70.196/71.422 ms。新派发入队等待 p95 为 82.123 ms，目标预检 p95 为 58.987 ms。20 项按原 Run 和派发键由真实 Runner 结算，Runner 正常退出并撤销凭证。

MongoDB `46cdf003` 在 Windows TLS RF3 上完成 40 项并发 20 的短测。新派发服务端 p95/p99 为 191.587/192.866 ms，重放为 31.819/33.191 ms。新派发未通过 100 ms 门槛。准入等待 p95 为 87.750 ms，事务 p95 为 40.759 ms。逐条扣除对应准入等待后重算服务端 p95，结果仍为 114.341 ms。40 项由原 Runner 结算，Runner 正常退出并撤销凭证。

MongoDB `ca5a9734` 在相同 Windows TLS RF3 上完成 40 项并发 20 的短测。首批收集使新派发服务端 p95 从 191.587 ms 降至 165.991 ms，p99 为 166.937 ms。同键重放 p95/p99 为 36.086/36.436 ms。准入等待 p95 降至 62.715 ms，事务 p95 为 40.487 ms。逐条扣除对应准入等待后，服务端 p95 仍为 106.243 ms。40 项由原 Runner 结算，Runner 正常退出并撤销凭证。

MongoDB `77c34afc` 在现有快照事务中用一次索引聚合读取 Runner 和项目。真实 MongoDB 8.0.32 的 26 项测试及子场景全部通过。执行计划核对两个精确 `_id` 索引和零集合扫描，权限撤销与多数派写入继续由原回归验证。已独立核对精确 Linux 制品的源码、摘要和未插桩二进制。Windows 短测已完成。 [真实 MongoDB 回归](https://github.com/bingocatlion/agent-task/actions/runs/52802348982) · [Linux 制品构建](https://github.com/bingocatlion/agent-task/actions/runs/52803575449)

`77c34afc` 的 40 项 Windows 短测中，新派发服务端 p95/p99 为 203.057/204.301 ms。重放为 39.814/40.462 ms。准入等待 p95 为 80.917 ms，事务 p95 为 48.947 ms。40 项由真实 Runner 结算，Runner 正常退出并撤销凭证。

本轮未观察到索引合并查询带来的端到端容量收益。MongoDB 继续以实测最快的 `ca5a9734` 为短测基线。单轮样本中准入排队和事务耗时也出现变化，暂时无法单独归因。

MongoDB `b2eebb15` 仅在支持跨集合批写时将兼容请求组上限设为 16。原有 2.5 ms 收集窗口保留。宽组无法批写时，事务在提交前退出，同一队列顺序分段处理。真实 MongoDB 29 项测试及子场景通过，包含 16 项提交和超额后按两组回退。 [真库回归](https://github.com/bingocatlion/agent-task/actions/runs/52809745984) · [Linux 制品构建](https://github.com/bingocatlion/agent-task/actions/runs/52809962816)

该候选在 Windows 完成并发 20、40 项短测。新派发 p95/p99 为 150.014/162.168 ms，重放为 39.035/42.469 ms。准入等待 p95 为 53.535 ms，事务 p95 为 49.274 ms。两组各 16 项共享批次耗时。新派发 p95 低于先前的 165.991 ms，p50 升至 135.670 ms。40 项由真实 Runner 结算，Runner 正常退出并撤销凭证。

MongoDB `b2eebb15` 随后在同一 Windows H 盘完成 A/B/B/A 四轮对照，每轮并发 20、正式派发 100 项。真实 Runner 结算了 400 项正式 Run 和 24 项预热。两轮候选的新派发服务端 p95 为 145.536 和 144.564 ms，重放 p95 为 36.032 和 34.289 ms。两轮均超出 100 ms 新派发门槛。

原夹具核对了强制 TLS、三名投票成员和多数派日志。停主节点后核对原 400 个 Run 和派发键。失去多数派时四类请求均返回结构化 503，最长客户端往返为 10.071 秒。恢复后由同一个真实 Runner 结算 400 项原 Run 和 1 个恢复探针。

Runner 正常退出并撤销凭证。首次清理计划把最后一个容器 ID 写进网络字段，独立复核拒绝执行。修正后重新采集计划，按原 ID 删除三个数据库容器及卷、执行容器及卷和内部网络，复查均已不存在。容量未通过的回执仅用于诊断，发布验证器仍要求两库正式容量通过。

ScyllaDB `85c9b94b` 将普通固定 Runner 的首次权威读取与工作流准备重叠。Runner 权限复核和每批十条语句上限保留。真实 ScyllaDB 权限及 HTTP 专项已通过，Linux 制品已独立核对。 [真库回归与构建](https://github.com/bingocatlion/agent-task/actions/runs/52810625688)

ScyllaDB `85c9b94b` 的 20 项 Windows 短测中新派发 p95/p99 为 273.787/277.652 ms。同键重放为 67.634/67.686 ms。目标预检 p95 降至 36.480 ms，挂接 p95 为 52.527 ms。20 项由真实 Runner 结算，Runner 正常退出并撤销凭证。

本轮未观察到预读重叠带来的端到端延时收益。ScyllaDB 继续以实测最快的 `1182fcce` 为基线。

在同一 Docker Linux 引擎数据盘上，使用原生运行时镜像进行 4 KiB 写入并同步的诊断。单写入者 40 次的 p95 为 1.688 ms，三写入者 120 次的合并 p95 为 2.068 ms。探针创建的三个独立卷均已按归属清理。该结果量化单次卷同步，数据库事务与复制的延时仍以应用原始记录为准。

联合计时候选 `387f0d51` 的 MongoDB 实库回归及 ScyllaDB 权限分片已通过，解析器 18 项用例通过。保留原授权、事务、接票顺序及容量门槛。Linux amd64 未插桩制品已独立核对。 [真实数据库 CI 与构建](https://github.com/bingocatlion/agent-task/actions/runs/52818960077)

同一 `387f0d51` 制品在 Windows 三容器 RF3 上串行执行两库分段诊断。MongoDB 并发 20 的 40 项新派发 p95 为 135.421 ms，重放 p95 为 39.799 ms。准入等待 p95 为 30.496 ms，事务 p95 为 41.646 ms。事务内 Runner 权威校验 p95 为 15.186 ms，最终多数派提交为 7.860 ms。

ScyllaDB 并发 20 的 20 项新派发 p95/p99 为 302.262/308.660 ms。入队等待 p95 为 79.133 ms，票据挂接 p95 为 42.688 ms。达到服务端 p95 的请求用 25.693 ms 读取命令，用 13.218 ms 提交挂接条件更新。两轮都完成真实 Runner 结算、正常退出和撤权。

两库的同键重放短测均达标，新派发短测仍超过各自门槛。完整四轮容量、故障恢复和精确归属清理仍待最终候选通过。

## 同一候选在 Windows 单机三容器上的双库回执

MongoDB 和 ScyllaDB 使用同一个 `b2eebb15` 源码提交、Linux amd64 二进制归档、Docker 引擎和 H 盘 NVMe。两库分别完成 A/B/B/A 四轮，正式每轮 100 项、并发 20。服务端耗时按每次请求重算，客户端往返耗时单列保存在原始证据中。

| 数据库 | 轮次 | 新建 p95 / p99 | 同键重放 p95 / p99 |
| --- | --- | ---: | ---: |
| MongoDB | 1 · 对照 | 311.291 / 332.990 ms | 36.433 / 38.306 ms |
| MongoDB | 2 · 候选 | 145.536 / 155.033 ms | 36.032 / 37.077 ms |
| MongoDB | 3 · 候选 | 144.564 / 146.195 ms | 34.289 / 35.810 ms |
| MongoDB | 4 · 对照 | 335.006 / 357.598 ms | 39.206 / 40.780 ms |
| ScyllaDB | 1 · 对照 | 689.114 / 701.757 ms | 113.677 / 115.981 ms |
| ScyllaDB | 2 · 候选 | 341.200 / 347.209 ms | 57.667 / 58.460 ms |
| ScyllaDB | 3 · 候选 | 364.895 / 394.922 ms | 113.890 / 116.809 ms |
| ScyllaDB | 4 · 对照 | 687.825 / 704.836 ms | 102.080 / 122.079 ms |

两库候选轮次的同键重放均达标。新建派发在两库仍超过门槛，MongoDB p95 严格低于 100 ms，ScyllaDB p95/p99 严格低于 150/200 ms。容量项 4.3 继续开放。

MongoDB 在 RF3 依次处于 3、2、1、3 个可用成员时完成恢复。单成员失效后核对原 400 项及派发键。失去多数派时四类请求均返回结构化 503，最长客户端往返 10,071.092 ms。恢复后同一真实 Runner 核对原 400 项和唯一恢复探针。Runner 以 0 正常退出并撤销凭证。按清理计划逐个核对原 ID，确认本轮 4 个容器、4 个卷和 1 个网络均已删除。

ScyllaDB 在 RF3 依次处于 3、2、1、3 个可用成员时完成恢复。单成员失效后核对原 400 项及派发键。失去多数派时四类请求均返回结构化 503，最长客户端往返 64.183 ms。恢复后同一真实 Runner 核对原 400 项和唯一恢复探针。Runner 以 0 正常退出并撤销凭证。按清理计划逐个核对原 ID，确认本轮 4 个容器、4 个卷和 1 个网络均已删除。

两库归档及独立校验结果可通过以下摘要核对。

- Linux amd64 原始制品归档 SHA-256 `9d318ea5bcb8ed9e9b7e180d513cd19fa72279fb60f63cca0413c115418e4d29`。
- MongoDB 原件归档 SHA-256 `b01c0dbc0d784c55c88ba36eeed453f9c74fc7ddbbbd9d9d7d11caf8b2f872b9`。
- ScyllaDB 原件归档 SHA-256 `481d0e056a4388c2541574af8abcbc4f7006c401bdcd7ef95616ac54455d7063`。

同一 `b2eebb15` 提交的正式 Platform 作业 52831074490 共 105 项，全部通过。从同次覆盖归档独立复算 Go 语句覆盖率为 84.8203%（146,539 / 172,764），达到 84.8% 门槛。 [Platform 验收](https://github.com/bingocatlion/agent-task/actions/runs/52831074490)

## 新建派发的容量差距

同一套 Windows 环境下，两库原有同键重放均通过容量门槛。新建派发需要完成额外的授权、持久化和排队操作，服务端样本仍超标。

两个候选轮次各 100 条服务端原始样本均已复算。以下各阶段 p95 从各自样本求得。部分阶段有嵌套关系，使用单条请求的原始耗时做扣时分析。

| 数据库 | 服务端阶段 | 第一轮候选 p95 | 第二轮候选 p95 |
| --- | --- | ---: | ---: |
| MongoDB | 准入等待 | 51.597 ms | 36.475 ms |
| MongoDB | 多数派写事务 | 51.641 ms | 62.481 ms |
| ScyllaDB | 目标权限及 Runner 复核 | 105.606 ms | 87.232 ms |
| ScyllaDB | 入队等待 | 89.141 ms | 114.903 ms |
| ScyllaDB | 命令持久化 | 44.982 ms | 42.079 ms |
| ScyllaDB | 票据挂接 | 37.422 ms | 40.378 ms |

逐请求假设准入等待为零后，MongoDB 的两轮 p95 仍为 110.090 和 124.509 ms。逐请求将入队等待、命令和挂接都按零计后，ScyllaDB 两轮 p95 仍为 191.705 和 182.611 ms。两组结果给出这些局部改动的理论节省上限。门槛使用原始服务端处理时间。

MongoDB 的 `387f0d51` 分段样本中，去除每条样本全部准入等待后重算 p95 仍为 107.537 ms。压缩两次固定 Runner 批次为一次多数派提交的估算，即使假定合并不增加处理量，p95 仍为 100.148 ms。该估算保留已测样本的其他耗时。后续需要同时减少提交批次和独立的串行阶段。

事务外快照与现有事务读取的时间戳选择不同。工作流修改或删除尚待多数派提交时，事务外快照可能读到旧版本。现有事务读取路径保留。

ScyllaDB 的 `387f0d51` 分段样本中，将每条请求的命令、票据挂接和全部入队等待从总耗时扣除，重算 p95/p99 仍为 153.828/165.141 ms。命令和封存按项目与派发键仲裁，固定 Runner 队列按 Runner 仲裁。若重排这两套分区的持久化边界，需要同时核对跨 Runner 同键冲突、撤权、原精确回执和后来读回的一致性。每个批次最多十条条件语句的约束继续生效。

ScyllaDB 的候选 `fc0c6e1c` 复用第一次队列头读取耗时，在原首批未满时附入已经就绪的 FIFO 请求。批次最多三项，读取失败按原路径处理。真库入队和 HTTP 共 23 项通过，两个新增本地队列竞态场景通过，Linux amd64 归档与二进制摘要已核对。单次热批次省时的估算不足以关闭容量项，实际 Windows 性能仍待测。 [专项验证](https://github.com/bingocatlion/agent-task/actions/runs/52832925599)

## 容量组件实验

MongoDB 8.0.32 的本机三节点副本集实测了每批 16 次 Runner 授权写入。批量方式把含提交的数据库命令从 17 次降到 3 次，p95 从 16.488 ms 降到 10.815 ms。中途会话到期、未提交数据隔离和回滚均通过。批量写每批只产生 1 至 2 个不同的毫秒时间戳。使用现有时间戳与运行 ID 的排序时，逆序 ID 夹具出现 57 至 120 对倒序。该方式留在测试提交 `5662a94f`。

测试提交 `80dbc17b` 增加 BSON 逻辑时间戳。在真实重新选主前后，共 48 条多数派提交的测试记录按逻辑时间戳保持 FIFO。两种实现均通过未提交隔离和回滚，跨会话过期边界暂停时判定时点不同。

批量方案含提交仅需 3 个数据库命令，原串行方案为 17 个。20 轮本地样本中，逻辑时间戳方案的 p95 为 13.952 ms，串行方案为 12.975 ms。这项试验保留在测试夹具。 [逻辑时间戳与选主回执](mantis-80dbc17b-mongodb-runner-logical-fence-rf3-receipt.json)

MongoDB 的派发键查询实验在原主节点快照事务内保留派生索引优先级，索引未命中时查询原命令。两次索引查询合为一次聚合。两个索引均使用 `_id`，查询计划没有集合扫描。

预热后的并发 20 未命中测试中，对照 p95 为 13.088 ms，两轮候选为 8.375 和 8.883 ms。带建连的首轮对照 p95 为 35.446 ms，原始回执保留该轮。

Go 候选 `9a6ff3ca` 的 17 项真库回归全部通过。已核对同提交未插桩的 Linux amd64 构建。Windows 诊断完成 40 项、并发 20。新建派发服务端 p95/p99 为 135.671/136.540 ms，同键重放为 34.310/36.532 ms。前一套同规模短测的新建派发 p95 为 150.014 ms。两套短测分别执行，认证、准入和事务耗时也不同。

本轮 40 项由原生 Runner 按原 Run ID 和派发键结算。Runner 已正常退出并撤销凭证。按测试归属清理后，无剩余容器、卷或网络。当前诊断的新建派发仍高于 100 ms 门槛。 [MongoDB 真库回归](https://github.com/bingocatlion/agent-task/actions/runs/52845848143)

对同轮最慢 10 项逐条核对，派发准备、准入等待和事务的中位耗时分别为 41.203、33.017 和 38.040 ms。对全部 40 项分别扣除每项实际的准入等待后，服务端 p95 为 102.654 ms。该计算用于定位耗时，正式门槛继续使用完整服务端耗时。

MongoDB 候选 `bffa7220` 用单条快照聚合读取固定 Runner 与项目成员，用单条快照查询读取有效 LOOP。两处读取合计由五次数据库命令减至两次。派发写入仍在多数派事务内复核授权并保存原回执。MongoDB 8.0.32 的本机三节点 Go 回归完成 12 个通过事件，夹具和进程已清理。Linux 真库 HTTP 分片的 24 项也全部通过。 [真库与制品回执](mantis-bffa7220-mongodb-dispatch-preflight-rf3-receipt.json) [HTTP 专项](https://github.com/bingocatlion/agent-task/actions/runs/52857578065)

带认证的三节点对照每轮完成 80 组读取，并发 20。两轮对照 p95 为 81.802 和 37.720 ms，候选为 6.998 和 6.610 ms。Runner 与项目查询各命中一条文档，项目表未出现集合扫描。这组数据衡量两段读取耗时。 [同提交 Linux amd64 制品](https://github.com/bingocatlion/agent-task/actions/runs/52855576410)

同提交在 Windows 三容器上完成 40 项、并发 20 的短测。新建派发服务端 p95/p99 为 110.911/111.669 ms，同键重放为 35.450/35.884 ms。此前同规模短测的新建 p95 为 135.671 ms。派发准备 p95 从 42.907 降至 23.726 ms。40 项均由真实 Runner 结算，凭证已撤销，4 个容器、4 个卷及 1 个网络已核对清理。 [Windows 短测回执](mantis-bffa7220-windows-mongodb-snapshot-preflight-diagnostic.json)

四个批次分别收纳 13、7、16 和 4 项。每组后批的准入等待约为 36.6 至 41.1 ms，共有 11 项新建派发达到或超过 100 ms。逐项扣除准入等待后重算 p95 为 80.299 ms。该结果确定了下一轮要验证的准入批次配置，正式门槛仍使用原始样本。

准入候选 `ce3e0c3c` 将兼容批写上限提高到 24。空闲通道仍先按 2.5 ms 收集。只有首批出现多个兼容请求且期限允许时，才延长到首个请求后的 5.5 ms。积压批次直接处理。真库回归通过，已核对同提交 Linux amd64 制品。 [固定派发回归](https://github.com/bingocatlion/agent-task/actions/runs/52859353495) [Linux 构建](https://github.com/bingocatlion/agent-task/actions/runs/52859353490)

同提交在 Windows 三容器短测完成 40 项，并发 20。两批各收纳 20 项，准入等待 p95 由上一轮的 40.006 ms 降为 5.875 ms。新建派发 p95/p99 为 104.464/105.858 ms，重放为 27.591/29.204 ms。新建派发仍高于 100 ms。40 项都由真实 Runner 结算，凭证已撤销，本轮 Docker 资源已清理。 [Windows 短测回执](mantis-ce3e0c3c-windows-mongodb-adaptive-burst-diagnostic.json)

本轮事务 p95 为 48.570 ms。提交后完成阶段 p95 为 19.645 ms，其中包含回读 Run。后续尝试用 MongoDB 8.0 的快照会话回读 Run 状态。需要验证多个集合保持同一读时点，并保持原有多数派写入与确认语义。

候选 `8176caa1` 仅在 MongoDB 8.0 固定派发成功后使用快照会话回读。Run 头、条目和附件使用同一读时点。旧版本和低于已确认版本的读取继续使用原事务。真实 MongoDB 验证了并发多数派删除后的跨集合一致性。 [真库及制品回执](mantis-8176caa1-mongodb-committed-readback-qa-receipt.json)

同提交的固定派发分片通过 36 个测试事件，HTTP 通过 24 项。Engine 首轮缺少 Bubblewrap，恢复原生沙箱环境后 8 项全部通过。三套夹具已清理，Linux amd64 制品已核对。 [Engine 复验](https://github.com/bingocatlion/agent-task/actions/runs/52864893986) [Linux 构建](https://github.com/bingocatlion/agent-task/actions/runs/52863904438)

同提交在 Windows 认证 TLS 三容器短测完成 40 项，并发 20。新建派发服务端 p95/p99 为 85.196/88.839 ms，同键重放为 26.326/27.230 ms。40 项新建派发均低于 100 ms。回读所在阶段 p95 由 19.645 降至 6.693 ms，事务 p95 为 43.740 ms。

40 项均由真实 Runner 结算，退出码为 0，凭证已撤销。4 个容器、4 个卷和 1 个网络已核对清理。四轮负载及故障恢复继续核验。 [Windows 短测回执](mantis-8176caa1-windows-mongodb-committed-readback-diagnostic.json)

随后以同一 `8176caa1` 发布制品完成 Windows 四轮 A/B/B/A。每轮 100 项、并发 20。两轮候选新派发 p95/p99 为 97.292/98.235 和 142.025/157.849 ms，同键重放 p95 为 35.371 和 30.852 ms。其中一轮超过 100 ms。 [完整负载回执](mantis-8176caa1-windows-mongodb-rf3-preverification.json)

准入等待 p95 由第一候选轮的 15.966 ms 升至第二候选轮的 53.743 ms，事务阶段 p95 分别为 61.533 和 63.036 ms。超标轮出现 12+8、17+3 和 14+6 的分批。将该轮各项的准入等待从原始服务端耗时扣除后，重算 p95 仍为 103.525 ms。该估计用于定位后续优化，验收仍按实际服务端样本计算。 [逐轮阶段耗时](mantis-8176caa1-windows-mongodb-rf3-phase-analysis.json)

四轮 400 项和 24 项预热均由真实 Runner 结算。失去多数派时四类请求返回结构化 503，服务端最长 10.001 秒。恢复后从同一进程核对原任务和恢复探针，Writer 和 Runner 身份保持一致。Runner 退出码为 0，凭证已撤销，核对本轮独占资源已清理。

候选 `671f66ea` 保留 2.5 ms 空闲窗口和 24 项批宽。仅在同一通道已有至少 8 项兼容请求，且基础窗口后至少又到 2 项时延长，最长为 9.5 ms。真库固定派发 36 项、HTTP 24 项、原生 Runner 8 项均已通过。Windows 容量仍待验证。 [专项回执](mantis-671f66ea-mongodb-sustained-burst-qa-receipt.json)

在 `671f66ea` 上启用事务计时的探针 `5171b067` 完成 Windows 认证 TLS 三容器测试。100 项、并发 20，新派发 p95/p99 为 91.672/95.901 ms，最大 96.512 ms。五批各收纳 20 项，准入等待 p95 为 9.300 ms，事务 p95 为 44.308 ms。

事务分段 p95 为 Runner 检查 19.688 ms、提交 9.872 ms、写入 7.046 ms、预约检查 1.719 ms 和批命令编码 0.614 ms。100 项均由真实 Runner 结算，已撤销凭证并核对资源清理。该探针的单轮结果需要由 `671f66ea` 制品的四轮测试复验。 [事务分段回执](mantis-5171b067-windows-mongodb-transaction-phase-diagnostic.json)


未启用事务探针的 671f66ea 完成 Windows 四轮容量和故障恢复。两轮候选新派发服务端 p95/p99 为 121.282/122.578 和 119.820/120.993 ms，均超过新建派发 p95 100 ms 的要求。本轮保留 400 项及 24 项预热的真实 Runner 证据，恢复后复核原任务并撤销凭证，独占 Docker 资源已清理。 [四轮与故障恢复回执](mantis-671f66ea-windows-mongodb-rf3-preverification.json)

两轮候选的准入等待 p95 为 20.795 和 20.357 ms，事务 p95 为 70.465 和 59.241 ms。将等待分别从原始样本中扣除后，两轮 p95 估计为 105.974 和 98.977 ms。这批样本同时指向事务和排队。后续需要在完整负载中采集分段耗时，验收继续使用未扣减的服务端样本。

候选 `88833865` 对同项目固定派发先查最新项目成员权限。批内首项保持 Runner 授权围栏写入，后续逐项读取主库时钟并重新核验会话到期。真实 MongoDB 固定派发 37 项、HTTP 25 项、原生 Runner 8 项通过，已验证批内到期在提交前回滚。Linux amd64 制品已构建，Windows 四轮容量继续复验。 [专项回执](mantis-88833865-mongodb-writer-clock-ci-receipt.json)

MongoDB 候选 `88833865` 在 Windows 单机认证 TLS 三容器完成四轮 A/B/B/A。两轮候选各 100 项、并发 20，新建派发服务端 p95/p99 分别为 79.331/80.903 和 139.336/143.304 ms，重放 p95 为 32.986 和 30.872 ms。第二轮候选新建派发超过 100 ms。已核对 400 项及 24 项预热的真实 Runner 结算、全量故障恢复、凭证撤销和本轮 Docker 资源清理。 [四轮回执](mantis-88833865-windows-mongodb-rf3-preverification.json)

复算原始样本，第二轮候选 20 项达到或超过 100 ms。这 20 项都记录到 105.077 ms 的事务耗时和 12.522 ms 的重试耗时。两轮候选的准入等待 p95 为 6.558 和 9.225 ms。准备在同一制品与并发配置下捕获具体重试操作。 [分段核验](mantis-88833865-windows-mongodb-retry-phase-audit.json)

用同一 MongoDB 制品补跑 100 项、并发 20 的重试归因短测，新建派发 p95 为 109.168 ms，重放 p95 为 31.905 ms。本轮未出现事务重试，仍有 20 项达到或超过 100 ms，这 20 项来自同一个耗时 60.848 ms 的事务批次。真实 Runner 已结算并撤权，本轮 Docker 资源已清理。 [专项回执](mantis-88833865-windows-mongodb-retry-source-diagnostic.json)

启用操作级计时的 MongoDB 候选 `0c1167d1` 完成 100 项、并发 20 的 Windows 短测。新建派发 p95 为 129.034 ms，重放 p95 为 27.034 ms。同次突发的首批为 9 项，提交耗时 30.768 ms。随后 11 项使用相同的 37.910 ms 事务，其提交为 7.624 ms。最慢的请求分布在目标预检、引擎准备和准入等待，三阶段观测到的最大耗时分别为 49.946、50.502 和 66.480 ms。100 项均由真实 Runner 结算，凭证已撤销，本轮 Docker 资源已核对清理。 [分段回执](mantis-0c1167d1-windows-mongodb-fence-and-clock-phase-diagnostic.json)

用同一 `0c1167d1` 制品对照 MongoDB 与执行进程的 CPU 亲和配置，保持容器拓扑、认证 TLS 和并发 20。100 项新建派发 p95 为 148.363 ms，高于此前 129.034 ms；重放 p95 为 42.961 ms。本轮同一个重试批次中的 16 项在 Runner 围栏写入阶段记录了写冲突，所记录的重试耗时为 15.910 ms。写冲突的另一个写入方仍待确认。100 项由真实 Runner 结算，凭证已撤销，测试资源已清理。 [CPU 亲和对照回执](mantis-0c1167d1-windows-mongodb-cpu-affinity-diagnostic.json)

同一 MongoDB 制品在三容器 RF3 夹具启用限范围采样后，100 项新派发的服务端 p95 为 159.860 ms，重放 p95 为 33.611 ms。服务端记录 6 项分桶写入重试和同一批 20 项 Runner 围栏重试。数据库侧只留存测试开始约 91 秒后的 466 条操作，覆盖约 14.5 秒，其中有 51 次注册表写锁和 15 次心跳状态更新。采样未捕获派发授权围栏操作或冲突码，无法识别与之竞争的写入者。本轮带采样开销，仅用于诊断。100 项由真实 Runner 结算，探针的 4 个容器、4 个卷和 1 个网络已删除。 [MongoDB 注册表争用诊断回执](mantis-0c1167d1-windows-mongodb-runner-contention-diagnostic.json)

独立 MongoDB 真库回归暂停首次派发授权写，让正常 Runner 心跳先提交，再发送授权围栏。服务端在 Runner 围栏记录写冲突，整批只重试一次，按原顺序持久化，并能按两个原派发键重放。该回归证明心跳可在此时序触发争用。Windows 32 MiB 采样短测取证时 Docker Desktop 的 WSL 后端停止，仍需恢复原夹具并核对采集窗口与清理。原 Windows 冲突涉及哪条写入路径尚待确认。 [MongoDB 心跳与围栏争用回执](mantis-mongodb-fixed-dispatch-heartbeat-fence-conflict-qa.json) [独立 MongoDB CI](https://github.com/bingocatlion/agent-task/actions/runs/52905845184)

Docker Desktop 恢复后从原 Windows 三容器 MongoDB 夹具取回 100 项、并发 20 的完整短测与 Runner 结算记录。新派发服务端 p95/p99 为 94.403/95.236 ms，重放 p95 为 27.793 ms。原 Runner 正常退出、凭证已撤销，验收专用的 4 个容器、4 个卷和 1 个网络已核对移除。数据库采样未能导出，未形成争用来源证据。结果覆盖一轮诊断，四轮容量与多数派故障复验仍按原门槛执行。 [恢复后取回的短测与清理回执](mantis-0c1167d1-windows-mongodb-full-window-runner-contention.json)

对照同一制品的原始样本，达标短测按共享事务耗时归组为 5 组，每组 20 项，服务端未记录写冲突重试。准入等待 p95 为 9.137 ms。上一轮 159.860 ms 的短测中，准入等待 p95 为 63.348 ms，共有 26 项携带两个批次的重试记录。该差异仍需在四轮正式负载中复现。

Windows 上对整仓候选 `7dfa675e` 的官方 Linux amd64 制品完成了 MongoDB A/B/B/A 容量与故障恢复复验。两个候选轮次新派发服务端 p95 为 99.991 和 93.791 ms，重放 p95 为 29.455 和 26.090 ms，均低于 100 ms。400 项正式负载和 24 项预热均由真实 Runner 结算。四轮审定了降级、失去多数派及恢复，失去多数派时服务端最长约 10.002 秒返回。Runner 正常退出、凭证撤销及专用 Docker 资源移除已核对。候选第二轮距门槛 0.009 ms，20 项共享一个事务重试标记。双库最终验收仍需要在同一份最终制品上通过 ScyllaDB。 [MongoDB 四轮与恢复回执](mantis-7dfa675e-windows-mongodb-rf3-preverification.json) [候选轮次耗时阶段](mantis-7dfa675e-windows-mongodb-rf3-preverification-phase-summary.json)

ScyllaDB 在隔离测试提交 `87caf3b7` 中验证四票分页的 CQL 批次。换页批次最多使用十条条件语句，保留每张票和操作的独立回执。首轮托管 CI 的第三个节点因 Linux AIO 配额不足未启动。隔离测试机调整配额后，三成员试验通过，清理退出码为 0。

24 张就绪票的三票对照需要 8 次提交，用时 26.401 和 26.039 ms。四票分页需要 6 次提交，用时 21.802 和 62.737 ms。四票方案在真实换页提交的确认丢失后保留精确重放。它也通过了独立会话取消非队首票并预留队首的检查。

八票模型需要 3 次提交，但最多保存 32 条精确操作回执。该模型只验证 CQL 语句形状。 [ScyllaDB 三节点试验](https://github.com/bingocatlion/agent-task/actions/runs/52845847494)

ScyllaDB 候选 `8cca56db` 在持久化派发命令期间预读固定 Runner 的首个冷队列头。首批只使用一次，陈旧读由原条件写识别并重新核对。真实 CQL 执行分片通过 7 项，HTTP 分片通过 15 项，并发竞争检查通过 8 项。核对了空队列、并发修改、预读失败、FIFO 和派发回执。 [真库回执](mantis-8cca56db-scylladb-prepared-cold-head-ci-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/52855314129)

同提交的 ScyllaDB Windows 短测以并发 20 完成 20 项。新建派发服务端 p95/p99 为 292.543/300.202 ms，重放为 52.621/52.670 ms。入队等待 p95 为 57.341 ms，此前同规模短测为 79.133 ms。新建仍超过 150/200 ms 门槛。 [Linux 构建](https://github.com/bingocatlion/agent-task/actions/runs/52857240590)

真实 Runner 结算 20 项后正常退出，凭证已撤销。已核对清理本轮 4 个容器、4 个卷和 1 个网络。首轮启动因 Docker 网段重叠终止。该轮部分资源已按归属清理，原有网络保留，随后用单独网段完成短测。 [Windows 短测回执](mantis-8cca56db-windows-scylladb-prepared-cold-head-diagnostic.json)

ScyllaDB 三成员真库实验验证了 6 种成功的条件写回执。另一会话通过 `LOCAL_SERIAL` 读到了持久化时钟。单语句和批量回执均未包含该值。入队、挂接、取消三个阶段的队列回执相同，命令版本依次为 1、2、3。该结果支持保留现有挂接的命令读取和条件写。 [真库实验回执](mantis-7f4e8bd1-scylladb-rf3-attach-proof.json) [实验 CI](https://github.com/bingocatlion/agent-task/actions/runs/52862033409)

候选 `35838ec4` 在项目写权限通过后，并行执行固定 Runner 派发的工作流读取与重放查找。精确重放可直接返回并取消工作流读取。未命中的请求仍执行工作流、沙箱和 Runner 校验。真实 HTTP 回归通过，已复核 Linux amd64 制品。 [真库及制品回执](mantis-35838ec4-scylladb-overlapping-workflow-qa-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/52861690543)

Windows CPU 核对显示，原 ScyllaDB 各容器的 4 个逻辑核来自 2 个物理核。后续重新绑定 4 个不同物理核，运行端使用另 16 个物理核。用同一 `8cca56db` 制品、TLS 与多数派配置复跑 20 项。

新建派发 p95/p99 为 279.088/287.041 ms，重放为 53.501/54.644 ms。该轮超过 150/200 ms 门槛，20 项均由真实 Runner 结算。凭证已撤销，测试容器、卷和网络已清理。 [CPU 对照短测回执](mantis-8cca56db-windows-scylladb-exclusive-core-diagnostic.json)

按这一轮的逐请求样本估算，把工作流读取与重放查找重叠，p95 为 263.993 ms。在同一计算中，再扣除 Runner 首次读取和全部入队等待，p95 仍为 183.752 ms。该估算用于区分各阶段的改造空间，容量门槛继续使用原始服务端耗时。

## MySQL 运行工作区兼容性

针对 2.1，独立测试候选 `7255e7e7` 在执行库使用既有迁移流程建立的 MySQL 8.4.13 上增加同步、异步工作区恢复合同。核对原归档字节、准备状态、工作区详情、目录和文件 SHA-256。Owner 可恢复，只读成员可查看，外部账号被拒绝。SQLite 的同一套同步与异步用例通过。MySQL 分片共确认 36 个必测项及子项，夹具和清理退出码均为 0。

Platform 的覆盖汇总已新增两项工作区恢复合同校验。最初专项 CI 在读取已生成回执的步骤退出，原件显示两种数据库的用例通过。改用逐项核对回执字段后复验通过。 [MySQL 与 SQLite 专项验收](https://github.com/bingocatlion/agent-task/actions/runs/52835936464)

普通运行列表补充了迁移后 MySQL 的真实回归。旧需求仅在 JSON 中记录项目时，原总列表显示了所属项目的运行。加入项目筛选会遗漏同一条运行。复现提交 `c8f1b6dd` 命中该失败。

修复提交 `d7b3193d` 复用需求归属查询，保留显式归属、项目隔离和原有排序。查归属失败时返回 503。MySQL 两轮均核对夹具清理为 0，SQLite 原用例也通过。 [修复前后真库验证](https://github.com/bingocatlion/agent-task/actions/runs/52840396426)

已独立核对同提交的 MySQL 适配器归档。MySQL 8.4.13 完成 49 项适配器用例和 46 项应用合同。迁移文件、覆盖率文件的 SHA-256 及清理回执均吻合。 [MySQL 适配器验证](https://github.com/bingocatlion/agent-task/actions/runs/52841660107/job/163576588852)

工作区与运行列表两项合同已纳入测试候选 `d7b3193d`。同提交的迁移后 MySQL 执行分片完成 37 项，经归档核对包含同步、异步恢复与运行列表筛选。夹具和清理退出码均为 0。 [迁移后 MySQL 执行分片](https://github.com/bingocatlion/agent-task/actions/runs/52841660107/job/163576589740)

正式 Platform 首轮的 Hub MongoDB 作业达到 10 分钟上限，连带两个汇总检查未通过。第二次尝试在同一提交复跑该作业及其依赖检查，三项均通过。已逐项核对 105 个成功作业，并依据原始覆盖归档独立复算为 84.8218%（146,545 / 172,768）。OpenSpec 2.1 验收关闭。 [Platform 第二次尝试](https://github.com/bingocatlion/agent-task/actions/runs/52841660107/attempts/2)

合并候选 `7dfa675e` 的正式 Platform 首轮有 102 项通过。ARM64 历史恢复作业在拉取镜像时被拒绝，依赖该作业的覆盖率和总门禁同时失败。同一提交复跑后 105 项全部通过。根据归档独立复算 Go 覆盖率为 84.8458%（146,790 / 173,008），超过 84.8% 门槛。4.3 Windows 双库容量验收仍开放。 [Platform 复跑回执](mantis-7dfa675e-platform-coverage-52889922411-attempt-2-receipt.json)

对 ScyllaDB 的逐请求模型显示，独占核样本叠加工作流与 Runner 开场读的理想重叠后，新派发 p95/p99 估计为 242.960/250.757 ms。继续按理想八票批次缩短入队等待，估计为 202.382/203.131 ms。模型保留 Runner 关闭复验及命令挂接。这些数值来自原始样本重算。 [阶段耗时模型](mantis-scylladb-rf3-serial-admission-phase-model.json)

准备在真实 ScyllaDB 上先验证八票布局。设计为每批写一条队列头、一条顺序页及八条独立票据回执，同一分区最多十条语句。需要验证丢确认后的精确重放、取消与抢占竞态，以及旧写入端的隔离。产品路径保留入队确认后的挂接时间与写入。

测试提交 `fd1cf9d6` 已在真实 ScyllaDB 三成员中复现八票十语句。丢确认后的八个原回执均可独立读取，同操作键指向另一 Run 时整批拒绝。另一会话取消非队首票和占用队首成功，陈旧写入被拒绝。

混用结果阻挡上线。旧写入端能读取初始回执，却会漏读新版当前票据，跳过较早的队首，并可能用另一个操作键重复加入同一 Run。启用新版前需要隔离旧写入端并验证迁移期间的读取。本轮真库夹具已清理。 [真库回执](mantis-fd1cf9d6-scylladb-rf3-fifo-v2-proof.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/52870189690)

ScyllaDB 的八票原型继续在隔离 RF3 夹具验证版本围栏。新格式启用后，旧写入端的陈旧 CAS 和新写入均被拒绝，旧版本仍可读回同键的原始回执。启用条件包括无排队、无占用和无待确认转换，原有序号保持连续。八票批次仍为十条语句，三个节点及清理回执均已核对。这一验证覆盖隔离夹具中的围栏，产品路径和 Windows 容量尚待复验。 [专项回执](mantis-scylladb-fifo-v2-legacy-fence-rf3-qa.json)

新版队列在三成员真库保留历史终态票据，并拒绝使用同一历史 Run 另建票据。旧 Worker 跳过无法核验的新版名额条目，新版 Worker 列表使用新版当前票据核对持久索引。释放提交确认丢失后，另一会话可按原操作键读回精确结果。陈旧确认未移除新版待确认项，实际占用与索引均已释放。本次核对覆盖隔离真库夹具，尚待接入完整执行流程并做容量复验。 [Worker、历史票据与释放回执](mantis-scylladb-fifo-v2-worker-ticket-bridge-rf3-qa.json)

同一 Runner 分区的 20 项入队对照在 ScyllaDB 三成员真库完成。两种格式按 A/B/B/A 顺序各测 12 次，八票格式每批仍核验一次历史别名。每轮顺序提交次数从 8 降到 4，入队 p95 从 25.325 ms 降到 17.855 ms。六个对照块的入队总耗时中位数均缩短。三个成员在测试前后均存活，夹具已清理。此结果只覆盖队列，Windows 完整服务端容量仍待验证。 [ScyllaDB 批次真库对照回执](mantis-scylladb-fifo-v2-batch-timing-rf3-qa.json)

项目自动派发与固定派发共用同一 Runner 名额。三成员真库验证，仍有自动派发占用或待确认释放时，启用八票格式会被拒绝。排空后启用，已释放票据和既有原操作回执仍可读。旧版自动派发无法在八票队列头上提交新名额，且没有写入票据、操作回执或 epoch 围栏。新版自动派发兼容仍是上线条件。三个成员在测试前后均在线，夹具已清理。 [项目自动派发专项回执](mantis-scylladb-fifo-v2-project-auto-boundary-rf3-qa.json) [三成员专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/52904172082)

隔离三成员真库中，格式感知候选沿用同一套自动派发占用、撤销和回执写入。较新的自动派发无法越过固定队首，较早的自动派发可获得名额，固定派发会计入这一占用。对端能核对自动派发的原始回执和 Worker 候选。释放后同一 Run 可进入下一 epoch，重放旧释放不改变新名额。旧读端仅使用原票据结构，旧释放无法跨过八票格式围栏。五项回归通过，三个成员及夹具清理均已核对。目录升级、正式 API 和 Worker 接线以及 Windows 容量仍待完成。 [固定派发与项目自动派发兼容回执](mantis-scylladb-fifo-v2-project-auto-compatibility-rf3-qa.json) [三成员专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/52908308874)

八票格式的自动派发活动票据已改用独立行类型。三节点复验确认，旧 Worker 的当前票据查询和候选列表均无法识别新版 Auto 票据。已有旧版历史的 Run 可进入新版下一 epoch，旧终态仍可读，固定派发也不能用同一 Run 重复入队。五项专项回归通过，三个成员与夹具清理均已核对。正式目录、API、Worker 和容量接线继续推进。 [新版 Auto 票据与旧 Worker 围栏回执](mantis-scylladb-fifo-v2-auto-current-row-rf3-qa.json) [三节点 CI](https://github.com/bingocatlion/agent-task/actions/runs/52910849113)

三成员 ScyllaDB 已通过八票目录的实际迁移。旧目录审计记录和 Runner 的占用、票据、原回执保持可查询。存在在线 Worker 时升级被拒绝，离线升级后原 Run 家族和 MR 能力仍可加载，重复升级读回同一条审计记录。迁移命令已通过编译，目录升级本身不启用八票队列。 [三成员目录迁移与 CLI 回执](mantis-scylladb-packed-fixed-admission-catalog-rf3-qa.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/52913534795)

实际 ScyllaDB 队列已在三成员真库通过新旧格式回归。目录升级并排空 Runner 后，启用命令可为该 Runner 启用八票入队。固定派发按顺序领取和释放，自动派发用独立的当前票据，两者仍共享 Runner 名额。旧格式保留原批量宽度。CLI 编译和夹具清理已通过。Windows 的对照组需要在四轮中继续使用同一 Runner 和同一数据库，旧版能否在新目录上按原验收步骤运行仍待验证。 [队列与启用命令回执](mantis-scylladb-packed-fixed-admission-runtime-rf3-qa.json) [三成员 CI](https://github.com/bingocatlion/agent-task/actions/runs/52916801092)

ScyllaDB 固定派发在确认原派发键未命中后，把 Runner 开场读取放到准备阶段。三成员真库和 HTTP 回归通过，收尾仍读取最新 Runner 权限，撤销共享时不留下可重放的任务，同键重放返回原 Run。该测试验证授权时序，Windows 全链路性能待测。 [Runner 开场预读与收尾权限回执](mantis-scylladb-fixed-dispatch-opening-prefetch-rf3-qa.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/52913388583)

集成候选 `d22f2448` 已核对发布模式 Linux amd64 Execution 和 Runner 的源码树、构建归档、ELF 与单独摘要。八票队列和 Runner 开场预读已进入同一制品。正式容量与覆盖门槛按这一源码单独核对。 [构建回执](mantis-d22f2448-linux-amd64-build-receipt.json) [整仓 CI](https://github.com/bingocatlion/agent-task/actions/runs/52919436739)

同一 Windows 三容器和同一个真实 Runner 各执行旧队列、八票队列 100 项，并发均为 20。新派发服务端 p95/p99 分别是 281.170/302.878 ms 和 866.153/969.719 ms，均超过 150/200 ms。八票入队等待 p95 从 105.352 ms 降至 23.137 ms。升级后 Run 命令写入阶段的 p95 从 45.398 ms 升至 749.812 ms。这次升级同时启用了额外的目录能力，需进一步分解运行索引、报表索引、工作流围栏和命令写入。原对照版明确拒绝新目录账本。两轮共 200 项及 12 项预热均核对原 Run，Runner 正常退出且凭证已撤销。已清理 4 个容器、4 个卷和 1 个网络。 [真实 Runner 对照回执](mantis-d22f2448-windows-scylladb-packed-capacity-diagnostic.json)

集成候选的首次整仓 CI 有 100/105 项通过。两个 ScyllaDB 分片用单节点夹具执行 RF3 测试，已修订夹具并安排三节点复验。MongoDB 原生恢复分片的一项审批回归首轮失败，同提交独立重跑已通过。整仓 Go 覆盖率门槛尚未验证。 [整仓 CI 回执](mantis-d22f2448-platform-52919436739-attempt-1.json)

ScyllaDB 报表目录本进程降争用候选在并发 20 时完成 80 次独立命令写入，命令阶段 p95 为 45.559 ms。该测试在三成员 Linux 集群上使用单副本 keyspace。Go 用例通过，外围脚本因检查了另一个队列测试的标记而失败，夹具清理成功。后续比较已改为相同的三副本 keyspace，验证报表候选与计数的一次原子读取。Windows 正式容量门槛继续开放。 [命令阶段回执](mantis-scylladb-report-candidate-guard-52926453252.json) [Linux 专项](https://github.com/bingocatlion/agent-task/actions/runs/52926453252)

整仓 ScyllaDB 按 keyspace 副本数分别执行测试。原有单副本用例使用原夹具，三个 RF3 用例在对应作业内单独使用三成员夹具。根据首次整仓 CI 的五个真实测试计划复算，221 项用例各分配一次，覆盖率门槛仍是 84.8%。两组修订后的真实作业已通过，详情见下。 [221 项分配核对](mantis-scylladb-platform-replica-inventory.json)

三成员 Linux 集群上的三副本对照中，仅降争用与合并报表目录读取的两组候选各完成 80 项并发命令写入，并通过项目、需求和 Run 报表目录回归。观测到的命令 p95 分别为 68.548 ms 和 64.521 ms，报表索引 p95 分别为 23.622 ms 和 15.272 ms。合并读取的候选进入 Windows 制品构建。该结果覆盖命令写入阶段，正式 Windows 服务端容量仍待验收。 [三副本对照回执](mantis-scylladb-report-snapshot-rf3-52927924132.json) [Linux CI](https://github.com/bingocatlion/agent-task/actions/runs/52927924132)

工作流权威读取候选已通过 Linux 三成员、三副本复验。并发 20 的 80 项命令写入中，权威读取 p95 为 6.013 ms，上一候选观测值为 33.413 ms。命令阶段整体 p95 为 68.755 ms，上一候选为 64.521 ms。已核对并发删除、重放和原审批绑定恢复，并用集成源码构建下一轮候选制品。Windows 正式容量和故障恢复仍开放。 [工作流围栏与时延回执](mantis-scylladb-workflow-authority-rf3-52930159672.json) [Linux CI](https://github.com/bingocatlion/agent-task/actions/runs/52930159672)

整仓 ScyllaDB 的两个修订分片已通过。单副本用例分别通过 43 和 42 项，三副本用例分别通过 1 和 2 项。已核对原用例分配、三个成员的前后状态和夹具清理。 [两组分片回执](mantis-scylladb-platform-replica-recheck-52928940773.json)

集成候选 `2f86d75b` 的 Linux amd64 Execution 和 Runner 发布构建已校验。ScyllaDB 和 MongoDB 的下一轮 Windows 夹具均已用这份制品准备。整仓 CI 使用同一源码。 [构建回执](mantis-2f86d75b-linux-amd64-build-receipt.json) [整仓 CI](https://github.com/bingocatlion/agent-task/actions/runs/52931925150)

Windows 重启后已读回 MongoDB 候选 `d22f2448` 的 400 项正式派发和 24 项预热。候选两轮新派发服务端 p95 分别为 93.426 ms 和 107.786 ms。第二轮 20 项超过门槛的请求共用一次 62.909 ms 的事务。单成员下线阶段核对了原 400 项 Run 和派发键，以及恢复探针尚未创建。随后 Windows 重启，剩余多数派拒绝、恢复和 Runner 退出未取得回执。已核对清理本轮 4 个容器、4 个卷和 1 个网络。 [原始样本复核与清理回执](mantis-d22f2448-windows-mongodb-prefault-capacity.json)

Windows 使用相同的 `8cca56db` 二进制、内网隔离和独占核配置运行 Linux AIO 对照。三成员保留认证 TLS、RF3 和多数派写入。使用现有内核配额，预算为 18,456 个 IOCB。每库分片的网络 IOCB 上限为 512。

20 项、并发 20 的新派发服务端 p95/p99 为 314.767/315.184 ms。前一轮同样负载的 epoll 为 279.088/287.041 ms。本次没有采用 Linux AIO 作为验收配置。20 项均由真实 Runner 结算，凭证已撤销，4 个容器、4 个卷和 1 个网络已核对清理。 [Windows 对照回执](mantis-8cca56db-windows-scylladb-linux-aio-diagnostic.json)

在 ScyllaDB 候选 c838a25f 中，同一 Bearer 凭证只可合并尚未开始的首次数据库读取。过期检查、触碰写入和撤销复核仍按请求执行。真实 RF3 测试通过了同批不同过期时间、取消等待和对端撤销后的新读取。三节点测试夹具已清理。

首轮两个测试在建表阶段用完单副本夹具的 45 秒期限。复验采用已有 RF3 夹具的初始化配置，保持相同产品提交。此项尚未测量 Windows 容量。 [认证回执](mantis-c838a25f-scylladb-rf3-token-cohort-qa.json) [RF3 CI](https://github.com/bingocatlion/agent-task/actions/runs/52877822372)

测试提交 11325dc8 在独立 ScyllaDB RF3 中对比入队确认后的命令读取。并发 20 的两轮全量 LOCAL_SERIAL 读取 p95 分别为 6.504 和 7.812 ms，同一小投影的 LOCAL_QUORUM 为 2.031 和 2.012 ms。对端取消后旧版本 CAS 被拒绝。测试丢弃 CAS 成功回执后，通过既有精确确认读回唯一事件。该结果用于验证单次读取，Windows 完整派发尚未测量。 [独立真库回执](mantis-11325dc8-scylladb-rf3-attach-clock-projection-qa.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/52880865345)

ScyllaDB 候选 `ec22f2af` 在三成员 RF3 真库通过已确认挂接、失效围栏和回退读取的专项用例。同一作业中，三个关联用例在建表阶段超过旧夹具的 45 秒时限。复跑让各项使用 RF3 夹具及三分钟初始化时限，四项全部通过。复跑前后均为三个在线节点，夹具已清理。Linux amd64 制品已核对。 [首轮 CI](https://github.com/bingocatlion/agent-task/actions/runs/52885613545) [RF3 复跑](https://github.com/bingocatlion/agent-task/actions/runs/52887384206) [专项回执](mantis-ec22f2af-scylladb-guarded-attach-rf3-ci-receipt.json)

ScyllaDB 同候选 `ec22f2af` 在 Windows 认证 TLS 三容器完成 20 项、并发 20 短测。新建派发服务端 p95/p99 为 205.039/214.951 ms，重放为 74.376/74.414 ms。同绑核基线的新建派发为 279.088/287.041 ms。本轮新建派发仍超过 150/200 ms。20 项均由真实 Runner 结算，凭证已撤销，已核对清理本轮 4 个容器、4 个卷和 1 个网络。 [Windows 短测回执](mantis-ec22f2af-windows-scylladb-dispatch-phases.json)

本轮入队等待 p95 为 68.003 ms，挂接 p95 为 21.642 ms。逐项扣除全部入队等待后，重算的新建 p95 为 143.003 ms。该推算用于定位耗时，容量门槛继续使用完整服务端时间。

集成候选 `2f86d75b` 在 Windows 认证 TLS 三容器 RF3 上用同一 Runner 完成两组各 100 项、并发 20 的 ScyllaDB 对照。v25 与升级后 v43 的新派发服务端 p95/p99 分别为 208.578/216.522 ms 和 426.109/447.294 ms。原 200 项全部结算，Runner 已退出并撤销凭证，清理了本轮 4 个容器、4 个卷和 1 个网络。旧制品拒绝打开 v43 迁移账本，两组对照不构成正式四轮容量验收。 [Windows 对照回执](mantis-2f86d75b-windows-scylladb-packed-capacity-diagnostic.json)

v43 的 Run 命令写入 p95 为 275.603 ms，v25 为 32.722 ms。工作流引用预留 p95 为 137.494 ms，其中分区围栏 p95 为 110.804 ms。报表 Run 索引 p95 为 129.973 ms，分桶读取和条件提交分别为 17.879 ms 和 21.367 ms。各阶段百分位不能相加。入队等待 p95 已从 72.541 ms 降到 32.930 ms。下一轮优先检查工作流冷分区和报表分桶的发布等待。

候选 `e9aa70d2` 在 Linux RF3 通过了升级目录的 Runner 开场预读、工作流及报表围栏测试。同次运行中，单副本计时测试在三成员夹具初始化阶段超过 45 秒，因此整次专项作业失败。单副本计时断言由正式 Platform 的原单副本阶段复验。已校验相同源码的 Linux amd64 制品。 [RF3 专项](https://github.com/bingocatlion/agent-task/actions/runs/52935061071) [构建回执](mantis-e9aa70d2-linux-amd64-build-receipt.json) [整仓 CI](https://github.com/bingocatlion/agent-task/actions/runs/52937336551)

Windows v43 的 100 条原始派发中，逐条从报表索引耗时扣除已计量的分桶读取和条件提交后，剩余耗时 p95 为 86.035 ms。该差值用于定位，候选已加入独立发布排队计时。工作流冷分区在同一次多数派条件写入创建分区头和首条预留，两条独立会话的冻结、预留与恢复围栏均通过三节点 RF3 回归。

候选 `2e5d1ac9` 将同一报表分区已经等待的不同候选合并提交，每批最多八条候选及一条计数更新。三节点 RF3 复验核对了重复候选只计一次、完整目录读回、工作流围栏及原派发重放。两个夹具前后各有三个在线成员，资源清理通过。已验证相同源码的 Linux amd64 执行服务和 Runner 制品。需在 Windows 核对整条请求耗时。 [RF3 回执](mantis-scylladb-rf3-report-and-workflow-write-regressions.json) [发布构建](mantis-2e5d1ac9-linux-amd64-build-receipt.json)

候选 `e9aa70d2` 整仓 CI 的 SQL 065 历史回放在普通 MySQL 运行进入网页审批后失败，安全回执只定位到提交审批请求，夹具清理通过。已用更新候选安排独立真库复跑并补采经过限制的 HTTP 状态。 [SQL 065 失败回执](mantis-e9aa70d2-platform-sql065-approval-52937336551.json)

Windows MongoDB 的 `2f86d75b` 制品已收齐 A/B/B/A 四轮 400 项、24 项预热及恢复探针。候选两轮新派发服务端 p95 为 119.777 和 109.966 ms，重放 p95 为 31.757 和 26.852 ms。两轮新派发均超过 100 ms，分别有 45 和 10 项达到或超过门槛。后一轮的 10 项慢请求共用 51.654 ms 的事务，其中含 17.140 ms 重试，准入等待超过 34 ms。此轮收集了重试总耗时，下一轮诊断需保留操作级归因。单成员掉线、失去多数派拒写与恢复后接续均通过。失去多数派时服务端最长拒绝耗时为 10.001 秒。Runner 正常退出，凭证撤销，已核对清理本轮 4 个容器、4 个卷和 1 个网络。 [MongoDB 四轮与恢复回执](mantis-2f86d75b-windows-mongodb-rf3-preverification.json)

整仓候选 `e9aa70d2` 的 Platform 105 项中通过 102 项，其中 ScyllaDB 原计时分片已通过。SQL 065 历史恢复作业、Go 覆盖率作业和发布汇总失败。新版 `2e5d1ac9` 在独立真库复验中通过普通 MySQL Runner 执行、网页审批、历史记录读回与发布校验，专用资源已清理。已启动同提交的完整 Platform，整仓覆盖率仍待汇总。 [上一轮 Platform 回执](mantis-e9aa70d2-platform-52937336551-attempt-1.json) [SQL 065 真库复验](mantis-2e5d1ac9-sql065-historical-approval-52942816995.json) [新版 Platform](https://github.com/bingocatlion/agent-task/actions/runs/52944651915)

Windows ScyllaDB 的 `2e5d1ac9` 完成 v25 和升级后 v43 各 100 项、并发 20 的同 Runner 对照。新派发服务端 p95/p99 分别为 238.977/265.406 ms 和 404.346/454.533 ms。两组均超过门槛。已核对 200 项原任务结算、Runner 退出和撤权，以及 4 个容器、4 个卷和 1 个网络的清理。 [Windows 对照回执](mantis-2e5d1ac9-windows-scylladb-packed-capacity-diagnostic.json)

与上一集成候选的 v43 样本相比，报表索引 p95 从 129.973 ms 降至 57.411 ms，新计量的发布排队 p95 为 29.883 ms。工作流预留 p95 为 162.899 ms。按每项原始派发键核对分区，已预热、未预热且单次触达、未预热且多次触达的围栏 p95 分别为 24.140、86.732 和 161.698 ms。逐请求扣除整个 Run 命令阶段后，估算 p95 仍为 177.501 ms。完整服务端实测继续使用 150/200 ms 门槛。候选 `7aefdd1b` 用普通 quorum 读取选择冷分区写入路径，实际预留仍校验分区不存在或相同开放代次。已安排同一 RF3 集群的两种路径对照。

MongoDB 的 `2e5d1ac9` 同制品短测完成 40 项、并发 20 的创建、重放及原 Runner 结算。新派发服务端 p95 为 100.549 ms，有 6 项达到或超过 100 ms。这 6 项共用一次 48.408 ms 事务，仪表未观测到重试。本轮 Runner 退出撤权及精确清理均已核对。额外启动 100 项的操作级重试诊断。 [MongoDB 短测回执](mantis-2e5d1ac9-windows-mongodb-adaptive-burst-diagnostic.json)

ScyllaDB `7aefdd1b` 的冷分区路径在同一 Linux 三成员 RF3 集群通过真实写入、冻结、重放和恢复回归。并发 20 的四轮各 80 项。对照两轮的阶段 p95 为 21.893 和 16.670 ms，候选为 20.655 和 5.679 ms。结果受轮次影响，Windows 完整服务端耗时仍待核对。 [冷分区对照回执](mantis-7aefdd1b-scylladb-rf3-cold-reservation-timing-52946132623.json)

MongoDB 的 `2e5d1ac9` 用同一制品完成 100 项、并发 20 的单轮诊断，新派发和重放服务端 p95 分别为 97.164 和 27.098 ms。20 项共享一次 8.802 ms 的准入分桶写冲突重试。已核对原始任务结算、Runner 退出撤权及专用 Docker 资源清理。本轮覆盖单轮诊断，双候选四轮容量门槛仍开放。候选 `de488af0` 将空队列扫尾改为读取，保留实际提升命中队列时的权威分桶写锁，正在跑受控并发回归。 [MongoDB 事务归因回执](mantis-2e5d1ac9-windows-mongodb-transaction-100-diagnostic.json)

整仓候选 `2e5d1ac9` 的 103 项前置作业均通过。覆盖率作业在计算 Go 语句比例前退出，因为 ScyllaDB 的汇总清册漏读了独立的 RF3 子计划。按同次 CI 上传的实际计划复算，218 项单副本、3 项 RF3 与 15 项 HTTP 用例均各执行一次。已修复清册校验，保持 84.8% 门槛，最新候选 `f3632889` 重跑整仓。 [覆盖统计阻塞回执](mantis-2e5d1ac9-platform-52944651915-plan-audit.json) [新整仓 CI](https://github.com/bingocatlion/agent-task/actions/runs/52951686190)

MongoDB `de488af0` 的空队列扫尾修订已通过真库并发回归。测试在派发事务获取分桶写锁前插入一次空队列扫尾，两个原请求均按原 ID 提交且无重试。Runner 写冲突和现有批处理回归同次通过。已清理专用夹具。 [MongoDB 真库回归回执](mantis-de488af0-mongo-empty-queue-sweep-regression-52950122541.json)

Windows ScyllaDB 的 `7aefdd1b` 对照核对了 v25、v43 各 100 项、并发 20 和同一 Runner 结算。v43 新派发服务端 p95/p99 为 346.976/354.326 ms，上一候选为 404.346/454.533 ms，仍超过 150/200 ms 门槛。工作流围栏 p95 从 147.756 ms 降至 29.051 ms，整个 Run 命令阶段从 265.981 ms 降至 177.576 ms。逐请求扣除整个命令阶段后，估算 p95 仍为 181.171 ms。已核对 200 项结算、Runner 退出和撤权，本轮 4 个容器、4 个卷和 1 个网络已清理。 [Windows 对照回执](mantis-7aefdd1b-windows-scylladb-packed-capacity-diagnostic.json) [同源码构建](mantis-7aefdd1b-linux-amd64-build-receipt.json)

最新候选 `f3632889` 的 Linux amd64 发布制品已校验。Windows MongoDB 的 100 项并发 20 诊断中，新派发 p95/p99 为 87.637/93.027 ms，重放 p95 为 28.176 ms。本轮未观测到事务重试，原 Runner 结算、退出撤权及精确清理都通过。已启动同制品的正式 A/B/B/A 四轮及恢复检查。 [制品摘要](mantis-f3632889-linux-amd64-build-receipt.json) [单轮诊断回执](mantis-f3632889-windows-mongodb-transaction-100-diagnostic.json)

按原始 Platform `52944651915` 的真实制品输入复算，修订清册后的 Go 语句覆盖率为 147,251 / 173,575，即 84.8342%，达到 84.8% 门槛。该结果绑定 `2e5d1ac9` 的原始覆盖率，最新候选仍需同源码的整仓回执。最新候选的 ScyllaDB Hub 三机架 TLS 审计曾在整仓启动阶段失败。同源码独立复跑的 7 项测试均通过，整仓随后将重跑受影响作业。 [覆盖复算](mantis-2e5d1ac9-platform-coverage-replay-52952451309.json) [Hub 独立复验](mantis-f3632889-hub-scylladb-team-recheck-52955049747.json)

候选 `f3632889` 的正式 Platform 复跑已收齐 105/105 项，通过发布作业和 Go 覆盖率作业。相同提交的原始覆盖率合并文件独立复算为 147,260 / 173,581，即 84.8365%。 [正式 Platform](https://github.com/bingocatlion/agent-task/actions/runs/52951686190) [覆盖率回执](mantis-f3632889-platform-coverage-52951686190-receipt.json)

Windows MongoDB 同一 `f3632889` 制品已完成正式 A/B/B/A 四轮。两组候选新派发 p95 为 103.838 和 95.926 ms，重放 p95 为 30.431 和 27.101 ms。首个候选轮达到或超过 100 ms 的 18 项来自同一个 68.197 ms 事务，该批记录了 11.252 ms 的 Runner 写围栏冲突重试。记录定位到冲突发生阶段，竞争写入的具体调用仍待核对。400 项正式任务、24 项预热和恢复探针均已验证，单成员下线、失去多数派拒写和恢复均通过。原 Runner 正常退出并撤权，已核对清理本轮 4 个容器、4 个卷和 1 个网络。两组候选需要同时低于 100 ms，容量验收仍开放。 [MongoDB 正式四轮与恢复](mantis-f3632889-windows-mongodb-rf3-preverification.json)

已按原始 SHA-256 核对并移除 Windows 两轮 MongoDB 验收留下的 4 个候选制品及测试夹具暂存归档，共 116,339,696 字节。正式回执与原始样本仍可按已登记的摘要核验。

候选 `084464db` 复用同一 ScyllaDB 分区最近一次确认的候选计数。条件写入仍同时校验计数和候选不存在。计数落后或候选已存在时，重读分区并核对原结果。三节点回归通过普通目录与历史需求导入两种路径，核对重复候选、竞争写入、目录清册和资源清理。 [三节点回归回执](mantis-084464db-scylladb-report-count-rf3-regression.json) [同提交 Linux 制品](mantis-084464db-linux-amd64-build-receipt.json)

Windows ScyllaDB 用 `084464db` 在认证 TLS RF3 上对照 v25 和 v43。两组各 100 项、并发 20。原 Runner 共结算 200 项和 12 项预热，随后退出并撤权。本轮 4 个容器、4 个卷和 1 个网络已清理。v43 的 100 项中，96 项跳过报表计数读取。报表阶段 p95 从 65.995 ms 降至 37.716 ms。整条派发的服务端 p95/p99 为 356.558/361.436 ms。18 项遇到 Runner 权威版本变化后复核，6 项服务端尾部样本都在其中。其余 82 项的 p95 仍为 308.013 ms。竞争写入方有待核对。 [Windows 对照回执](mantis-084464db-windows-scylladb-packed-capacity-diagnostic.json)

候选 `084464db` 的正式 Platform 105 项均通过。从原始合并覆盖率和逐文件清单独立复算出 147,255 / 173,607，即 84.8209%。覆盖率门槛为 84.8%。 [Platform 回执](mantis-084464db-platform-coverage-52962434147-receipt.json) · [CI](https://github.com/bingocatlion/agent-task/actions/runs/52962434147)

`084464db` 在 Windows 认证 TLS RF3 上补跑 v43 归因诊断。100 项新派发的服务端 p95/p99 为 390.092/397.625 ms，23 项复核了 Runner 版本。100 项正式样本和 6 项预热均由原 Runner 结算，退出撤权及专用资源清理已核对。旧轮次变量导致归因汇总失败，竞争写入方仍待核对。 [Windows 诊断回执](mantis-084464db-windows-scylladb-authority-trace-screen.json)

`fcb2ba01` 在 ScyllaDB 固定派发中并行准备运行索引和报表索引，两项确认后才发布命令。Runner 关闭复核允许单次相邻版本的在线心跳。授权、运行配置和会话必须一致，原会话也须仍在有效期。三节点回归通过撤权、相邻心跳、版本跳跃和两种索引失败检查。 [三节点回归回执](mantis-fcb2ba01-scylladb-dispatch-authority-rf3-regression.json) [同提交 Linux 制品](mantis-fcb2ba01-linux-amd64-build-receipt.json)

`fcb2ba01` 在 Windows 认证 TLS RF3 上完成 100 项新派发和 6 项预热，原 Runner 全部结算。派发服务端 p95/p99 为 302.231/315.448 ms。独立前次用 `084464db` 实测为 390.092/397.625 ms。100 项请求的 Runner 版本重试从 23 项降至 0 项。Run 命令、入队及票据绑定的阶段 p95 分别为 124.277、54.223 和 48.166 ms。已复核退出撤权，以及 4 个容器、4 个卷和 1 个网络的清理。 [新版 Windows 诊断回执](mantis-fcb2ba01-windows-scylladb-authority-trace-screen.json)

候选 `fcb2ba01` 的 Platform 105 项全部通过。按对应原始合并覆盖率及逐文件统计独立复算，覆盖 147,295 / 173,634 条 Go 语句，比例为 84.8307%，达到 84.8% 门槛。 [覆盖率回执](mantis-fcb2ba01-platform-coverage-52976667474-receipt.json) · [整仓 CI](https://github.com/bingocatlion/agent-task/actions/runs/52976667474)

候选 `aac48d25` 在 Run 命令持久化后，并行登记队列票据和结算工作流引用。响应先等两个操作确认。绑定票据时复用已确认的命令，保留版本与操作 ID 条件写入。三节点回归核对了并行顺序、原任务重放、撤权和条件写入冲突。Windows 诊断及同提交整仓验收仍在执行。 [三节点回归](mantis-aac48d25-scylladb-followups-rf3-regression.json) [Linux 制品](mantis-aac48d25-linux-amd64-build-receipt.json)

`aac48d25` 的 Windows 认证 TLS 三容器 RF3 诊断已完成。100 项新派发和 6 项预热由原 Runner 结算。新版票据绑定 p95 为 27.400 ms，上轮为 48.166 ms。本轮完整服务端派发 p95/p99 为 322.747/326.214 ms，仍超过 150/200 ms 门槛。采样器未记录新增的结算等待阶段。Runner 退出撤权和本轮 4 个容器、4 个卷、1 个网络的清理已核对。 [Windows 诊断回执](mantis-aac48d25-windows-scylladb-followups-screen.json)


`aac48d25` 的 Platform 首次运行有 102 项通过。Go 覆盖率作业通过。PostgreSQL Hub 作业被取消，两个依赖的汇总门禁失败。已在同一运行编号重试失败作业。 [首轮回执](mantis-aac48d25-platform-52986533684-attempt1-receipt.json) · [整仓 CI](https://github.com/bingocatlion/agent-task/actions/runs/52986533684)

候选分支 `a9a2a899` 补上两项并行等待指标采集。采样器 17 项现有 Node 测试通过。


`aac48d25` 的 Platform 同提交重试后，105 项全部通过。已按重试作业上传的原始覆盖率制品复算，147,308 / 173,652 条 Go 语句覆盖，比例 84.8294%。 [重试回执](mantis-aac48d25-platform-52986533684-attempt2-receipt.json) · [整仓 CI](https://github.com/bingocatlion/agent-task/actions/runs/52986533684)


`83755feb` 将 MongoDB Runner 心跳缩短为读取运行配置后的一次多数派条件更新。43 项真库检查通过。并发改动运行偏好时会重新读取，撤销的 Runner 仍无法更新。旧时序回归仍保留。当心跳在派发事务读取快照后写入，派发仍可重试并保留原任务。Windows 三容器已核验认证 TLS、三名健康数据成员和多数派日志。 [MongoDB 真库回执](mantis-83755feb-mongodb-heartbeat-majority-update-regression.json) [Linux 制品](mantis-83755feb-linux-amd64-build-receipt.json)

Windows MongoDB 同一 `83755feb` 制品完成正式 A/B/B/A 四轮，每轮 100 项、并发 20。候选两轮新建派发服务端 p95/p99 分别为 127.940/128.346 和 108.270/112.475 ms，重放 p95 为 28.916 和 30.666 ms。两个新建轮次均超过 100 ms。首个候选轮的 22 项超限请求都经历了重试，其中 12 项记录 Runner 写围栏冲突、10 项记录分桶冲突。第二个候选轮有 39 项超限，其中 22 项无重试。两轮事务 p95 分别为 56.398 和 66.305 ms，准入等待 p95 分别为 42.917 和 9.942 ms。首轮冲突的竞争写入来源仍需核实。

原 Runner 结算 400 项正式任务和 24 项预热。单成员下线后完成选主，失去多数派时拒写，恢复后保留原 400 项并结算 1 项恢复探针。原 Runner 正常退出且凭证撤销。原始清理回执确认移除本次 4 个容器、4 个卷和 1 个网络。已按 SHA-256 核验后移除两个暂存制品，共 115,421,959 字节。4.3 容量验收继续开放。 [MongoDB 正式四轮与恢复](mantis-83755feb-windows-mongodb-rf3-preverification.json)

同一 `83755feb` 的 Platform CI 首轮 105 项全部通过。已按上传日志核对制品编号和 SHA-256，逐块及逐文件复算 Go 语句覆盖率为 84.8334%（147,326 / 173,665）。 [整仓回执](mantis-83755feb-platform-52998650047-attempt1-receipt.json) [Platform CI](https://github.com/bingocatlion/agent-task/actions/runs/52998650047)

ScyllaDB `49805a6a` 对进程已经确认存在的工作流引用分片头省略一次预查询。提示按工作流、代次和分片隔离。条件批处理仍校验开放状态和 epoch，冷分片初始化、跨进程冻结及原请求回放都走原有的持久化判定。上一轮 Windows 的工作流目标读取和引用保护阶段 p95 分别为 45.045 和 36.025 ms，两个阶段的数值用于定位耗时。按原始请求逐条扣除引用保护阶段耗时后复算，服务端 p95 为 280.494 ms。逐条扣除整个命令阶段后仍为 180.659 ms。两组计算表明，要达到 150 ms，仍需缩短命令之外的授权、入队或准备阶段。同一提交的未插桩制品已构建并核验。首次三节点作业在运行测试前因夹具脚本路径错误退出。修正入口后，RF3 真库通过 29 项具名测试，确认暖分片省略查询、跨连接冻结继续拒绝新写、原请求仍可重放、新代次走冷路径。 [真库回执](mantis-49805a6a-scylladb-workflow-reference-head-rf3-regression.json) [Linux 制品](mantis-49805a6a-linux-amd64-build-receipt.json) [三节点回归](https://github.com/bingocatlion/agent-task/actions/runs/53012141593) [整仓 CI](https://github.com/bingocatlion/agent-task/actions/runs/53009904671)

Windows 认证 TLS 三容器 RF3 同一制品完成 100 项正式任务及 6 项预热，全部按原标识由同一个 Runner 结算。新派发服务端 p95/p99 为 345.491/372.603 ms，超过 150/200 ms。重放为 53.076/65.464 ms。本轮入队 p95 为 97.920 ms，准入队列等待和入队条件写入 p95 分别为 52.327 和 42.522 ms，队首读取 p95 为 9.348 ms。原始样本逐条扣除整个入队阶段后，剩余服务端 p95 为 294.083 ms。两次诊断分别执行，样本支持定位本轮长尾阶段。原 Runner 正常退出并撤权，本轮 4 个容器、4 个卷、1 个网络均已清理。两份暂存制品按 SHA-256 核验后删除，共 115,433,279 字节。 [Windows 诊断回执](mantis-49805a6a-windows-scylladb-followups-screen.json)

整仓 Platform 首轮已发现两项测试失败。核心测试在绑定 Worker 仍写工作区时开始清理。`14a2246e` 在测试清理中先排空该 Worker，再移除临时目录并关闭存储，补齐原生沙箱后，Linux 竞态检测模式下连续 30 次通过。 [清理竞争回执](mantis-14a2246e-bound-worker-linux-drain-regression.json) [Linux 重复回归](https://github.com/bingocatlion/agent-task/actions/runs/53017227803)MongoDB 浏览器回执确认私有 Git 访问完成，失败发生于夹具数据库回收，三次删除后仍有一个非活跃事务和可见的测试命名空间。 [核心日志](https://github.com/bingocatlion/agent-task/actions/runs/53009904671/job/164136826144) [MongoDB 浏览器日志](https://github.com/bingocatlion/agent-task/actions/runs/53009904671/job/164136828371)

MongoDB `4a9d8ae7` 在同一事务内为立即占位的批量任务共享已锁定 Runner 的主库时钟，写入前重新验证会话有效期。排队任务仍按顺序逐条取时。真库通过 39 项具名检查。8 项立即占位的受控批次在初始写围栏之后只读取一次主库时钟，排队和批量最终检查两条路径均验证会话到期时整组拒绝写入。同一提交的未插桩 Linux 制品已核验，Windows 认证 TLS RF3 已核验，正式四轮结果见本次回执。 [真库回执](mantis-4a9d8ae7-mongodb-held-clock-regression.json) [Linux 制品](mantis-4a9d8ae7-linux-amd64-build-receipt.json)

`0cded37f` 在前三次短时清理超时后检查非活跃事务和数据库配置，只对原测试命名空间再等待一次，并重新核对库已消失。MongoDB 真库测试通过受控非活跃事务以及两种删除响应不确定场景，并核对其他测试库保留。原生浏览器整套 8 项通过，原失败的独立 Worker 私有 Git 检出和测试库回收均已核验。 [HTTP 回执](mantis-0cded37f-http-mongo-fixture-cleanup.json) [原生浏览器与夹具 CI](https://github.com/bingocatlion/agent-task/actions/runs/53019095163)

MongoDB `4a9d8ae7` 完成 Windows 认证 TLS 三容器正式 A/B/B/A。候选两轮新派发服务端 p95/p99 分别为 102.571/103.139 和 99.869/102.168 ms，重放 p95 为 27.601 和 26.736 ms。第一轮候选超出门槛 2.571 ms，第二轮通过。两轮均未观测到事务重试。第一轮 20 个超限请求分布在三个事务，事务时长为 62.735、63.985 和 66.731 ms，准入等待 p95 为 8.559 ms。故障恢复通过单主下线、失去多数派拒写及恢复；原 Runner 完成 400 项任务、24 项预热及 1 项恢复探针，随后正常退出并撤权。已精确清理 4 个容器、4 个卷和 1 个网络，按 SHA-256 校验后移除两份暂存制品，共 115,431,865 字节。 [MongoDB 正式四轮与恢复回执](mantis-4a9d8ae7-windows-mongodb-rf3-preverification.json)

同提交的整仓 Platform 105 项全部通过。核对覆盖率制品摘要后逐块与逐文件独立复算，Go 语句覆盖率 84.8305%（147,348 / 173,697）。 [整仓回执](mantis-4a9d8ae7-platform-coverage-53017638436.json) [Platform CI](https://github.com/bingocatlion/agent-task/actions/runs/53017638436)

MongoDB `109806b1` 优化提交后读回。上一轮两组候选的提交后处理阶段 p95 分别为 8.733 和 8.272 ms。小型 Run 通过一条快照查询读取头记录及已提交的节点和事件；较大的记录和有附件的 Run 从同一已固定快照切换到完整读取。真库通过 41 项具名测试，确认小型投影只发一条请求，较大投影可完整回退，并发删除也不会混用快照。未插桩制品已核验，Windows 正式四轮及整仓 Platform 已启动。 [真库回执](mantis-109806b1-mongodb-compact-readback-regression.json) [Linux 制品](mantis-109806b1-linux-amd64-build-receipt.json) [整仓 CI](https://github.com/bingocatlion/agent-task/actions/runs/53026347791)

ScyllaDB `2aabb627` 在 packed Runner 的授权和存在性检查通过后，将只读队首预读取与 Run 命令创建重叠。队列仍只接收已持久化的命令，FIFO 位置由 Runner 分区的条件写入决定，旧队首提示仍走冲突复核。RF3 真库 29 项通过，包括 packed 队首预读、原有授权和索引检查。未插桩 Linux 制品已核验，Windows 认证 TLS RF3 短测完成 100 项正测、6 项预热和同一 Runner 结算、退出及撤权。新派发服务端 p95/p99 为 334.847/342.172 ms，重放为 55.480/60.134 ms。入队 p95 由上一候选的 97.920 ms 降至本轮 80.246 ms。逐条扣除入队时间后，剩余服务端 p95 仍为 307.698 ms。命令创建阶段 p95 为 141.297 ms，Runner 权限核验阶段 p95 为 78.104 ms。已清理本轮 4 个容器、4 个卷和 1 个网络，以及两份 SHA-256 已核验的暂存制品，共 115,417,570 字节。 [Windows 短测回执](mantis-2aabb627-windows-scylladb-followups-screen.json) [RF3 回执](mantis-2aabb627-scylladb-packed-queue-head-regression.json) [Linux 制品](mantis-2aabb627-linux-amd64-build-receipt.json) [ScyllaDB RF3](https://github.com/bingocatlion/agent-task/actions/runs/53026788594)

MongoDB `109806b1` 完成 Windows 认证 TLS RF3 正式四轮。两组候选新派发服务端 p95/p99 分别为 119.366/124.622 和 93.601/96.072 ms，重放 p95 为 33.633 和 32.183 ms。第一组 21 项达到或超过 100 ms，其中 13 项记录配额桶写冲突，准入等待 p95 为 31.504 ms。两组提交后处理 p95 为 9.904 和 12.429 ms，上一候选为 8.733 和 8.272 ms。续验通过停主、失去多数派拒写及恢复。原 Runner 核对 400 项任务、24 项预热和 1 项恢复探针，正常退出并撤权，精确移除本轮 4 个容器、4 个卷和 1 个网络，并移除两份已校验的临时归档，共 115,418,252 字节。 [四轮与恢复回执](mantis-109806b1-windows-mongodb-rf3-preverification.json)

后续候选 `7eb100a3` 撤销单次聚合读回实验。MongoDB 正常首次领单只更改已有持有名额的归属，继续校验项目与 Runner 授权、会话有效期和运行租约。拒绝或重新排队会从新事务按原顺序先锁配额桶，再提交状态变化。MongoDB 8 真库通过 40 项具名测试，确认成功领单保持已有配额计数，拒绝和重新排队各写一次配额桶，并保持 FIFO。Linux 未插桩制品已核验，同提交的完整 Platform 105 项通过。核对覆盖率制品摘要后复算，Go 语句覆盖率为 84.8480%（147,387 / 173,707），达到 84.8% 门槛。Windows 四轮及原 Runner 恢复已核验。 [整仓回执](mantis-7eb100a3-platform-coverage-53032007035.json) [真库回执](mantis-7eb100a3-mongodb-claim-quota-regression.json) [Linux 制品](mantis-7eb100a3-linux-amd64-build-receipt.json) [真库 CI](https://github.com/bingocatlion/agent-task/actions/runs/53030504547) [整仓 CI](https://github.com/bingocatlion/agent-task/actions/runs/53032007035)

MongoDB `7eb100a3` 完成 Windows 认证 TLS RF3 的 A/B/B/A 四轮，各 100 项、并发 20。两轮候选新派发服务端 p95/p99 为 85.104/86.234 和 128.766/129.307 ms，重放 p95 为 27.818 和 35.857 ms。第二轮 61 项达到或超过 100 ms。两轮准入等待 p95 分别为 10.281 和 9.964 ms，事务 p95 为 50.143 和 82.094 ms，均未记录事务重试。原 Runner 结算 400 项、24 项预热和 1 项恢复探针。停主、失去多数派拒写、恢复、原 Runner 退出撤权及本轮资源清理均已核验。移除 4 个容器、4 个卷、1 个网络，并按摘要清理两份暂存制品，共 115,426,075 字节。 [四轮与恢复回执](mantis-7eb100a3-windows-mongodb-rf3-preverification.json)

MongoDB 候选 `fa2b44cc` 在详细计时中分别记录事务体与多数派提交耗时。本次改动沿用原有事务、提交重试和 HTTP 默认返回，MongoDB 真库通过 41 项，核对同批详细请求取得两段计时、常规请求省略细项，以及原有 Runner 写冲突归因。未插桩 Linux 制品已核验，完整 Platform 同提交 105 项全部通过，Go 覆盖率独立复算为 84.8447%（147,416 / 173,748）。带分段计时的四轮及恢复已完成。 [整仓回执](mantis-fa2b44cc-platform-coverage-53038554650.json) [最新整仓 CI](https://github.com/bingocatlion/agent-task/actions/runs/53038554650) [MongoDB 回执](mantis-fa2b44cc-mongodb-transaction-phases-regression.json) [Linux 制品](mantis-fa2b44cc-linux-amd64-build-receipt.json) [真库与同提交 Linux 构建](https://github.com/bingocatlion/agent-task/actions/runs/53037442502)

MongoDB `fa2b44cc` 完成 Windows 认证 TLS RF3 四轮。两轮候选的新派发服务端 p95/p99 为 103.820/105.737 和 123.336/125.464 ms。事务体 p95 分别为 56.170 和 56.796 ms，多数派提交 p95 分别为 10.869 和 10.941 ms。第一轮 19 项超限，无重试记录。第二轮 49 项超限，其中 40 项有重试归因，21 项为 Runner 写围栏冲突，19 项为项目写围栏冲突。400 项正式任务、24 项预热、停主、多数派拒写和 401 项恢复核对全部通过。Runner 正常退出并撤权，清理本轮 4 个容器、4 个卷、1 个网络及两份暂存制品。 [四轮与恢复回执](mantis-fa2b44cc-windows-mongodb-rf3-preverification.json)

候选 `e4b43fff` 在 MongoDB 固定 Runner 批量派发的原事务中，用一次有界聚合读取原队列及已占名额。继续使用原配额锁、已排队优先规则、计数上限和授权围栏。真库通过 46 项，已覆盖空队列、直接排队、项目自动排队和有限名额。成对核验了对照 `7eb100a3` 和候选 `e4b43fff` 的未插桩 Linux 制品。已核对两个提交的 MongoDB 与 ScyllaDB 目录代码及迁移一致，供后续在同一目录版本中执行 A/B/B/A。 [MongoDB 真库回执](mantis-e4b43fff-mongodb-combined-dispatch-admission-regression.json) [成对制品](mantis-e4b43fff-linux-amd64-comparison-build-receipt.json) [最新整仓 CI](https://github.com/bingocatlion/agent-task/actions/runs/53044960050)

ScyllaDB 候选 `27e82336` 在精确读取 Run 命令后，并行读取工作流权威记录及准备运行、报表索引。两项索引确认后才执行工作流引用的 open-epoch 条件写入，再发布原 Run；工作流分片在读回后冻结时应拒绝发布。按上一轮 100 项的逐请求时长估算，两段完全重叠时服务端 p95 为 314.308 ms。该估算用于判断改动幅度，实际耗时由新制品复验。首版已有一处恢复用例依赖旧函数签名，真库作业在编译用例时退出，夹具清理成功。修正后，ScyllaDB 认证三成员真库通过 30 项。已证明只读工作流校验与索引准备重叠，索引阻塞期间没有写引用，工作流分片冻结后拒绝发布原 Run。精确 Linux 制品已核验，Windows 短测完成。 [真库回执](mantis-27e82336-scylladb-parallel-workflow-regression.json) [Linux 制品](mantis-27e82336-linux-amd64-build-receipt.json) [首轮真库作业](https://github.com/bingocatlion/agent-task/actions/runs/53035147220) [三节点真库复验](https://github.com/bingocatlion/agent-task/actions/runs/53036437462) [同提交 Linux 制品](https://github.com/bingocatlion/agent-task/actions/runs/53036437474)

ScyllaDB `27e82336` 完成 Windows 短测。100 项及 6 项预热均由原 Runner 结算，退出撤权后清理 4 个容器、4 个卷和 1 个网络，并移除 115,421,350 字节暂存制品。新派发服务端 p95/p99 为 369.187/371.854 ms，重放 p95/p99 为 59.139/77.625 ms。100 项均记录工作流校验与索引准备重叠，工作流读取 p95 为 36.214 ms，等待只读结果的 p95 为 14.367 ms。命令、入队和 Runner 目标校验的 p95 为 148.713、72.403 和 107.938 ms。 [短测回执](mantis-27e82336-windows-scylladb-followups-screen.json)

在两段约 125 秒的节点采样窗口内，普通写入 p95 落在 6.144–8.192 ms 的区间。第一节点的条件写 p95 分别落在 98.304–114.688 ms 和 114.688–131.072 ms。首段覆盖约 5 秒 HTTP 测量和后续 Runner 结算，次段只覆盖结算。节点级指标保留阶段范围。核对本轮 Linux 客体的 CPU sibling 映射后，确认每个数据库容器的 4 个逻辑 CPU 各覆盖 2 个物理核，执行端的 16 个逻辑 CPU 覆盖 8 个物理核。已排队用同一制品、认证 TLS RF3 和相同负载，复跑数据库 4 个独立物理核、执行端 16 个独立物理核的对照。采样器在整段 HTTP 工作负载前后取节点计数，且不在波次之间插入采样。18 项采样器校验通过。 [节点采样回执](mantis-27e82336-scylladb-coordinator-diagnostic.json)

同一 ScyllaDB 制品 `27e82336` 在 Windows 认证 TLS 三容器 RF3 上复跑。Linux 客体为每个数据库容器分配 4 个独立物理核，执行端使用 16 个独立物理核。100 项正测、6 项预热及并发 20 与上一轮一致。新派发服务端 p95/p99 从 369.187/371.854 ms 降至 299.787/330.229 ms，仍超过 150/200 ms 门槛。重放 p95/p99 为 75.808/80.970 ms。命令和 Runner 校验 p95 从 148.713 和 107.938 ms 降至 98.770 和 66.678 ms，入队 p95 从 72.403 ms 升至 88.303 ms。该轮采样窗口未取得数据库协调节点指标。原 Runner 全部结算并退出撤权，已清理 4 个容器、4 个卷、1 个网络和两份经摘要核验的暂存制品，共 115,421,350 字节。 [独占核短测回执](mantis-27e82336-windows-scylladb-exclusive-core-screen.json)

独占核短测的 100 条原始服务端样本中，逐条扣除沙箱读取后重算 p95 为 286.996 ms，逐条扣除 Run 命令与入队两段后重算 p95/p99 为 148.633/191.215 ms。这些重算值只用于定位耗时。候选 `7fb703be` 把已授权 ScyllaDB 固定派发的沙箱读与重放查询重叠。原派发重放优先返回，仍检查工作流范围与发布状态、沙箱可见性和实时 Runner 授权。真库 HTTP 回归 15 项通过，包含沙箱读取失败返回 503、派发键保持未创建、原任务重放和项目撤权。夹具清理及成对未插桩 Linux amd64 制品已核验，Windows 容量待复测。 [真库回执](mantis-7fb703be-scylladb-native-sandbox-prefetch-http-regression.json) [成对制品](mantis-7fb703be-linux-amd64-comparison-build-receipt.json) [阶段分析回执](mantis-27e82336-scylladb-exclusive-core-path-attribution.json) [真库回归和成对构建](https://github.com/bingocatlion/agent-task/actions/runs/53049400694)

MongoDB `e4b43fff` 在 Windows 认证 TLS 三容器 RF3 完成 A/B/B/A 四轮，各 100 项、并发 20。两轮候选新派发服务端 p95/p99 为 98.632/99.235 和 81.774/83.117 ms，重放 p95 为 23.981 和 31.096 ms，达到 100 ms 容量门槛。核验停主、失去多数派拒写及恢复后的 401 项原任务与探针。原 Runner 结算 400 项和 24 项预热，随后正常退出并撤权。清理了 4 个容器、4 个卷、1 个网络，以及两份经摘要核验的暂存制品，共 116,280,486 字节。同提交 Platform 105 项通过，覆盖率复算为 84.8335%（147,416 / 173,771）。 [完整 MongoDB 回执](mantis-e4b43fff-windows-mongodb-rf3-preverification.json) [覆盖率回执](mantis-e4b43fff-platform-coverage-53044960050.json) [整仓 CI](https://github.com/bingocatlion/agent-task/actions/runs/53044960050)

已在同一 Windows 认证 TLS 三容器 RF3 上启动 `e4b43fff` 的 v43 四轮对照。兼容的对照制品 `7eb100a3` 完成第一轮 100 项请求测量，新派发服务端 p95 为 330.398 ms。候选轮次、原任务全量结算和故障恢复仍在验收。候选 `7fb703be` 仅在该组完成清理且未达标时接续。接续组会在测试内部网络校验三个协调节点的指标端点，按四轮 HTTP 测量前后读取直方图。采集脚本的 17 项容量校验和 3 项采样检查已通过本地验证。 [当前对照轮次回执](mantis-e4b43fff-windows-scylladb-v43-control-round-observation.json)

ScyllaDB `e4b43fff` 在 Windows v43 四轮对照的两组候选阶段各完成 100 项并发测量。新派发服务端 p95 为 349.544 和 354.383 ms，均超过 150 ms 门槛。重放 p95 为 87.957 和 73.821 ms。原 Runner 已结算两组候选的 200 项，末轮对照、故障恢复和清理仍在验收。 [候选轮次回执](mantis-e4b43fff-windows-scylladb-v43-candidate-round-observation.json)

候选 `e9dffd53` 在 ScyllaDB 固定 Runner 领单时复用本次已读取的队列头、票据和页位置。正常领单省去三次串行读取，释放和拒绝省去两次。条件写入仍校验队列头、票据和 FIFO 页版本。三成员真库回归通过两项顶层用例，并逐项核对跨页 FIFO、陈旧队列头拒写、原回执和项目自动派发兼容。同一作业的 `7fb703be` 对照和 `e9dffd53` 候选未插桩 Linux amd64 制品已通过摘要核验。`e4b43fff` 完成恢复与清理后，同一 Windows 主机已开始启动这对制品的三容器复验。 [真库回执](mantis-e9dffd53-scylladb-packed-transition-reads-rf3-regression.json) [成对制品](mantis-e9dffd53-linux-amd64-comparison-build-receipt.json) [真库验证与成对构建](https://github.com/bingocatlion/agent-task/actions/runs/53054008973)

ScyllaDB `e4b43fff` 在 Windows 认证 TLS 三容器 RF3 的 v43 目录上完成 A/B/B/A，各轮 100 项并发 20。两轮候选新派发服务端 p95/p99 为 349.544/379.944 和 354.383/388.146 ms，重放 p95/p99 为 87.957/89.354 和 73.821/77.285 ms。原 Runner 结算了 400 项及 24 项预热。单节点下线、失去多数派拒写、恢复后核对 400 项原任务及 1 项恢复探针均通过。已核验原 Runner 退出撤权，以及本轮 4 个容器、4 个卷和 1 个网络的归属清理。两份暂存制品按摘要核验后移除，共 116,280,486 字节。ScyllaDB 新派发容量门槛仍开放。 [四轮与故障恢复回执](mantis-e4b43fff-windows-scylladb-v43-rf3-preverification.json)

从 `e4b43fff` 四轮原始数据复算，两轮候选的新派发中，Runner 权限核验 p95 为 110.975 和 96.129 ms，Run 命令为 105.900 和 105.670 ms，入队为 80.116 和 94.065 ms。客户端往返扣除同一请求的服务端时间后，差值 p95 为 38.574 和 42.079 ms，发布门槛以服务端处理时间为准。逐条扣除上述任意一段或两段后复算，两个候选轮次各自最低仍为 172.840 和 172.194 ms。逐条扣除三段后的 p95 为 109.047 和 95.506 ms。该计算用于选定联合优化范围。两轮候选分别覆盖了全部 8 个报表桶。按每波 20 项请求回算，各波落入同一桶的最大请求数为 4 至 6；固定 Runner 的入队仍在该 Runner 的同一分区内维持 FIFO。 [逐请求归因与复算](mantis-e4b43fff-scylladb-v43-capacity-attribution.json)

| 候选轮次 | Runner 权限核验 p95 | Run 命令 p95 | 入队 p95 | 服务端新派发 p95 |
| --- | ---: | ---: | ---: | ---: |
| 2 | 110.975 ms | 105.900 ms | 80.116 ms | 349.544 ms |
| 3 | 96.129 ms | 105.670 ms | 94.065 ms | 354.383 ms |

Windows 上 `7fb703be` 与 `e9dffd53` 的新一组已通过三节点协调指标端点预检，完成首轮对照制品的 6 项原生 Runner 预热。随后进入四轮容量测量，协调直方图按各轮 HTTP 测量窗口留存。 [新组启动回执](mantis-e9dffd53-windows-scylladb-v43-startup-observation.json)

原 Windows 作业已完成首两轮各 100 次正式请求。对照 `7fb703be` 与候选 `e9dffd53` 的派发创建服务端 p95 分别为 454.829 ms、414.118 ms，首轮对照 100 项已由原 Runner 结算，候选第一轮仍在结算。该候选轮超过 150 ms 门槛，四轮容量、p99、故障恢复和清理仍待完整回执。 [首两轮观察回执](mantis-e9dffd53-windows-scylladb-v43-first-two-rounds-observation.json)

完整 A/B/B/A 已由同一个 Runner 结算 400 项正式请求和 24 项预热。候选两轮的派发创建服务端 p95/p99 为 414.118/417.937 ms、354.913/372.708 ms，均超出 150/200 ms 门槛。三节点四轮均有协调指标。两轮候选普通写入 p95 桶分别为 8.192–10.240 ms、7.168–8.192 ms，`scylla1` 的条件读在两轮都落在 229.376–262.144 ms。`scylla2` 条件写 p95 桶分别为 98.304–114.688 ms 和 131.072–163.840 ms。节点采样覆盖预检、完整 HTTP 请求组和期间的 Runner 活动。应用端仍由目标校验、命令提交和入队贡献主要延迟。逐样本扣除最慢的两段，剩余 p95 仍为 163.945 ms 和 158.989 ms。 [完整容量诊断](mantis-e9dffd53-windows-scylladb-v43-capacity-diagnostics.json)

同一 Windows 夹具通过 3→2→1→3 故障恢复，单节点阶段按预期拒绝需要多数派的写入。恢复后核对 401 项结算，原 Runner 正常退出并撤销凭证。已证明 4 个容器、4 个卷、1 个网络和两份临时制品均已清理，共释放 116,299,695 字节的临时制品空间。ScyllaDB 容量门槛仍失败，OpenSpec 4.3 保持开放。 [故障恢复和清理回执](mantis-e9dffd53-windows-scylladb-v43-closure-summary.json)

候选 `9da3226b` 在 Runner 授权收尾读取期间并行查询命令是否物理存在，继续由原有条件写处理同键并发。受限 Worker 复用已确认的排队票据和命令，减少同一任务的重复串行读取。已有候选的逐请求耗时扣除全部命令读取后，两轮剩余服务端 p95 仍为 401.235 ms、320.194 ms。该测算用于判断此项改动的范围。 [源码提交](https://github.com/bingocatlion/agent-task/commit/9da3226bcdbebe97fb60c0f59bb7c46b6bcbacca) [RF3 回归和对照制品作业](https://github.com/bingocatlion/agent-task/actions/runs/53064040223)

候选 `9da3226b` 已通过真实 ScyllaDB RF3 回归，两项顶层用例和六个指定场景通过。覆盖命令存在检查与 Runner 授权读取重叠、并发同键保留获胜命令、受限 Worker 保留原排队票据与 FIFO、工作流冻结以及索引发布前置检查。已独立核对候选 `9da3226b` 和对照 `e9dffd53` 的同作业 Linux amd64 Execution、Runner 制品与来源摘要。 [RF3 回归回执](mantis-9da3226b-scylladb-packed-dispatch-overlap-rf3-regression.json) [对照制品回执](mantis-9da3226b-linux-amd64-comparison-build-receipt.json) Windows 单机三容器的同环境 A/B/B/A 已启动，已校验本轮两份制品并拉起第一节点。新候选的正式容量、故障恢复和清理待本轮回执。

Windows 实测 `9da3226b` 两个候选轮各采样 100 次，派发创建服务端 p95 为 314.215 ms 和 328.170 ms，均超过 150 ms。末轮对照、完整 p99 和 3→2→1→3 恢复仍在同一作业中。 [运行中容量回执](mantis-9da3226b-windows-scylladb-v43-capacity-observation.json)

`9da3226b` 完成同 Runner 的 A/B/B/A 四轮正式测量及 400 项正测、24 项预热结算。两轮候选服务端 p95/p99 为 314.215/316.972 ms、328.170/353.135 ms，容量失败。命令前置读取剩余 p95 为 0.023/0.013 ms，Runner 授权收尾 p95 为 68.644/60.279 ms，报表索引为 43.612/58.764 ms，入队为 63.494/70.297 ms。两轮候选的协调节点普通写入 p95 落在 6.144–8.192 ms，最慢节点的条件读 p95 落在 98.304–114.688 ms。逐请求扣除 Runner 权限和命令两个完整阶段后，候选 p95 仍分别为 132.248 ms 和 158.571 ms，该复算用于定位后续优化。 [完整容量与节点分段回执](mantis-9da3226b-windows-scylladb-v43-capacity-diagnostics.json) 按同一请求逐条复算，目标授权、命令和入队三段即使完全重叠且各段耗时维持实测值，候选两轮 p95/p99 仍为 181.269/212.129 ms、195.200/205.490 ms。需要缩短串行数据库操作本身，复算结果用于给优化定量。

按 `9da3226b` 的两组正式候选逐请求复算，同时扣除报表索引、入队及 Runner 授权收尾各自已测数据库段之外的时间，剩余服务端 p95/p99 仍为 238.590/248.993 ms、264.391/268.470 ms。被扣除时间包含排队、额外语句与本地处理。这说明即使将这三处排队及其他开销全部消除，两轮仍会超限，后续优化还需减少关键路径上的数据库操作。 [分段复算回执](mantis-9da3226b-windows-scylladb-v43-stage-remainders.json)

下一轮 Windows 对照采集器增加现有服务端报表发布等待和工作流读取汇合两个指标，保存在同一请求的尾延迟样本中。候选与对照使用同一采集器，服务端容量门槛与工作量保持一致。源采集器与待运行 Windows 采集器均通过 18 项测试。 [采集器提交](https://github.com/bingocatlion/agent-task/commit/f3bfcdf7bf9a20b183e8c66d84bcb33464a48c16)

`9da3226b` 同一 Windows 夹具完成 3→2→1→3 恢复，单节点阶段拒绝需要多数派的写入，恢复后核验 401 项结算。原 Runner 正常退出并撤权，4 个容器、4 个卷、1 个网络及两份临时制品均已按所有权清理，临时制品释放 116,311,257 字节。 [恢复与清理回执](mantis-9da3226b-windows-scylladb-v43-closure-summary.json)

后续候选 `feda6f98` 在同一 Runner 分区按最多 8 张提示批量读取当前票据，继续逐张校验原票据和当前 epoch，游标仍跨过已经释放的旧提示。真实 RF3 回归核对 13 条提示使用 2 次有界的当前票据读取，已结算的历史和 packed 提示被排除，游标和 FIFO 顺序通过检查。Windows 本轮使用 `9da3226b` 对照 `e9dffd53`。 [候选代码](https://github.com/bingocatlion/agent-task/commit/feda6f9837c8b9bccb3039d7067a7815d161070b) [批量票据 RF3 回归](https://github.com/bingocatlion/agent-task/actions/runs/53067505149) [回归回执](mantis-feda6f98-scylladb-held-ticket-pages-rf3-regression.json) [对照制品回执](mantis-feda6f98-linux-amd64-comparison-build-receipt.json)

在批量校对排队票据之上，`b74e9ee7` 让同一 Runner 或账号的并发授权校验复用该行的实时串行读取，并去掉任务发起人和 Runner 归属人相同时重复的账号读取。旧会话和已删除账号的检查均列入真实 RF3 回归。这个候选只有在本轮 Windows 完成清理、回归通过并核对制品后，才会进入同环境对照。 [候选代码](https://github.com/bingocatlion/agent-task/commit/b74e9ee708f84504765e7f4ac1254ea9e40c40aa) [会话授权 RF3 回归](https://github.com/bingocatlion/agent-task/actions/runs/53068739388)

`b74e9ee7` 已通过真实 ScyllaDB RF3 的两项顶层回归和八个指定场景。复用读取时旧会话在同批授权校验中被拒绝，会话轮换后须读取新版本，账号已移除也会被拒绝。候选和 `9da3226b` 的 Linux amd64 原生制品已核验。 [授权回归回执](mantis-b74e9ee7-scylladb-shared-session-reads-rf3-regression.json) [对照制品回执](mantis-b74e9ee7-linux-amd64-comparison-build-receipt.json) 前一轮完成清理后，Windows 已校验本轮制品并启动 `b74e9ee7` 对照 `9da3226b` 的第一节点。正式四轮和故障恢复待运行回执。

Windows Server 报告重启后，使用既有 SSH 控制连接核对同一验收作业。三个 ScyllaDB 数据容器和执行容器处于运行状态，原 Runner 已结算首轮 6 项预热，正式四轮和故障恢复继续由现有作业收集。

队首读取候选 `7cc22d02` 每次仍以当前 Runner 分区的 `LOCAL_SERIAL` 读取确认版本。版本相同时复用已校验的 FIFO 队首，版本变化后重新读取。真实 ScyllaDB RF3 已通过 2 项顶层用例、9 个指定子场景，覆盖独立会话推进版本后的队首失效、FIFO、授权撤销和历史票据游标。已核对候选及对照 `b74e9ee7` 的同作业未插桩 Linux amd64 Execution、Runner 制品。容量结论等待 Windows 单机三容器的正式对照。 [源码提交](https://github.com/bingocatlion/agent-task/commit/7cc22d02e511a7e4db55e16e79d0e90b3fc57bcb) [真实 RF3 作业](https://github.com/bingocatlion/agent-task/actions/runs/53070408904) [回归回执](mantis-7cc22d02-scylladb-packed-fifo-head-reuse-rf3-regression.json) [对照制品回执](mantis-7cc22d02-linux-amd64-comparison-build-receipt.json)

Windows 正式测量已取得首组对照和首组候选，各 100 次。对照 `9da3226b` 派发创建服务端 p95 为 323.116 ms，候选 `b74e9ee7` 为 359.899 ms，候选首轮超过 150 ms。其余测量、p99、故障恢复和资源清理继续由同一作业完成。 [首两轮观察回执](mantis-b74e9ee7-windows-scylladb-v43-first-two-rounds-observation.json)

两轮候选均完成正测，各采样 100 次。候选 `b74e9ee7` 的派发创建服务端 p95 为 359.899 ms、435.411 ms，均超过 150 ms。首轮候选已由原 Runner 全部结算，末轮对照、p99、故障恢复和清理仍待完整回执。 [两轮候选观察回执](mantis-b74e9ee7-windows-scylladb-v43-candidate-rounds-observation.json)

候选 `05395754` 将固定 Runner 票据状态变更前的操作回执、队列头和当前票据校对合并为一次同分区 `LOCAL_SERIAL` 读取。原有 FIFO 和版本条件写继续执行，确切重放仍按不可变回执判定。已启动真实 RF3 回归和成对制品构建，覆盖同分区查询次数、换会话释放后重放、跨任务操作键冲突和旧票据兼容。 [源码提交](https://github.com/bingocatlion/agent-task/commit/053957549736c9cb978eb5a2b61c0202c597d2fd) [真实 RF3 与成对制品作业](https://github.com/bingocatlion/agent-task/actions/runs/53073695920)

Windows 四轮均完成 100 次正式派发测量。末轮对照服务端 p95 为 393.599 ms，两轮候选为 359.899 和 435.411 ms。先前同一对照的首轮为 323.116 ms，本轮同时可见组间波动和候选超限。四轮的完整 p99、故障恢复和清理尚待终态回执。 [四轮测量观察回执](mantis-b74e9ee7-windows-scylladb-v43-four-rounds-observation.json)

`b74e9ee7` 四轮的终态容量回执已核对，原 Runner 结算 400 项正测与 24 项预热。两轮候选派发创建服务端 p95/p99 为 359.899/366.842 ms、435.411/441.363 ms，超过 150/200 ms 门槛。同一 Writer 和 Runner 通过两节点探针。继续缩减到一节点时，环状态显示 1 个节点在线、2 个停止，验收检查未找到原 Writer，因此未执行单节点 HTTP 拒写探针。脚本恢复了三节点容器，原 Runner 回接、撤权及按归属清理仍须验证。 [容量终态及恢复中断回执](mantis-b74e9ee7-windows-scylladb-v43-interrupted-recovery.json)

单节点期间的 Writer 日志确认，普通 API 心跳返回 `abort requested (potentially executed: false)` 并触发进程退出。三节点恢复后，原 Runner 正常退出且凭证撤销。已清理本轮 4 个容器、4 个卷、1 个网络及两份确切暂存制品，共释放 116,327,077 字节的暂存制品空间。单节点 HTTP 拒写和同一 Writer 恢复继续待正式验收。 [退出诊断与清理回执](mantis-b74e9ee7-windows-scylladb-aborted-fixture-closure.json)

候选 `606880ac` 已通过 2 项顶层真实 ScyllaDB RF3 用例及 12 个指定子场景，确认索引写入期间可预读冷工作流分片，以及并行会话创建并冻结分片后仍会拒绝原派发。成对未插桩 Linux amd64 制品已核对。 [真实回归回执](mantis-606880ac-scylladb-workflow-shard-preflight-rf3-regression.json) [成对制品回执](mantis-606880ac-linux-amd64-comparison-build-receipt.json)

修复候选 `7025b42f` 在普通 API 心跳收到该未执行的中止后关闭就绪状态并重试。后续多数派心跳和运行授权都成功时才恢复接收请求。已排队等待专项回归和制品核验，之后以该候选开启新的 Windows 四轮与故障恢复验收。 [修复提交](https://github.com/bingocatlion/agent-task/commit/7025b42f595d1f5b7665001ad49c13deca32c6be) [专项与真实 RF3 作业](https://github.com/bingocatlion/agent-task/actions/runs/53078363831)

候选 `7025b42f` 的心跳中止回归通过，确认未执行的中止不会提前恢复就绪状态，新的多数派心跳还需通过运行授权检查。真实 ScyllaDB RF3 继续通过 2 项顶层用例与 12 个指定子场景。候选和 `606880ac` 的 Linux amd64 原生制品均已核对源码树、归档、未插桩构建信息及 Execution、Runner 摘要。 [心跳回归回执](mantis-7025b42f-scylladb-heartbeat-abort-recovery-rf3-regression.json) [对照制品回执](mantis-7025b42f-linux-amd64-comparison-build-receipt.json)

同一提交已进入整仓 Platform 作业，继续按 105 项和 Go 84.8% 核验。Windows 已封存本轮经核验的制品和测试脚本，三个 ScyllaDB 数据容器及执行容器均已启动。ScyllaDB 四轮容量、故障恢复和清理通过后，在同一台机器依次执行 MongoDB。 [整仓 Platform](https://github.com/bingocatlion/agent-task/actions/runs/53079644959)

最终发布校验脚本的 21 项测试和容量采集器的 18 项测试均通过。四轮容量的原始数据会在故障恢复期间独立保全。阶段分析已支持逐请求区分报表写入等待、Runner 授权等待和入队等待，缺失的等待指标单独标记。

Windows 首轮对照 `606880ac` 与首轮候选 `7025b42f` 均完成 100 次正式派发。新建派发的服务端 p95 分别为 284.781 ms 和 250.975 ms，候选首轮仍超过 150 ms。首轮对照 100 项已由原 Runner 结算。剩余轮次、完整 p99 和故障恢复继续由同一作业采集。 [首两轮观察回执](mantis-7025b42f-windows-scylladb-v43-first-two-rounds-observation.json)

Windows 四轮均已完成。同一原 Runner 结算 400 项测量派发和 24 项预热派发。新建派发服务端 p95/p99 按 A/B/B/A 的顺序分别为 **284.781/294.024、250.975/261.949、4,186.666/4,635.795、328.062/371.984 ms**。两轮候选均超过 **p95 < 150 ms、p99 < 200 ms**。 [四轮、恢复与清理回执](mantis-7025b42f-windows-scylladb-v43-rf3-preverification.json)

第二候选轮的尖峰集中在前两组并发派发。该轮客户端往返扣除服务端处理后的 p95 为 **37.490 ms**。三个 ScyllaDB 协调节点的普通写入 p95 同时进入 **131.072–163.840 ms** 的直方图区间，首轮候选为 **6.144–7.168 ms**。该时间窗可读的 Windows System 事件中未发现匹配的资源告警。磁盘、WSL 调度和其他宿主机因素仍待采证。下轮控制器已补充两组共用的 ScyllaDB commitlog、reactor stall 和 Linux PSI 采样。 [容量与延迟诊断摘要](mantis-7025b42f-windows-scylladb-v43-result-summary.json)

同一作业通过 **3→2→1→3**。失去多数派后服务拒绝读写，恢复后校验原任务及探针共 **401 项** 的原生 Runner 结算。原 Runner 正常退出，凭证已撤销。回执核对确认本轮 4 个容器、4 个卷和 1 个网络已清理，随后清理两份本轮暂存制品。 [原生 Runner 与清理回执](mantis-7025b42f-windows-scylladb-v43-rf3-preverification.json)

`7025b42f` 对应 Platform **105/105**，以原始 Go 覆盖率重新计算为 **84.8459%**，达到 **84.8%**。该版本的 ScyllaDB 容量仍失败，本轮同提交 MongoDB 作业未启动，4.3 和集成发布继续开放。 [Platform 回执](mantis-7025b42f-platform-coverage-53079644959.json) [整仓作业](https://github.com/bingocatlion/agent-task/actions/runs/53079644959)

`3aa3ba6c` 的真库回归发现冷启动夹具复用了上一场景的热快照，因此等待不会发生的首次读取。候选 `b1999b64` 为该竞态用例创建独立协调器，生产代码及权限条件保持相同。精确提交的双制品和真库 RF3 已重跑，Windows 下一轮只有在回归和上一轮清理均通过后才启动。 [失败作业](https://github.com/bingocatlion/agent-task/actions/runs/53082386453) [新版真库作业](https://github.com/bingocatlion/agent-task/actions/runs/53085333111)

同一精确提交 `b1999b64` 已进入整仓 Platform，由独立作业复算 105 项结果及 Go 覆盖率。Windows 当前的 Docker Linux 客体可见 64 个逻辑处理器和 101.18 GiB 内存。这组资源上限只用于记录复测环境。Windows 已安排同制品连续验收，ScyllaDB 四轮延迟、故障恢复和清理全部核对后才启动 MongoDB。两库及 Platform 的原始回执均通过后才执行集成制品校验。 [同提交 Platform 作业](https://github.com/bingocatlion/agent-task/actions/runs/53086163798)

`b1999b64` 通过 ScyllaDB RF3 两项顶层用例及 13 个指定子场景。包括冷打开时两个独立会话竞争同一派发键，以及热快照下跨会话撤权后拒绝新派发。候选和 `7025b42f` 对照的未插桩 Linux amd64 Execution 与原生 Runner 已核对提交、源码树、文件摘要及归档摘要。Windows 已封存两套制品和测试控制器，并开始启动三容器夹具。 [真库回执](mantis-b1999b64-scylladb-runner-opening-hint-rf3-regression.json) [对照制品回执](mantis-b1999b64-linux-amd64-comparison-build-receipt.json)

`b1999b64` 的 Windows A/B/B/A 四轮容量数据已独立核验，原 Runner 结算了 400 项正式派发和 24 项预热。两轮候选新建派发服务端 p95/p99 为 **366.001/375.335 ms** 和 **353.669/393.234 ms**。两轮对照为 **384.539/425.667 ms** 和 **333.239/337.415 ms**，容量门槛继续开放。 [四轮容量与节点遥测](mantis-b1999b64-windows-scylladb-v43-capacity-telemetry.json)

两轮候选有 **80/100** 和 **43/100** 个请求记录 Runner 授权重试。逐请求扣除已记录重试后复算的 p95 仍为 **306.332** 和 **353.669 ms**。四轮三个节点的普通写入 p95 区间落在 **6.144–10.240 ms**，后两轮第三节点的条件写 p95 区间达到 **81.920–114.688 ms**。Linux 客体四轮均未观测到内存停顿增量，I/O 全停顿每轮仅约 2–4 ms。当前数据支持进一步排查条件写、入队和授权的串行代价。 [容量与诊断回执](mantis-b1999b64-windows-scylladb-v43-capacity-telemetry.json)

同提交 Platform 共 **105/105** 项通过。原始 Go 覆盖归档复算为 **84.8578%**。此前三机达标的 `e47cf0b4` 和 `ebb12775` 原始归档、未插桩二进制和源码树摘要均已核对。已安排在当前夹具完成恢复、退出撤权和清理后，使用同一台 Windows 及独立 v25 夹具复跑这对制品。该对照用于区分运行环境与软件路径的影响，正式发布仍以当前提交的双库验收为准。 [Platform 回执](mantis-b1999b64-platform-coverage-53086163798.json) [历史成对制品](mantis-e47cf0b4-historical-rf3-build-pair-verified.json)

同一 `b1999b64` Windows 作业已完成 **3→2→1→3**，核验失去多数派时拒绝操作，恢复后由原 Runner 核对 **401 项**结算。Runner 已正常退出并撤销凭证，本轮 4 个容器、4 个卷、1 个网络及两份暂存归档已按归属清理。两轮 ScyllaDB 容量仍未达到门槛，该提交的同环境 MongoDB 与最终集成放行仍待满足发布条件。 [故障恢复与清理回执](mantis-b1999b64-windows-scylladb-v43-rf3-preverification.json)

历史 `e47cf0b4` 使用与三台 ECS 验收完全相同的 Execution 和 Runner 制品，在当前 Windows 认证 TLS RF3、v25 目录上完成四轮派发测量。两轮候选新派发服务端 p95/p99 为 **626.547/652.966 ms**、**847.141/916.114 ms**。原三机相同制品两轮为 **112.523/119.138 ms**、**129.459/131.856 ms**。Windows 诊断中，两轮候选均结算 100 项，末轮对照只有 99 项结算凭证，总计 **399/400**，预热 **24/24**。原 Runner 已正常退出并撤权，测试容器、卷、网络及两份暂存归档已清理。 [历史诊断回执](mantis-e47cf0b4-windows-historical-rf3-capacity-diagnostic.json) [同制品环境对照](mantis-e47cf0b4-scylladb-windows-physical-comparison.json)

两轮历史 Windows 候选的客户端往返扣除服务端处理后的 p95 为 **23.021、26.346 ms**。三个 ScyllaDB 节点的普通写入 p95 区间为 **5.120–7.168 ms**，第一节点的条件读取 p95 区间在两轮均达到 **163.840–196.608 ms**。Runner 目标校验 p95 为 **228.970、412.448 ms**，入队 p95 为 **262.262、313.189 ms**。当前证据将时差定位在 Windows 环境下的服务端条件读取、授权及入队路径，具体硬件或调度因素仍待区分。 [节点与阶段数据](mantis-e47cf0b4-scylladb-windows-physical-comparison.json)

`b010cf8c` 对缓存 Runner 快照保留请求内项目与账户查询及实时 `LOCAL_SERIAL` 收尾。快照与收尾之间若只有一次连续更新，只有能够证明会话、共享、所有者和运行能力等授权字段持续一致时才复用已完成的检查。双版本变化、授权撤回和超过原会话有效期仍触发重新核对或拒绝。精确提交通过 2 项真库 RF3 用例及 13 个指定子场景，同提交双制品已核验。Windows 已开始与 `b1999b64` 对照，Platform 已进入队列，MongoDB 及双库发布校验继续由同一候选的门槛触发。 [真实 RF3 回归](mantis-b010cf8c-scylladb-runner-opening-hint-rf3-regression.json) [未插桩对照制品](mantis-b010cf8c-linux-amd64-comparison-build-receipt.json) [同提交 Platform](https://github.com/bingocatlion/agent-task/actions/runs/53096732351)

`b010cf8c` 在 Windows 认证 TLS RF3 上完成 A/B/B/A 四轮，每轮新建派发 100 项、并发 20，另有 24 项预热。两轮候选的新派发服务端 p95/p99 为 **317.326/334.456 ms**、**348.203/353.193 ms**。两轮对照为 **418.317/430.572 ms**、**379.852/404.548 ms**。候选均未达到 150/200 ms 门槛。同轮两个候选记录的 Runner 授权重试均为 0 项，两个对照各 60 项。恢复流程通过 3→2→1→3，原 Runner 核对 401 项结算并退出撤权，4 个容器、4 个卷、1 个网络和两份暂存归档已清理。 [容量与恢复回执](mantis-b010cf8c-windows-scylladb-v43-rf3-preverification.json)

两轮候选的报表索引发布等待 p95 为 **66.397、42.362 ms**，FIFO 入队等待为 **55.551、100.228 ms**。两轮节点普通写入 p95 所在区间合计为 **7.168–10.240 ms**。四轮节点采样中三轮可复算，首轮对照直方图样本不一致，两轮候选均完整。本轮 Docker 数据盘为 H 盘 NVMe SSD。这些数据将常态超时定位在服务端处理，硬盘贡献尚未独立验证。Linux 单机三容器对照已完成同制品校验和认证 TLS RF3 初始化。进一步确认原生 Runner 注册成功，随后就绪阶段超时。两路 API 健康为 200，Worker 未退出。独立预检确认同一容器的 bubblewrap 无法挂载 /proc。Linux 对照尚无容量数据。 [沙箱预检](mantis-b010cf8c-linux-single-host-rf3-53103319214-diagnostic.json) [Windows 阶段与节点遥测](mantis-b010cf8c-windows-scylladb-v43-capacity-telemetry.json) [Linux 启动诊断](mantis-b010cf8c-linux-single-host-rf3-53102644475-diagnostic.json)

`b010cf8c` 的 Platform 第一次有 102/105 项通过，MongoDB 日历双 Worker 用例失败，覆盖率聚合和总门禁随之失败。夹具清理通过。同一提交复跑后 **105/105** 项通过，按归档独立复算 Go 语句覆盖率为 **84.8621%**（147,644 / 173,981）。 [覆盖率回执](mantis-b010cf8c-platform-coverage-53096732351.json) 后续候选 `47db7e48` 对 v43 packed 路径的同分区报表发布最多等 2 ms 以合并请求，每批上限仍为 8，保持分区内条件写和队首顺序。候选已通过 2 项真库 RF3 用例和 13 个指定子场景，控制与候选的未插桩 Linux 制品已核验。Windows 同环境对照已完成首轮预热并进入四轮正式测量，恢复回执待采集。同一个 `47db7e48` 的完整 Platform 已排队。MongoDB 夹具仅在 ScyllaDB 两个候选轮均达到 150/200 ms、恢复结算 401 项、撤权与归属清理均通过后启动。 [真库回执](mantis-47db7e48-scylladb-runner-opening-hint-rf3-regression.json) [成对制品回执](mantis-47db7e48-linux-amd64-comparison-build-receipt.json)4.3 和最终发布门禁仍开放。 [同提交 Platform](https://github.com/bingocatlion/agent-task/actions/runs/53096732351) [下一候选真库回归](https://github.com/bingocatlion/agent-task/actions/runs/53101881232) [新候选同提交 Platform](https://github.com/bingocatlion/agent-task/actions/runs/53105278554)

Windows 首两轮各完成 100 项正式测量。对照 `b010cf8c` 新派发服务端 p95 为 **334.510 ms**，候选 `47db7e48` 的第一轮为 **316.591 ms**。两轮重放 p95 分别为 66.942 和 67.121 ms。对照 100 项已由原 Runner 结算。候选首轮超过 150 ms 门槛，四轮、p99 和恢复证据仍在采集。 [首两轮观察](mantis-47db7e48-windows-scylladb-v43-first-two-rounds-observation.json)

同一套 `b1999b64`／`b010cf8c` 未插桩制品在 GitHub 托管 Linux 单机三容器上完成认证 TLS RF3 四轮。同一个原生 Runner 结算 400 项正式请求及 24 项预热，退出后撤销凭证，夹具清理通过。两轮候选的新派发服务端 p95/p99 为 **288.041/299.615 ms**、**211.102/211.684 ms**，两轮均超过 150/200 ms。候选两轮 I/O 压力停顿增量为 **57、34 μs**，派发准备 p95 为 **194.719、128.418 ms**。Linux 测量是环境对照，Windows 仍为正式验收环境。 [Linux 四轮回执](mantis-b010cf8c-linux-single-host-rf3-53103761534-diagnostic.json)

Windows `b010cf8c` 的每轮 100 项均可复算准备阶段。候选两轮写权限校验 p95 为 **22.222、26.877 ms**，重放查询为 **22.627、19.547 ms**，沙箱准备为 **17.744、15.797 ms**。将报表发布和 FIFO 等待从同一请求逐条扣除后，两轮 p95 仍为 **266.460、301.368 ms**。这些是阶段反事实估算。新一轮 Linux 对照使用与当前 Windows 相同的 `b010cf8c`／`47db7e48` 制品，追加新建与重放各自的准备子阶段统计。 [Windows 阶段复算](mantis-b010cf8c-windows-scylladb-v43-critical-path.json) [新 Linux 对照](https://github.com/bingocatlion/agent-task/actions/runs/53107248022)

Windows `47db7e48` 四轮各完成 100 项正式派发，原 Runner 共结算 **400 项正式任务和 24 项预热**。两轮候选服务端 p95/p99 为 **316.591/336.198 ms**、**292.814/299.027 ms**，两轮对照为 **334.510/367.394 ms**、**243.005/260.602 ms**。两轮候选的报表发布等待 p95 为 **17.666、24.897 ms**，对照为 28.615、28.800 ms。逐条扣除报表等待和 FIFO 等待后，两轮候选的估算 p95 仍为 **289.375、261.123 ms**。四轮均有完整节点样本，第一节点候选轮的条件读取 p95 落在 **131.072–196.608 ms** 的直方图区间，三节点普通写入 p95 的区间上沿为 **8.192 ms**。容量未过。原 Writer 和原 Runner 已通过 **3→2→1→3** 恢复核验，失去多数派时拒写，恢复后核对 **401 项**结算。原 Runner 已正常退出和撤权，按归属移除了 4 个容器、4 个卷、1 个网络和 2 份暂存制品，共 116,306,794 字节。同提交 MongoDB 与最终发布仍受 ScyllaDB 容量门槛约束。 [故障恢复与清理回执](mantis-47db7e48-windows-scylladb-v43-rf3-preverification.json) [Windows 四轮与阶段数据](mantis-47db7e48-windows-scylladb-v43-capacity-telemetry.json)

同提交 `47db7e48` 的 Platform **105/105** 项通过。按原始归档和逐文件回执独立复算 Go 语句覆盖率为 **84.8505%**（147,633 / 173,992）。 [Platform 覆盖率回执](mantis-47db7e48-platform-coverage-53105278554.json)

Windows 两轮候选的 Runner 收尾读取排队 p95 为 **35.984、10.179 ms**。候选 `6127ecaa` 将 v43 packed 派发允许的同一 Runner 在途读取由一组调整为两组。每组只向该次读取开始前加入的请求返回结果，并继续使用实时 LOCAL_SERIAL 收尾校验。单测覆盖第二组提前完成时第三组可以开始，以及后续请求只接收其所属组的独立结果。本机以 Go 1.26.1 对隔离的 cohort 单测执行 10 次竞态检测通过。Go 1.26.12 真实认证 TLS RF3 回归通过 2 项用例及 13 个指定子场景，核验第二组提前完成和心跳中断后失效授权，夹具已清理。候选和对照的未插桩 Linux amd64 Execution 与 Runner 已核对提交、源码树和摘要，Windows 已开始初始化独立测试夹具。容量与恢复结果待采集。 [候选提交](https://github.com/bingocatlion/agent-task/commit/6127ecaaf66685410166d5d7876fd96fce0a05b3) [真实 RF3 回归回执](mantis-6127ecaa-scylladb-runner-opening-hint-rf3-regression.json) [成对制品回执](mantis-6127ecaa-linux-amd64-comparison-build-receipt.json) [回归与构建作业](https://github.com/bingocatlion/agent-task/actions/runs/53110048563)

`6127ecaa` 的 Windows 同环境观察已取得前三轮各 100 项测量。首轮对照新建派发服务端 p95 为 **286.482 ms**，两个候选轮为 **272.630、330.526 ms**，均超过 150 ms 门槛。两个候选的同键重放 p95 为 **93.150、87.712 ms**。已观察到首轮对照及首轮候选各结算 100 项。完整四轮的 p99、原始样本复算及故障恢复仍在采集。 [Windows 候选轮次观察](mantis-6127ecaa-windows-scylladb-v43-candidate-round-observation.json)

`6127ecaa` 的四轮原始容量数据已按摘要独立复算，原 Runner 结算 **400 项正式请求和 24 项预热**。两个候选轮服务端 p95/p99 为 **272.630/297.404、330.526/340.262 ms**，两个对照轮为 **286.482/303.656、363.542/416.441 ms**。两个候选的 Runner 收尾读取排队 p95 分别为 **9.624、16.626 ms**，两组对照为 **7.600、31.649 ms**。逐请求扣除原任务键查询的试算 p95 仍为 **259.780、316.138 ms**。将目标校验、命令和入队在每条请求内假设完全重叠的试算 p95 仍为 **187.505、203.631 ms**。两项试算用于判断单点优化的上限，实际容量以原始四轮测量为准。Windows 已验证 **3→2→1→3**，失去多数派时拒写，原 Writer 和 Runner 恢复后核对 **401 项**原任务及探针结算。原 Runner 已退出并撤权，按归属清理 4 个容器、4 个卷、1 个网络及两份暂存制品，共 116,303,808 字节。 [恢复和清理回执](mantis-6127ecaa-windows-scylladb-v43-rf3-preverification.json) [四轮原始样本复算](mantis-6127ecaa-windows-scylladb-v43-server-attribution.json)

已用两份已核验的 Windows 原始归档对照协调端分布。`47db7e48` 与 `6127ecaa` 的三个数据库容器及 Execution 进程使用相同核心集合。将 **131.072 ms** 作为直方图分析边界，`47db7e48` 的两个候选轮分别有 46、57 次慢条件读归在 `scylla1`，第二轮另有 19 次归在 `scylla3`。`6127ecaa` 两轮共有 54、74 次慢条件读，均归在 `scylla3`。这些计数来自节点聚合直方图。按每个请求分别压缩目标校验、命令与入队三段各 75% 的试算，`6127ecaa` 两轮的服务端 p95 仍分别为 **139.895、169.534 ms**。已加入分片级诊断，使用固定版本 Prometheus 端点和同一请求窗口内的双快照，验证分片计数、p95 区间和计数器重置检测。 [节点与阶段复算](mantis-windows-scylladb-capacity-bottleneck-47db7e48-6127ecaa.json) 真实 ScyllaDB 2025.1.17 探针已按分片独立复算 32 次 `LOCAL_SERIAL` 读取，两个分片分别记录 14、18 次，冷分片首笔指标可正确计入。 [分片探针回执](mantis-scylladb-coordinator-shard-probe-53119394555.json) [分片探针作业](https://github.com/bingocatlion/agent-task/actions/runs/53119394555) [固定版本指标接口](https://github.com/scylladb/scylla-seastar/blob/c0f7d12dd12cb8520a22782b4ca45453fd0962eb/doc/prometheus.md#aggregation)

与 Windows 完全相同的 `b010cf8c`／`47db7e48` 制品已完成 Linux 单机三容器 RF3 四轮，原 Runner 结算了 400 项正式请求和 24 项预热并退出撤权，夹具清理完成。两轮候选服务端 p95/p99 为 **102.331/109.807 ms**、**479.292/485.383 ms**。慢轮新建的原键查询 p95 为 **394.008 ms**，同键重放的查询 p95 为 **195.262 ms**，同窗只记录到 **24 μs** 的 I/O 压力停顿。该组是环境对照。 [Linux 四轮与准备阶段回执](mantis-47db7e48-linux-single-host-rf3-53107248022-diagnostic.json)

独立候选 `102a2873` 针对慢轮的原键查询。在同一 packed POST 查找路径内，精确 LOCAL_SERIAL 只读查询挂起 50 ms 时，驱动最多向下一台本地协调节点发起一次同查询，沿用数据库一致性与原任务键裁决。已加入真实 RF3 用例，分别让首次响应延后，校验第二台协调节点仍能返回精确缺失或已存在的原 Run。该候选独立构建。真实回归与制品校验通过后，若在先候选未过容量门槛且已完成撤权与清理，才使用同一台 Windows 做独立四轮对照。 [候选提交](https://github.com/bingocatlion/agent-task/commit/102a28736d1ed1f34400fedec5f1541e1c426bfc) [真库与制品作业](https://github.com/bingocatlion/agent-task/actions/runs/53111540151) [驱动的延迟备选读行为](https://gocql-driver.docs.scylladb.com/v1.20.0/speculative-execution.html)

首版 `102a2873` 在真库专项未通过「不同协调节点」断言。回执定位到该断言，原 RF3 夹具只向测试进程开放一个 CQL 入口，清理成功，Windows 作业未启动。修订候选 `014a35ca` 为该专项开放三个独立回环 CQL 入口，用节点 ID 和连接端点区分协调节点。派发查询仅在有可用备选节点时发起延迟读，节点池在执行间失去备选时以实时 `LOCAL_SERIAL` 重试。专项同时核对单入口只读一次，以及第二台协调节点正确识别原键缺失或读回原 Run。同提交已通过 2 项真实 RF3 用例和 16 个指定子场景。第二台协调节点分别返回精确缺失和原 Run，限制到单入口时只发起了一次一致性读取。专项夹具已清理。候选与对照的未插桩 Linux amd64 制品已按源码树和二进制摘要核验。`6127ecaa` 夹具撤权和清理通过后，`014a35ca` 的 Windows 对照已完成独立夹具创建和制品封存，正在启动三容器 RF3。同一对制品的托管 Linux RF3 对照已启动，继续核对原键查询长尾。 [修订后真库回执](mantis-014a35ca-scylladb-runner-opening-hint-rf3-regression.json) [成对制品回执](mantis-014a35ca-linux-amd64-comparison-build-receipt.json) [托管 Linux 对照](https://github.com/bingocatlion/agent-task/actions/runs/53116337869) [失败回执](mantis-102a2873-scylladb-replay-coordinator-regression-failure.json) [修订提交](https://github.com/bingocatlion/agent-task/commit/014a35ca9962b70f4e15342b36a9296b9bee0558) [修订后真库与制品作业](https://github.com/bingocatlion/agent-task/actions/runs/53114115710)

同一对 `47db7e48`／`014a35ca` 未插桩制品在托管 Linux 的单机三容器认证 TLS RF3 完成四轮，每成员 1 个分片。原 Runner 结算 **400 项正式请求和 24 项预热**，正常退出并撤权，测试夹具已清理。两个候选轮的新建派发服务端 p95/p99 为 **70.045/70.885、74.167/75.727 ms**，两轮对照为 **73.528/80.962、73.872/76.180 ms**。原键查询的候选 p95 分别为 3.956、3.590 ms，两组对照也低于 4 ms。这轮未复现此前原键查询的长尾。 [Linux 同制品四轮回执](mantis-014a35ca-linux-single-host-rf3-53116337869-diagnostic.json)

Windows 同一对制品的前三轮各完成 100 项测量并由原 Runner 结算。两个候选轮新派发服务端 p95 为 **272.603、281.012 ms**，均超过 150 ms。首轮对照为 **301.221 ms**。窗口还须完成第四轮及恢复。已核查 Windows 当前标准夹具每成员启动参数为 4 个分片。单分片 Windows 对照已准备并按前序夹具的归属清理顺序排队，使用同一对制品、原核心分配、H 盘、独立卷、认证 TLS、RF3 和原四轮负载，并采集分片指标。 [Windows 三轮观察](mantis-014a35ca-windows-scylladb-v43-candidate-round-observation.json)

`014a35ca` 的 Windows 四分片完整容量原始样本已复算，原 Runner 结算 **400 项正式请求和 24 项预热**。两轮候选服务端 p95/p99 为 **272.603/314.520、281.012/299.193 ms**，容量未过。与 Linux 同制品、同轮次比较，Windows 入队 p95 为 **96.096、80.933 ms**，Linux 为 **17.343、15.829 ms**。Windows 命令 p95 为 **87.118、91.454 ms**，Linux 为 **30.133、34.951 ms**。目标校验、准备及挂接也整体偏慢。逐阶段分位数用于定位，各阶段 p95 不作相加。Windows 已验证 **3→2→1→3**，失去多数派时拒写，恢复后原 Writer 与原 Runner 核对 **401 项**原任务及探针结算。原 Runner 已退出并撤权，按归属清理 4 个容器、4 个卷、1 个网络和两份暂存制品，共 116,316,972 字节。单分片对照的三个成员已启动并通过主机与网络预检。读回了四分片和单分片夹具的实际配置。同名成员的镜像、CPU 亲和性及其余启动参数一致，种子配置仅有本轮夹具身份差异。Windows 每成员配置 6 GiB 内存且 `overprovisioned=0`，托管 Linux 为 1 GiB 且 `overprovisioned=1`。两套夹具均未显式覆盖 commitlog 同步配置。Windows 分片对照继续使用独立数据卷和原四轮门槛。 [实际夹具配置对照](mantis-014a35ca-windows-shard-fixture-config-comparison.json) [Windows 恢复与清理回执](mantis-014a35ca-windows-scylladb-v43-rf3-preverification.json) [Windows 四轮阶段回执](mantis-014a35ca-windows-scylladb-v43-server-attribution.json) [同制品跨环境阶段对照](mantis-014a35ca-scylladb-linux-windows-stage-comparison.json)

Windows 单分片对照的两个候选轮各完成 100 项新建派发，并由原 Runner 分别结算 100 项。两轮服务端 p95 为 **502.530、451.729 ms**，均超过 **150 ms**，同键重放 p95 为 **74.138、97.321 ms**。第四轮及 3→2→1→3 恢复仍在采集。下一组对照使用原四分片夹具，增加空闲轮询与异步 I/O 轮询的关闭参数。同提交、独立卷、认证 TLS、RF3 和四轮门槛继续适用。后续夹具等待本轮撤权及归属清理凭证。 [单分片候选轮次回执](mantis-014a35ca-windows-one-shard-and-platform-first-attempt-observation.json)

冻结提交 `014a35ca` 的 Platform 首轮在 ScyllaDB 回切 MySQL 的真实 API、Worker 与 Runner 联验中失败。真实 Runner 已注册并创建派发，审批请求收到 HTTP 409。原回执只有状态码，冲突类型待复核。两库测试资源的独立清理标记已检查。已发起相同工作流中失败及受依赖阻塞的作业复跑。整仓仍须通过 **105/105 项**且同提交 Go 语句覆盖率至少 **84.8%**。4.3 与最终发布继续开放。 [Platform 作业](https://github.com/bingocatlion/agent-task/actions/runs/53120300101) [首轮审批失败](https://github.com/bingocatlion/agent-task/actions/runs/53120300101/job/164493796777)

冻结提交 `014a35ca` 的 Platform 第二次运行通过 **105/105 项**。原始覆盖率归档已按摘要和覆盖率作业核对，逐语句块与逐文件统计独立复算为 **147,664 / 174,012（84.8585%）**。同提交回切 MySQL 的真实 API、Worker 和 Runner 联验通过，审批已提交，检查点与清理已验证。独立审批诊断也通过，首轮 HTTP 409 未复现，首轮冲突类型仍未知。当前发布还需 Windows 双库容量与恢复回执。 [覆盖率回执](mantis-014a35ca-platform-coverage-53120300101.json) [真实审批复跑回执](mantis-014a35ca-platform-53120300101-attempt-2-live-processes.json) [独立诊断回执](mantis-014a35ca-sql067-approval-conflict-diagnostic-53125717678.json)

单分片原始样本已按摘要复算，原 Runner 共结算 **400 项正式派发和 24 项预热**。两轮候选服务端 p95/p99 为 **502.530/528.194、451.729/472.657 ms**。同制品四分片的入队 p95 为 **96.096、80.933 ms**，单分片为 **177.782、118.735 ms**。目标校验和命令阶段同样变慢，客户端额外往返 p95 则较低。审批冲突的独立诊断仅报告预先定义的错误分类，已启动同一真实联验。 [单分片容量回执](mantis-014a35ca-windows-scylladb-one-shard-v43-capacity-receipt.json) [四分片和单分片阶段对照](mantis-014a35ca-windows-scylladb-one-vs-four-shard-stage-comparison.json) [单分片阶段回执](mantis-014a35ca-windows-scylladb-one-shard-v43-server-attribution.json) [审批冲突诊断](https://github.com/bingocatlion/agent-task/actions/runs/53125717678)

单分片夹具的 **3→2→1→3** 恢复、失去多数派后的四项拒绝、以及恢复后原任务和探针的 **401 项**结算均已验证。原 Runner 正常退出且凭证已撤销。本轮归属清理核对了 4 个容器、4 个卷、1 个网络和 2 份制品归档。容量门槛仍开放。四分片轮询对照已启动，Docker 正创建本轮拥有的数据库成员和数据卷。 [恢复与清理回执](mantis-014a35ca-windows-scylladb-one-shard-v43-rf3-preverification.json)

同一测量窗口的 Linux 客体 CPU 压力计数折算为时间比例，四分片的候选两轮为 **11.0%、11.2%**，单分片为 **17.1%、29.0%**。I/O 全停顿从 **2.086、2.539 ms** 降到 **0.623、0.416 ms**。单分片候选两轮在同一节点的分片 0 登记了 **74、89 次**超过 131.072 ms 分析边界的条件读。这些观测支持继续排查 CPU 等待与协调端集中处理，尚未隔离宿主机调度与节点内部竞争的各自影响。 [单分片节点与客体压力](mantis-014a35ca-windows-scylladb-one-shard-coordinator-windows.json) [四分片节点与客体压力](mantis-014a35ca-windows-scylladb-coordinator-windows.json)

Windows 四分片轮询对照已验证三成员认证 TLS RF3 和实际容器参数。已完成首轮对照与首轮候选各 **100 项**测量，新建派发服务端 p95 为 **295.957、293.606 ms**，同键重放 p95 为 **73.085、77.399 ms**。原 Runner 已结算首轮对照全部任务。首轮候选超过 150 ms，余下轮次、恢复、凭证撤销和清理仍在执行。同一冻结提交的 MongoDB 复验将在这次 ScyllaDB 完成恢复和归属清理后使用独立夹具启动。 [前两轮观察回执](mantis-014a35ca-windows-four-shard-polling-first-two-rounds.json)

第二个轮询候选轮也已完成 **100 项**测量，新建派发服务端 p95 为 **325.460 ms**，同键重放为 **65.116 ms**。原 Runner 已结算首个候选的 100 项。末轮与恢复仍在采集。MongoDB 后续窗口已准备相同冻结制品，等待当前夹具完成恢复及归属清理。之后的 ScyllaDB 对照使用此前 Linux 达标的数据库配置组合，每成员 1 个分片、1 GiB 和共享环境设置。同一 Windows 引擎仍使用独立卷、认证 TLS 和 RF3。已为后续测量准备分片调度时间采样，四轮负载和门槛继续适用。 [候选轮次回执](mantis-014a35ca-windows-four-shard-polling-candidate-rounds.json) [Linux 同制品四轮回执](mantis-014a35ca-linux-single-host-rf3-53116337869-diagnostic.json)

四分片轮询对照的四轮原始样本与两套二进制摘要已核对，原 Runner 完成 **400 项正式派发和 24 项预热**。两轮候选的服务端 p95/p99 为 **293.606/314.208、325.460/352.987 ms**，两轮对照为 **295.957/318.928、360.866/385.970 ms**。与同制品四分片基线相比，两组候选窗口的客体 CPU 压力累计从 **595.631/644.248 ms** 降到 **169.149/141.471 ms**，I/O 全停顿累计从 **2.086/2.539 ms** 升到 **670.160/505.566 ms**。两项系统指标常用于定位，无法据此单独归因。恢复试验正在进行，Windows 已核对下一配置只修改分片数、内存和共享环境设置。 [四轮容量回执](mantis-014a35ca-windows-scylladb-four-shard-polling-v43-capacity-receipt.json) [阶段与客体压力对照](mantis-014a35ca-windows-scylladb-four-shard-polling-stage-comparison.json) [原始延迟复核摘要](mantis-014a35ca-windows-scylladb-four-shard-polling-v43-server-attribution.json) [协调节点与压力回执](mantis-014a35ca-windows-scylladb-four-shard-polling-early-coordinator-windows.json) [三节点参数预检](mantis-014a35ca-windows-scylladb-linux-profile-input-precheck.json)

四分片轮询夹具已完成 **3→2→1→3** 恢复和失去多数派时的四项拒绝。原 Writer 与原 Runner 核对 **401 项**原任务及探针，Runner 已正常退出并撤权。按归属核验清理了 4 个容器、4 个卷、1 个网络和 2 份暂存制品。后续 ScyllaDB 采样所用的四类调度计数器已在当前镜像的一个成员上读到各四组分片数据。当前 ScyllaDB 容量门槛仍开放。 [恢复与清理回执](mantis-014a35ca-windows-scylladb-four-shard-polling-v43-rf3-preverification.json) [完整协调节点回执](mantis-014a35ca-windows-scylladb-four-shard-polling-coordinator-windows.json) [调度计数器预检](mantis-014a35ca-windows-scylladb-reactor-counters-precheck.json)

Windows 的 MongoDB RF3 已在上一夹具撤权和归属清理后启动，并完成同一冻结制品的启动预检。回执验证了三个健康数据成员、两票多数派、强制 TLS、未认证读取拒绝和多数派日志确认。正式四轮新派发、同键重放、故障恢复和按归属清理待采证。 [MongoDB 启动回执](mantis-014a35ca-windows-mongodb-rf3-startup.json)

MongoDB 首轮对照与首轮候选各完成 **100 项**正式派发，原 Runner 已分别结算 100 项。两轮新派发服务端 p95 为 **95.214、104.476 ms**，重放 p95 为 **28.572、32.027 ms**。首轮候选超过严格低于 100 ms 的新派发门槛。历史达标候选 `e4b43fff` 的首个候选轮为 98.632 ms，其 MongoDB 存储包与本轮源码树摘要一致，本轮夹具沿用历史配置。分阶段原始耗时待复核，剩余轮次及完整故障恢复继续采样。 [MongoDB 首个候选观察回执](mantis-014a35ca-windows-mongodb-rf3-first-candidate-observation.json) [历史 Windows 回执](mantis-e4b43fff-windows-mongodb-rf3-preverification.json)

第二个 MongoDB 候选轮的 **100 项**也已由原 Runner 结算，新派发服务端 p95 为 **82.871 ms**，重放为 **21.729 ms**，本轮两项达到门槛。首个候选轮的新派发未达标，双轮容量验收仍开放。正在采集最后一轮对照、完整恢复与清理证据。 [两轮候选观察回执](mantis-014a35ca-windows-mongodb-rf3-candidate-rounds-observation.json)

冻结制品 MongoDB 完成四轮 **400 项**正式派发与 **24 项**预热，原始文件与结算摘要已复算。两轮候选的新派发 p95 为 **104.476、82.871 ms**，重放为 **32.027、21.729 ms**。单成员降级、失去多数派拒写和恢复均通过，原 Writer 与原 Runner 核对 **401 项**原任务及探针。Runner 已退出并撤权，4 个容器、4 个卷、1 个网络和两份暂存制品已按归属清理。MongoDB 双轮容量仍开放。 [完整回执](mantis-014a35ca-windows-mongodb-rf3-preverification.json) [原始容量复算](mantis-014a35ca-windows-mongodb-rf3-capacity-receipt.json)

首个 MongoDB 候选有 **12 项**新派发达到或超过 100 ms，均未记录事务重试。与历史达标试验首个候选轮相比，事务体 p95 为 **50.024/51.840 ms**，提交 p95 为 **12.605/11.084 ms**。当前 MongoDB 成员与 Execution 容器均无 CPU 绑定。同制品 CPU 隔离方案已在 Windows 上通过语法和配置预检，三个数据库成员及执行容器使用互不重叠的 CPU 集合，夹具其余配置已核对。当前 MongoDB 夹具清理后，ScyllaDB 共享环境配置对照已启动。CPU 隔离 MongoDB 将在其恢复与清理完成后接续。 [请求阶段对照](mantis-014a35ca-windows-mongodb-stage-comparison.json) [当前 CPU 配置回执](mantis-014a35ca-windows-mongodb-rf3-cpu-placement.json) [后续 CPU 隔离预检](mantis-014a35ca-windows-mongodb-cpu-isolation-precheck.json)

共享环境对照的运行前校验已通过。实际容器参数确认三成员各使用 **1 个分片、1 GiB** 内存和共享环境设置，三成员已加入同一认证 TLS RF3 环，使用独立数据卷并保留持久化写入。Docker Linux 引擎、内部网络与 SSD 数据盘已核验，执行容器已启动。四轮容量和故障恢复继续实测。 [共享环境启动回执](mantis-014a35ca-windows-scylladb-linux-profile-startup.json)

共享环境对照的前两轮各完成 **100 项**测量。对照与首个候选的新派发服务端 p95 分别为 **319.118、297.426 ms**，重放 p95 为 **80.092、63.735 ms**。原 Runner 已结算首轮对照全部 100 项。首个候选超过 150 ms 门槛，其余轮次、恢复和清理仍在实测。已在 GitHub Actions 启动同一对制品的 Linux RF3 环境诊断，记录相同的反应器分片调度计数。 [前两轮观察回执](mantis-014a35ca-windows-scylladb-linux-profile-first-candidate.json) [Linux 同制品调度诊断](https://github.com/bingocatlion/agent-task/actions/runs/53137368703)

Windows 共享配置的 A/B/B/A 四轮已按原始摘要复算，原 Runner 结算 **400 项正式派发和 24 项预热**。两轮候选新派发服务端 p95/p99 为 **297.426/299.957 ms** 和 **378.453/396.196 ms**，两轮对照为 **319.118/329.656 ms** 和 **279.802/296.677 ms**。两个候选均未达到 150/200 ms 门槛。原 Writer 与 Runner 已进入故障恢复。 [四轮容量回执](mantis-014a35ca-windows-scylladb-linux-profile-v43-capacity-receipt.json)

两轮候选的命令阶段 p95 为 **125.809、168.212 ms**，入队为 **90.160、68.484 ms**。逐请求扣除已记录的报表发布与 FIFO 等待后，复算 p95 仍为 **263.658、338.158 ms**。节点普通写入 p95 的区间上沿为 **7.168 ms**，条件读取在不同协调节点达到 **81.920–196.608 ms** 的区间。客体 I/O 全停顿在两个候选测量窗累计 **216.483、271.011 ms**，分片 CPU steal 计数均无增量。等待同制品 Linux 数据核对调度和 I/O 差异。 [服务端阶段回执](mantis-014a35ca-windows-scylladb-linux-profile-v43-server-attribution.json) [协调节点与压力回执](mantis-014a35ca-windows-scylladb-linux-profile-early-coordinator-windows.json)

Windows ScyllaDB 共享配置已完成 **3→2→1→3** 恢复，失去多数派时四项操作按预期被拒绝。恢复后原 Writer 与原 Runner 核对 **401 项**原任务及探针，Runner 正常退出并撤权。按归属核验清理了 **4 个容器、4 个卷、1 个网络**及 **2 份暂存制品**。本次容量失败，MongoDB CPU 隔离队列已具备启动所需的 ScyllaDB 收尾回执。 [恢复与清理回执](mantis-014a35ca-windows-scylladb-linux-profile-v43-rf3-preverification.json) [暂存清理回执](mantis-014a35ca-windows-scylladb-linux-profile-staging-cleanup.json) [完整协调节点回执](mantis-014a35ca-windows-scylladb-linux-profile-coordinator-windows.json)

同一对制品在托管 Linux 的认证 TLS RF3 上完成四轮，原 Runner 结算 **400 项正式派发和 24 项预热**后退出撤权。两轮候选的新派发服务端 p95/p99 为 **69.124/71.124、71.848/73.390 ms**。两边均为三容器，每成员 1 分片、1 GiB，原始摘要对应四个完整调度计数窗口。Linux 的命令阶段 p95 为 **29.556、31.209 ms**，Windows 为 **125.809、168.212 ms**。Linux 的入队 p95 为 **15.065、17.509 ms**，Windows 为 **90.160、68.484 ms**。 [Linux 诊断回执](mantis-014a35ca-linux-single-host-rf3-53137368703-diagnostic.json) [同制品阶段及调度对照](mantis-014a35ca-scylladb-shared-profile-reactor-comparison.json)

两个候选测量窗的 I/O 全停顿累计在托管 Linux 为 **0、8 μs**，Windows Linux 客体为 **216.483、271.011 ms**。Seastar 分片调度估算与活跃时间的比率在 Linux 为 **5.342%、4.600%**，Windows 均为 0。该计数描述 Seastar 的测量范围，无法评估宿主机调度时间。此前 Windows 四分片基线在低 I/O 停顿下也未过门槛，仍需区分宿主存储路径、调度与协调节点行为。Windows 实测继续用于发布容量门禁。 [四轮交叉校验](mantis-014a35ca-scylladb-shared-profile-reactor-comparison.json)

ScyllaDB 夹具撤权与清理验证后，Windows MongoDB CPU 隔离夹具已启动。读回三个成员的 CPU 集合 **4–11、12–19、20–27**，执行服务为 **28–51**。三个数据成员健康，强制 TLS，两票多数派日志确认，未认证读返回拒绝。四轮新派发与同键重放、故障恢复和原 Runner 结算继续采证。 [MongoDB 启动回执](mantis-014a35ca-windows-mongodb-cpu-isolated-startup.json)

Windows MongoDB CPU 隔离的前两轮各测量并结算 **100 项**。对照新派发与重放 p95 为 **91.422、30.980 ms**，首个候选为 **146.920、38.691 ms**。首个候选的新派发未达到严格低于 100 ms 的门槛。其余轮次、恢复和按归属清理继续采集。 [首个候选观察回执](mantis-014a35ca-windows-mongodb-cpu-isolated-first-candidate.json)

CPU 隔离的两个候选轮各结算 **100 项**，新派发 p95 为 **146.920、173.915 ms**，重放为 **38.691、41.689 ms**。两个候选的新派发均超过 100 ms。原 Runner 进入恢复并核对单成员降级。停止第二个成员时 Docker API 返回 502，随后 Linux 引擎命名管道消失。原 SSH 控制连接随后也已断开。第四轮原始摘要、失去多数派拒写、完整复员、原 Runner 撤权与按归属清理仍待采证。 [恢复中断观察回执](mantis-014a35ca-windows-mongodb-cpu-isolated-recovery-interruption.json)

通过恢复的 SSH 控制连接从 Windows 保存目录取回四轮容量、结算及降级原件，按原始摘要复算 **400 项正式派发和 24 项预热**。两轮候选的新派发 p95/p99 为 **146.920/150.153、173.915/178.184 ms**，重放 p95 为 **38.691、41.689 ms**。两轮对照新派发 p95 为 **91.422、139.538 ms**。原生 Runner 在降级阶段对 **400 个**原派发键和 Run ID 的查询均可核对。 [四轮容量回执](mantis-014a35ca-windows-mongodb-cpu-isolated-capacity-receipt.json) [原件归档清单](mantis-014a35ca-windows-mongodb-cpu-isolated-archive-receipt.json)

与同制品原配置相比，两轮候选的准入等待 p95 从 **9.521、9.458 ms** 增至 **43.304、55.568 ms**。首轮还有项目冲突和事务重试，第二轮则在准入和 HTTP 准备阶段同时增大。各阶段依据同一请求采样，分位数不可直接加总。 [同制品 MongoDB 阶段对照](mantis-014a35ca-windows-mongodb-cpu-isolated-phase-diagnostic.json)

Windows Docker 引擎恢复后，原夹具四个容器均已退出，原 Runner 和 Writer 已结束。原件归档后按原身份移除了 **4 个容器、4 个卷和 1 个私有网络**，复核归属资源为空。多数派失效、同一进程复员及原 Runner 撤权仍缺正式证据。 [中断夹具清理回执](mantis-014a35ca-windows-mongodb-cpu-isolated-interrupted-fixture-retirement.json)

中断夹具的容器与卷归属清理完成后，按发布制品摘要核对并删除候选和对照的 **2 份暂存归档**，共 **116,316,972 字节**。原始验收归档仍可复算，存储短测的镜像暂存归档也已核对为空。 [暂存文件清理回执](mantis-014a35ca-windows-mongodb-interrupted-staging-cleanup.json)

按同一请求中的准入批次、事务体、提交和重试耗时核对共享计时组合，Windows 原配置的两轮候选均形成 **5 组各 20 项**。CPU 隔离后分别观察到 **6、8 组**共享计时组合，每轮另有 2 项缺少批次跨度。这与隔离试验更长的准入等待一致，计时组合仅用于定位批次形态。 [准入批次计时观察](mantis-014a35ca-windows-mongodb-admission-signatures.json)

独立存储诊断在托管 Linux 已运行。三条写入流使用三份新建命名卷，每窗 **1,200 次** 16 KiB 写入及同步。命名卷两个窗口的 `fdatasync` p95/p99 为 **0.434/0.517、0.393/0.504 ms**，同容器内存对照为 **0.377/0.461、0.347/0.427 ms**。三份卷已按归属移除。Windows 等原 MongoDB 夹具状态恢复核查后再用相同镜像和脚本。该测试衡量独立存储路径，发布仍需原业务容量和恢复回执。 [Linux 存储短测回执](mantis-rf3-volume-linux-53142486982-diagnostic.json) [CI 原始制品](https://github.com/bingocatlion/agent-task/actions/runs/53142486982)

同镜像、同脚本的 Windows 和 Linux 存储短测已完成。每个测量窗有三条流、1,200 次 16 KiB 同步写。Windows 命名卷的 `fdatasync` p95/p99 为 **1.407/1.637、1.362/1.608 ms**，Linux 为 **0.434/0.517、0.393/0.504 ms**。两边的内存对照 p95 都低于 **0.45 ms**。两边各三份测试卷均已清理。这项对照测到 Windows 命名卷同步写更慢，测试范围不含复制确认、条件读写和派发排队。 [同镜像存储对照](mantis-rf3-volume-linux-windows-comparison.json)

MongoDB Linux 对照使用 `47db7e48` 和 `014a35ca` 的原 Execution、Runner 制品，与 Windows 相同的 MongoDB 8.0.32 镜像摘要、三份命名卷、认证 TLS 和多数派日志。两次 Ubuntu 24.04 作业均在数据库启动阶段退出，归属清理通过。第二次诊断确认三个成员均因 **Linux 6.19 及更新内核的兼容性限制**拒绝启动。已切换到 GitHub 托管 Ubuntu 22.04，并记录实际内核。A/B/B/A 四轮、每轮 100 项和并发 20 继续适用。Windows 仍是发布验收环境。 [首次启动回执](mantis-014a35ca-linux-mongodb-single-host-rf3-53147836311-diagnostic.json) [启动失败原始回执](mantis-014a35ca-linux-mongodb-single-host-rf3-53148895037-diagnostic.json) [Ubuntu 22.04 对照作业](https://github.com/bingocatlion/agent-task/actions/runs/53149192341) [GitHub Ubuntu 22.04 镜像记录](https://github.com/actions/runner-images/blob/main/images/ubuntu/Ubuntu2204-Readme.md)

MongoDB 的 Ubuntu 22.04 对照在 **6.8.0-1077-azure** 内核上完成。真实认证 TLS RF3 下，原 Runner 结算 **400 项正式派发和 24 项预热**，退出后凭证撤销，归属清理通过。两个候选轮新派发服务端 p95 为 **66.041、122.659 ms**，重放 p95 为 **35.823、49.418 ms**。第二轮新派发超过 100 ms 门槛。同制品 Windows 原配置的两轮新派发 p95 为 **104.476、82.871 ms**。 [Linux 四轮回执](mantis-014a35ca-linux-mongodb-single-host-rf3-53149192341-diagnostic.json) [同制品三组阶段对照](mantis-014a35ca-mongodb-linux-windows-comparison.json)

Linux 候选从快轮到慢轮的准入等待 p95 由 **11.391 ms** 增至 **27.843 ms**，事务体由 **16.035 ms** 增至 **40.066 ms**，多数派提交由 **4.938 ms** 增至 **5.583 ms**。慢轮有 **15 项**请求记录项目写冲突，快轮无此标记。阶段分位数用于定位耗时，各阶段分位数不相加。跨平台对照支持继续核查准入、事务重试和项目写围栏。 [阶段回执](mantis-014a35ca-mongodb-linux-windows-comparison.json)

MongoDB 候选 `44b9981b` 将常规首次领单的两次 Run 写入合为一次条件更新。项目与 Runner 授权围栏仍在同一事务中执行，租约使用 MongoDB 主节点时钟。真实副本集通过 **8 项具名回归**，涵盖代次 0 和 1、旧记录回退、领单前会话到期和按原顺序退回队列。本轮已核对夹具清理。 [真库回执](mantis-44b9981b-mongodb-first-worker-claim-regression.json) [同提交 CI](https://github.com/bingocatlion/agent-task/actions/runs/53153665070)

在同次 Ubuntu 22.04 三容器认证 TLS RF3 对照中，每轮 100 项，并发 20。候选两轮的新派发 p95 为 **55.876、72.345 ms**。同键重放 p95 为 **28.700、29.518 ms**，两轮均低于 100 ms。旧制品两轮的新派发 p95 为 **144.364、58.856 ms**。重放 p95 为 **75.091、226.818 ms**。原生 Runner 结算 **400 项正式派发和 24 项预热**，退出后凭证已撤销，夹具清理通过。Windows 正式夹具已启动。同一提交的 Platform CI 已启动，4.3 仍开放。 [Linux 四轮回执](mantis-44b9981b-linux-mongodb-single-host-rf3-53153665070-diagnostic.json) [同提交 Platform](https://github.com/bingocatlion/agent-task/actions/runs/53156723077)

`44b9981b` 的同提交 Platform 首轮通过 **102/105 项**。SQL 067 真库已核对真实 Runner 注册与新派发。审批端点返回 **HTTP 409**，覆盖率门禁和总门禁因此未通过。夹具已核对 MySQL 容器、网络与 ScyllaDB 清理回执。已启动同提交失败项复跑，并用三个独立夹具捕获审批冲突类别。 [首轮回执](mantis-44b9981b-platform-53156723077-attempt-1.json) [同提交 Platform](https://github.com/bingocatlion/agent-task/actions/runs/53156723077) [冲突诊断](https://github.com/bingocatlion/agent-task/actions/runs/53160912837)

SQL 067 的三个独立专项均通过。每个夹具核对两次真实审批、检查点和清理。三组均未复现 HTTP 409。正式 Platform 第二次运行已启动，继续核对同一发布候选。 [专项回执](mantis-08c2b2ac-sql067-approval-diagnostic-53160912837.json) [三组复跑](https://github.com/bingocatlion/agent-task/actions/runs/53160912837)

`44b9981b` 的 Windows 单机三容器 MongoDB 认证 TLS RF3 已完成容量测量。真实 Runner 结算 **400 项正式派发和 24 项预热**。两轮候选新派发服务端 p95 为 **99.198、106.242 ms**，重放 p95 为 **30.705、25.318 ms**。第二轮新派发超过 100 ms。按准入与事务共享计时核对，第二轮超标的 20 项集中在同一计时组。该组等待 **5.866–9.944 ms**，事务体 **48.891 ms**，提交 **9.875 ms**。第二轮的请求准备 p95 为 **21.131 ms**，第一轮为 **16.863 ms**。[四轮容量回执](mantis-44b9981b-windows-mongodb-rf3-capacity-receipt.json) [请求阶段回执](mantis-44b9981b-windows-mongodb-rf3-phase-attribution.json)

原 Writer 和原生 Runner 已通过 **3→2→1→3** 恢复核验。失去多数派时四类请求按预期拒绝。恢复后核对 **401 项**原任务及探针。Runner 凭证已撤销。已按归属清理 **4 个容器、4 个卷、1 个网络**和两份暂存制品。MongoDB 容量门槛仍开放，Windows ScyllaDB 同制品探针已排队。 [四轮、故障恢复与清理回执](mantis-44b9981b-windows-mongodb-rf3-preverification.json)

ScyllaDB `af825167` 在 Linux 单机三容器认证 TLS RF3 中，使用与执行服务相同的 GoCQL 连接配置，在独立表测量 **2,400 次** CQL 操作。每组 100 项，覆盖并发 1 和 20。并发 20 时，1、8、64 和最多 256 桶的条件写 p95 分别为 **34.476、19.133、11.411、11.834 ms**，串行读 p95 分别为 **27.141、14.649、14.726、6.204 ms**。256 桶组在 100 项负载中实际访问 100 个分区。测试使用独立表和持久化 RF3，未执行 Mantis HTTP 派发或 Runner。三个数据库容器、卷及网络已按归属清理。 [CQL 原始回执](mantis-af825167-linux-scylladb-rf3-partition-cql-diagnostic.json) [Linux 真库作业](https://github.com/bingocatlion/agent-task/actions/runs/53158517699)

同一探针代码的 Linux 复跑覆盖另 **2,400 次** 测量。并发 20 时，四组条件写 p95 为 **29.236、15.402、10.242、9.955 ms**。两个试验都观察到单分区的条件写尾延迟高于分散分区。复跑的 Linux amd64 探针已独立验证提交、制品摘要和 ELF，测试回执记录了该二进制实际运行时的 SHA-256。Windows 对照可使用这份精确制品。 [复跑与制品回执](mantis-f30b2567-linux-scylladb-rf3-exact-probe-repeat.json) [同一次 Linux 复跑](https://github.com/bingocatlion/agent-task/actions/runs/53159171810)

Windows ScyllaDB 探针队列已绑定 Linux 复跑二进制的 SHA-256。脚本经 Windows PowerShell 5.1 语法核验，已核对先前清理完毕的独立三容器模板、命名卷、内部网络和镜像。探针安排在当前 MongoDB 正式夹具退出并核对清理后启动，Windows 的 CQL 实测仍待回执。 [Windows 探针脚本](https://github.com/bingocatlion/agent-task/commit/ba440e385fa57c225654ace7c265a4640c784899)

历史达标依据包括 `e47cf0b4` 在三台独立 ECS 上的正式对照，两轮新建派发服务端 p95/p99 为 **112.523/119.138、129.459/131.856 ms**。更早的单物理主机三副本在 v16 目录、ARM64 数据节点和原生 Runner 上测得新建派发服务端 p95 **76.433、89.360 ms**。两项记录的制品和环境均与当前 Windows v43 不同。 [三机验收](mantis-integrated-scylladb-rf3-e47cf0b4-receipt.json) [早期单机复测](scylladb-execution-middle-authority-capacity-repeat-receipt.json)

Windows 曾用同一 `27e82336` 制品及相同负载做 CPU 绑定对照，新建派发 p95 从 **369.187 ms** 降至 **299.787 ms**，因此资源分配能解释部分差距。`7025b42f` 首个候选轮普通写入 p95 在 **6.144–7.168 ms**，仍观察到 Runner 校验、命令和入队阶段 p95 分别为 **70.386、83.925 和 43.662 ms**。4 秒尖峰轮同时出现三个节点写入长尾和服务端多个阶段耗时增长。新候选将记录 Linux CPU、I/O 和内存压力，以及 ScyllaDB commitlog 和 reactor stall 计数，以区分常态服务端耗时与间歇性尖峰。 [独占核对照](mantis-27e82336-windows-scylladb-exclusive-core-screen.json) [本轮逐阶段摘要](mantis-7025b42f-windows-scylladb-v43-result-summary.json)

候选 `3aa3ba6c` 用短期打开快照选择本次的项目和账户读取。关闭读取仍使用实时 `LOCAL_SERIAL`，只有版本和操作 ID 完全相符才可复用快照。一旦 Runner 变更或旧权限结论可能过时，会重新走当前授权检查。已启动成对制品构建和真实 RF3 回归，重点验证跨会话撤权及被拒派发没有产生原任务。 [源码提交](https://github.com/bingocatlion/agent-task/commit/3aa3ba6cb08b1d6f9b4800cd52d7912483889295) [真实 RF3 专项](https://github.com/bingocatlion/agent-task/actions/runs/53082386453)

单次读取候选 `05395754` 已通过 2 项顶层真实 ScyllaDB RF3 用例和 12 个指定子场景。查询观察器确认正常固定票据变更使用一次状态读取，原 FIFO 页读取按需执行，旧操作重放和跨任务冲突均通过。候选及 `7cc22d02` 的未插桩 Linux amd64 原生制品均已按摘要和构建信息核对。若前一候选在 Windows 四轮里未过门槛，待故障恢复、原 Runner 撤权及资源清理凭证齐备后进入同环境对照。 [回归回执](mantis-05395754-scylladb-fixed-transition-snapshot-rf3-regression.json) [成对制品回执](mantis-05395754-linux-amd64-comparison-build-receipt.json)

后续候选 `606880ac` 在等待报表和运行索引时预读冷工作流分片头，再按原开放代次执行条件写。真实 RF3 回归将核对索引阻塞期间完成只读探测，以及另一会话从空分片创建并冻结后原派发仍被拒绝。 [源码提交](https://github.com/bingocatlion/agent-task/commit/606880acbcbf4bdee3fc3a04184ef1ad3c40f753) [真实 RF3 与成对制品作业](https://github.com/bingocatlion/agent-task/actions/runs/53075726013)

后续候选 `7cc22d02` 复用进程内已经核对过的 packed FIFO 队首。每次复用前都重新以 LOCAL_SERIAL 读取 Runner 队列头，跨实例的预留或拒绝使队列版本变更时会重新读取页面和票据。预留仍以实际版本进行条件写。真实 RF3 回归会核查稳定队首从 3 次串行查询降为 1 次，并验证另一客户端推进队列后按新版本读取。 [候选代码](https://github.com/bingocatlion/agent-task/commit/7cc22d02e511a7e4db55e16e79d0e90b3fc57bcb) [队首版本回归](https://github.com/bingocatlion/agent-task/actions/runs/53070408904)

使用 `python3 scripts/analyze-mantis-scylla-rf3-dispatch.py --capacity-dir <capacity> --output <diagnostics.json>` 复算完整四轮正式请求的服务端 p95、p99 和分阶段时间。脚本核验每轮原始文件的 SHA-256、请求数与原 Runner 结算数，再逐请求区分串行阶段与重叠细项。客户端往返扣除服务端计时后的余额单独输出，阶段扣减只供定位性能瓶颈。

a2e1f4af 的 Windows ScyllaDB 运行与恢复已通过。原 Runner 完成 400 项派发及 24 项独立预热。多数派丢失时四类请求拒绝，原成员复员后核对 401 项结算、凭证撤销、4 个容器、4 个卷、1 个网络和两份暂存制品清理。 [Windows ScyllaDB 回执](mantis-a2e1f4af-windows-scylladb-compatibility-recovery.json)

57b2dde2 的 Linux MongoDB 完成四轮容量和故障恢复。候选新派发服务端 p95 为 **57.674、54.261 ms**，同键重放为 **37.116、28.827 ms**。失去多数派后核对四类拒绝、复员后 401 项原 Runner 结算、撤权和按归属清理。同候选的 Linux ScyllaDB 新派发 p95/p99 为 **128.784/132.120、115.253/134.513 ms**，两轮重放也达标。原进程在少数派拒绝探针前后均有证据。三成员重新启动后缺少原进程的身份回执，恢复仍开放，按归属清理通过。 [Linux MongoDB 回执](mantis-57b2dde2-linux-mongodb-capacity-recovery.json) [Linux ScyllaDB 诊断](mantis-57b2dde2-linux-scylladb-recovery-diagnostic.json)

57b2dde2 的 Platform 复算确认 222 项 ScyllaDB 存储测试和 15 项 HTTP 测试均已分配，store-3 的两项 RF3 真库测试通过。汇总器中的旧名单仍使整仓止于 **103/105**。31e49d67 使分片和汇总读取同一清单，缺少 RF3、拓扑不符、测试分配变更的校验均能拒绝。同提交 Platform、未插桩构建和 Linux 双库四轮复验已启动。Windows 将串行使用同一新制品。 [Platform](https://github.com/bingocatlion/agent-task/actions/runs/53288426006) [冻结构建](https://github.com/bingocatlion/agent-task/actions/runs/53288777115) [Linux 容量与恢复](https://github.com/bingocatlion/agent-task/actions/runs/53289654647)

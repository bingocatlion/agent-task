# Windows Docker RF3 恢复证据

在本地对 Windows 恢复脚本导出的原始目录运行收集器。`--source` 指向同一后端、同一次恢复的目录。`--output` 使用尚未创建的目录，收集器验证完整后一次性发布。

```sh
python3 scripts/collect-mantis-windows-rf3-recovery.py \
  --backend scylladb --source /path/to/original-windows-recovery \
  --output /path/to/scylla-recovery-overlay
```

收集器根据 `capacity/terminal.json` 中的摘要读取四个原始 `capacity/raw/round-N.capacity.json`。这些报告只用于绑定四轮原始 Run、运行环境和 Runner 身份。容量、预热和制品归档由发布验证流程单独核验。原始容量报告中的拓扑标记由原始记录决定。旧 ScyllaDB 报告中的物理拓扑标记仍会在 Windows 容量发布门槛被拒绝。

把 overlay 的 `evidence/` 内容加入对应后端的发布证据目录。这里的三个探针 JSON 和四个 ScyllaDB `.ring` 文件保留原始字节。`windows-recovery-original/` 保存 Windows 脚本从 Docker、数据库和运行进程取得的四个原始阶段快照。发布后端回执采用 `windows-recovery-receipt.json` 中的 `recovery_scope` 和 `recovery` 字段，阶段摘要绑定探针的原始字节。最终仍运行 `scripts/verify-mantis-rf3-release.py --topology windows-docker-rf3-tls-majority` 核验完整证据。

完整 `docker-topology.json` 以同一 Windows 主机采集的资料为依据。Windows 版本和 Docker 引擎 ID 来自主机预检，数据 VHDX 路径和 SSD 类型来自 Windows 存储检查。内部网络及所有者标签来自 `docker network inspect`，容器、命名卷和运行状态来自各阶段的 Docker 检查，MongoDB 选主或 ScyllaDB 成员状态来自各自数据库的探测。认证 TLS、RF3 和持久写入配置来自实际运行的数据库检查。

Runner 停止和凭据撤销使用同一恢复 Runner 的正式 `fixture/cleanup.json`。Docker 清理证据记录同一所有者的容器、命名卷和网络删除，并在主机上重新检查各资源已经不存在。`rf3-cleanup.log` 必须来自该检查。停止的容器状态只证明退出状态，阶段计数只证明该阶段的探测覆盖。收集器从阶段快照和探针输出恢复证据，不生成主机拓扑、凭据撤销或资源删除证据。

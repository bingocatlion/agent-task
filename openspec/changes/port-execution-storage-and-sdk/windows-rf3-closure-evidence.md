# Windows RF3 拓扑与清理证据

为 MongoDB 和 ScyllaDB 分别保留同一正式夹具的四类原件。运行期间用 `scripts/capture-mantis-windows-rf3-host-network.ps1` 采集宿主机、Docker 数据盘和内部网络。保留真实数据库启动证明和 [故障恢复原件](windows-rf3-recovery-evidence.md)。Runner 正常退出、撤权且数据库容器已停止后，保留 `scripts/cleanup-mantis-windows-rf3-docker.ps1` 生成的审计计划和按计划执行后确认资源已不存在的 JSON。

MongoDB 安装执行目录后，在停止任一成员之前，采集本轮数据库启动证明。将 `scripts/capture-mantis-windows-rf3-mongodb-bootstrap.js` 放入夹具已挂载为只读的 `seeds` 来源，在原主节点内执行以下命令。按实际原主节点替换示例中的 `mongo1`，命令成功后保存标准输出原件。探针核对匿名读取被拒、应用角色可读执行目录、服务端强制 TLS、多数派日志和三名健康投票成员。正式 MongoDB 夹具仍需完成这项在线采集。

```powershell
docker compose -f $DatabaseCompose exec -T mongo1 mongosh --quiet --host localhost --port 27017 --tls --tlsCAFile /run/mantis-tls/ca.crt --file /fixture-seeds/capture-mantis-windows-rf3-mongodb-bootstrap.js
```

ScyllaDB 使用初始化脚本生成的 `scylladb-topology-before.json`，并用同轮的原始 `before.ring.txt` 核对成员。两库都要求主机、引擎、夹具归属、网络和成员与原始阶段记录一致。

`--source` 使用原始恢复目录，包含 `capacity/terminal.json`、完整的正式与预热 `capacity/raw/` 文件、各阶段快照、探针和原始 `cleanup.json`。ScyllaDB 用相同入口并传 `--backend scylladb` 和该库自己的启动回执。

```sh
python3 scripts/normalize-mantis-windows-rf3-closure.py --backend mongodb \
  --source "$raw" --host-network "$host_network" --bootstrap "$database_bootstrap" \
  --cleanup-plan "$docker_cleanup_plan" --cleanup-raw "$docker_cleanup_raw" --output "$closure"
```

将通过容量门槛的 `docker-topology.json`、`fixture/cleanup.json` 和 `windows-closure-original/` 放入对应数据库的发布证据目录。`windows-closure-receipt.json` 提供 `topology` 和 `cleanup` 字段供发布回执引用。完整发布验收还需两库的当轮容量和恢复结果、制品证明及两库实际清理记录。

正式形状的四轮对照已完成和结算、但候选延迟超出门槛时，显式加 `--allow-failed-capacity` 可生成独立的拓扑和清理审计。该快照保留 `diagnostic_capacity_gate_failed`，发布验证器会拒收。原始容量、恢复、撤权、资源归属和实际删除仍须逐项核对。短测范围、不完整的四轮原件和无法证明归属的挂载无法通过该审计。

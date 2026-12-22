# MySQL Insight 历史用量归档

`migration-mongodb-plan` 和 `migration-mongodb-stage` 均支持 `-db-mongodb-include-insight-history`。两步须使用相同的历史选项。该选项可与 `-db-mongodb-include-mr-history` 一起使用。未指定选项时，原导出计划与同批回执的编码保持兼容。

导出从项目的 InnoDB 事务快照读取外部执行。归档核对原记录键、执行键、源项目、原用户映射及执行结束时间。MySQL 会调整 JSON 的空白与键顺序，采集器按原 Go 类型重新编码后校验原记录的内容摘要。归档保留执行和用量、来源和实际使用的用户映射。执行 URL 被省略，源凭证列、凭证摘要、源前缀和其他用户映射不进入归档。

暂存将历史证据和原迁移证明写入同一隔离账本。独立读者运行现有 `migration-mongodb-verify`，按原摘要验证归档范围、版本、标识及字段类型。旧验收命令沿用原参数。传入 Insight 选项时，即使该项目没有历史记录，仍会记录明确的零条覆盖。线上报表与回切开关沿用现有权限与完整性要求，待接入已验证的历史证据后再启用。

计划和暂存命令可同时使用 `-db-mongodb-include-issue-roster`。选项记录同一 MySQL 快照中的原项目和需求标识，包括从未派发或没有 MR 的需求。关系行与原内容的标识或项目不一致时停止归档。独立读者沿用原 `migration-mongodb-verify`，核对完整证明及明确的空清单覆盖。该记录用于保持需求移动后的历史来源，线上历史汇总仍需可信 MR 关联和 Insight 去重证据。 [需求清单验收回执](mongodb-execution-issue-roster-verification-receipt.json)

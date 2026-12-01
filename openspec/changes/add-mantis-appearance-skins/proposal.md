## Why

Mantis Hub 与执行平台共用 MUI。用户需要在同一入口切换深浅外观和预设皮肤，默认使用绿色品牌主题。

## What Changes

- 提供浅色、深色和跟随系统，以及可立即预览的预设皮肤。
- 分别记住所选浅色和深色皮肤，支持恢复默认。相同来源的管理页面共享浏览器偏好。
- 共用皮肤注册表，定义背景、面板、正文、强调色和边框。品牌标识使用固定的 Mantis 绿色。

## Capabilities

### New Capabilities

- `appearance-skins` 用户外观、预设皮肤和偏好持久化。

## Impact

覆盖 Hub 和 MUI 执行平台，也适用于打包 Hub Web 的 Tauri。偏好保存在当前浏览器或 WebView。旧版平台与工作台显示 Mantis 品牌，完整 MUI 迁移仍按原计划推进。

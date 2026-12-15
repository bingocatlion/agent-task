import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, expect, test, vi } from "vitest";
import { CLIInstallAction, cliInstallHint } from "../src/cli-install.jsx";

const sdkOperation = vi.hoisted(() => vi.fn());
vi.mock("../../mantis/web/src/execution/generated/mantis_execution.js", () => ({
  default: async () => {},
  fetchExecutionOperation: sdkOperation,
}));

function isStart(encoded) {
  return JSON.parse(encoded).call.action === "startCliInstall";
}

afterEach(() => {
  sessionStorage.clear();
  sdkOperation.mockReset();
  vi.restoreAllMocks();
});

function jsonResponse(body, status = 200) {
  return { ok: status < 400, status, json: async () => body };
}

test("offers install only for a missing CLI failure", () => {
  expect(cliInstallHint("请先在个人配置中配置自己的 CodeBuddy API Key")).toBeNull();
  expect(
    cliInstallHint(
      "Claude Code（claude-code）没有安装在当前服务器上。安装后即可在对话里使用。",
    ),
  ).toEqual({ label: "Claude Code", engine: "claude-code" });
});

test("acknowledges the click, follows the install and asks to send again", async () => {
  let acknowledge;
  const submission = new Promise((resolve) => { acknowledge = resolve; });
  let started = false;
  sdkOperation.mockImplementation(async (_base, encoded) => {
    if (isStart(encoded)) {
      started = true;
      return submission;
    }
    return jsonResponse({ engine: "opencode", status: started ? "installed" : "missing" });
  });
  const done = vi.fn();
  render(
    <CLIInstallAction
      text="OpenCode（opencode）没有安装在当前服务器上。安装后即可在对话里使用。"
      onResult={done}
    />,
  );
  const install = await screen.findByRole("button", { name: "安装 OpenCode" });
  await userEvent.click(install);
  expect(screen.getByText("正在提交安装…")).toBeInTheDocument();
  const start = sdkOperation.mock.calls.find(([, encoded]) => isStart(encoded));
  expect(JSON.parse(start[1])).toEqual({
    operation: "assistant", call: { action: "startCliInstall", engine: "opencode", preferAsync: true },
  });
  expect(start[2]).toBeInstanceOf(AbortSignal);
  acknowledge(jsonResponse({
    engine: "opencode", status: "installing", phase: "installing",
    startedAt: new Date(Date.now() - 8000).toISOString(),
  }, 202));
  expect(await screen.findByText("正在下载和安装 OpenCode…")).toBeInTheDocument();
  expect(screen.getByText(/已用时/)).toBeInTheDocument();
  expect(screen.getByRole("progressbar")).not.toHaveAttribute("aria-valuenow");
  expect(screen.queryByRole("button", { name: "安装 OpenCode" })).toBeNull();
  expect(screen.getByText("安装在服务器上继续，关闭页面也不会中断。")).toBeInTheDocument();
  await waitFor(() => expect(done).toHaveBeenCalledWith("OpenCode 已安装，请重新发送。", "opencode"),
    { timeout: 2500 });
  expect(sdkOperation.mock.calls.filter(([, encoded]) => isStart(encoded))).toHaveLength(1);
});

test("restores a measured download from the server and follows the change to verification", async () => {
  let checks = 0;
  sdkOperation.mockImplementation(async () => jsonResponse(++checks === 1
    ? { engine: "cursor", status: "installing", phase: "downloading", downloadedBytes: 512, totalBytes: 1024 }
    : { engine: "cursor", status: "installing", phase: "verifying" }));
  render(<CLIInstallAction executor={{ engine: "cursor", label: "Cursor CLI" }} />);

  const bar = await screen.findByRole("progressbar", { name: "安装脚本下载进度" });
  expect(bar).toHaveAttribute("aria-valuenow", "512");
  expect(bar).toHaveAttribute("aria-valuemax", "1024");
  expect(screen.getByText("512 B / 1 KB")).toBeInTheDocument();
  expect(screen.queryByRole("button")).toBeNull();
  await screen.findByText("正在验证 Cursor CLI…", {}, { timeout: 2500 });
  expect(screen.getByRole("progressbar")).not.toHaveAttribute("aria-valuenow");
  expect(sdkOperation.mock.calls.every(([, encoded]) => !isStart(encoded))).toBe(true);
});

test("shows that the server is being checked before offering an install", () => {
  sdkOperation.mockImplementation(() => new Promise(() => {}));
  render(
    <CLIInstallAction text="Pi（pi）没有安装在当前服务器上。安装后即可在对话里使用。" />,
  );
  expect(screen.getByText("正在检查安装状态…")).toBeInTheDocument();
  expect(screen.queryByRole("button")).toBeNull();
});

test("recovers the server result when the install request times out", async () => {
  let started = false;
  const done = vi.fn();
  sdkOperation.mockImplementation(async (_base, encoded) => {
    if (isStart(encoded)) {
      started = true;
      return jsonResponse(null, 504);
    }
    return jsonResponse({ engine: "cursor", status: started ? "installed" : "missing" });
  });
  render(
    <CLIInstallAction
      text="Cursor CLI（cursor）没有安装在当前服务器上。安装后即可在对话里使用。"
      onResult={done}
    />,
  );
  const install = await screen.findByRole("button", { name: "安装 Cursor CLI" });
  await waitFor(() => expect(install).toBeEnabled());
  await userEvent.click(install);
  await waitFor(() => expect(done).toHaveBeenCalledWith("Cursor CLI 已安装，请重新发送。", "cursor"));
  expect(screen.queryByText(/504/)).toBeNull();
});

test("a reload confirms a remembered install with the server", () => {
  sessionStorage.setItem("loopforge.cli-install.opencode", "installing");
  sdkOperation.mockImplementation(() => new Promise(() => {}));
  render(
    <CLIInstallAction text="OpenCode（opencode）没有安装在当前服务器上。安装后即可在对话里使用。" />,
  );
  expect(screen.getByText("正在确认安装状态…")).toBeInTheDocument();
  expect(screen.queryByRole("button")).toBeNull();
});

test("a finished install replaces the generation failure", async () => {
  const done = vi.fn();
  sdkOperation.mockResolvedValue(jsonResponse({ engine: "opencode", status: "installed" }));
  render(
    <CLIInstallAction
      text="OpenCode（opencode）没有安装在当前服务器上。安装后即可在对话里使用。"
      onResult={done}
    />,
  );
  await waitFor(() => expect(done).toHaveBeenCalledWith("OpenCode 已安装，请重新发送。", "opencode"));
});

test("shows the failed stage and lets the user retry", async () => {
  let attempts = 0;
  const error = "安装失败：registry unreachable";
  const done = vi.fn();
  sdkOperation.mockImplementation(async (_base, encoded) => {
    if (isStart(encoded)) {
      attempts += 1;
      return attempts === 1
        ? jsonResponse({ engine: "pi", status: "installing", phase: "installing" }, 202)
        : jsonResponse({ engine: "pi", status: "installed" });
    }
    return jsonResponse(attempts
      ? { engine: "pi", status: "failed", phase: "installing", error }
      : { engine: "pi", status: "missing" });
  });
  render(
    <CLIInstallAction text="Pi（pi）没有安装在当前服务器上。安装后即可在对话里使用。" onResult={done} />,
  );
  const install = await screen.findByRole("button", { name: "安装 Pi" });
  await waitFor(() => expect(install).toBeEnabled());
  await userEvent.click(install);
  expect(await screen.findByText(error, {}, { timeout: 2500 })).toBeInTheDocument();
  expect(screen.getByText("下载与安装失败")).toBeInTheDocument();
  await userEvent.click(screen.getByRole("button", { name: "重试安装" }));
  await waitFor(() => expect(done).toHaveBeenCalledWith("Pi 已安装，请重新发送。", "pi"));
  expect(attempts).toBe(2);
});

test("a failed status request offers another check before it offers installation", async () => {
  sdkOperation.mockRejectedValueOnce(new Error("offline"))
    .mockResolvedValue(jsonResponse({ engine: "pi", status: "missing" }));
  render(<CLIInstallAction executor={{ engine: "pi", label: "Pi" }} />);
  await userEvent.click(await screen.findByRole("button", { name: "重新检查" }));
  expect(await screen.findByRole("button", { name: "安装 Pi" })).toBeEnabled();
  expect(sdkOperation.mock.calls.every(([, encoded]) => !isStart(encoded))).toBe(true);
});

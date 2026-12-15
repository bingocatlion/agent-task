import React from "react";
import { act, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";

import { Attachment } from "../src/RichContent.jsx";
import { imageRetryDelay } from "../src/image-load.js";
import { fetchAssistantAttachment } from "../src/assistant-sdk.js";

vi.mock("../src/assistant-sdk.js", async importOriginal => ({
  ...await importOriginal(),
  fetchAssistantAttachment: vi.fn(),
}));

// jsdom never decodes images, so report what a browser has on first paint: the
// image request is still in flight.
Object.defineProperty(HTMLImageElement.prototype, "complete", {
  configurable: true,
  get: () => false,
});

const image = { id: "a1", name: "shot.png", mimeType: "image/png", size: 10 };

const source = () => screen.getByAltText("shot.png").getAttribute("src");
const thumbnail = "/api/assistant/attachments/a1?sessionId=s1&view=thumbnail";
const original = "/api/assistant/attachments/a1?sessionId=s1";

async function finishPreview() {
  await act(async () => {});
}

// Retries wait on real backoff timers; fake timers keep the test independent
// of machine load (a fixed real-time timeout made it fail on busy CI hosts).
const waitRetry = (attempt) =>
  act(async () => vi.advanceTimersByTimeAsync(imageRetryDelay(attempt)));

describe("message image attachments", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    fetchAssistantAttachment.mockReset();
    fetchAssistantAttachment.mockImplementation(async () => ({
      ok: true,
      blob: async () => new Blob(["image"]),
    }));
  });
  afterEach(() => vi.useRealTimers());

  test("falls back to the saved thumbnail if the browser-local screenshot cannot be decoded", async () => {
    render(<Attachment attachment={image} sessionId="s1" localPreviewURL="blob:local-shot" />);
    expect(source()).toBe("blob:local-shot");
    fireEvent.error(screen.getByAltText("shot.png"));
    await finishPreview();
    expect(fetchAssistantAttachment).toHaveBeenLastCalledWith(thumbnail, expect.any(AbortSignal));
    expect(source()).toBe("blob:test");
    fireEvent.load(screen.getByAltText("shot.png"));
    fireEvent.click(screen.getByAltText("shot.png"));
    await finishPreview();
    expect(fetchAssistantAttachment).toHaveBeenLastCalledWith(original, expect.any(AbortSignal));
    expect(screen.getByRole("dialog").querySelector("img")).toHaveAttribute("src", "blob:test");
  });

  test("retries a failed first fetch before showing the failure", async () => {
    const onOpen = vi.fn();
    render(<Attachment attachment={image} sessionId="s1" onOpen={onOpen} />);
    await finishPreview();
    expect(fetchAssistantAttachment).toHaveBeenLastCalledWith(thumbnail, expect.any(AbortSignal));
    expect(source()).toBe("blob:test");

    fireEvent.error(screen.getByAltText("shot.png"));
    expect(screen.queryByText("图片加载失败")).toBeNull();
    act(() => vi.advanceTimersByTime(imageRetryDelay(0) - 1));
    expect(fetchAssistantAttachment).toHaveBeenCalledTimes(1);
    await waitRetry(0);
    expect(fetchAssistantAttachment).toHaveBeenLastCalledWith(thumbnail + "&_retry=1", expect.any(AbortSignal));

    fireEvent.error(screen.getByAltText("shot.png"));
    expect(screen.queryByText("图片加载失败")).toBeNull();
    await waitRetry(1);
    expect(fetchAssistantAttachment).toHaveBeenLastCalledWith(thumbnail + "&_retry=2", expect.any(AbortSignal));

    fireEvent.error(screen.getByAltText("shot.png"));
    expect(screen.getByText("图片加载失败")).toBeInTheDocument();
    // A broken image has nothing to zoom; open it in the artifact panel instead.
    fireEvent.click(screen.getByAltText("shot.png"));
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(onOpen).toHaveBeenCalledWith(expect.objectContaining({ id: "a1", kind: "attachment" }));
  });

  test("a late load clears the failure instead of waiting for a refresh", async () => {
    render(<Attachment attachment={image} sessionId="s1" onOpen={vi.fn()} />);
    await finishPreview();
    fireEvent.error(screen.getByAltText("shot.png"));
    await waitRetry(0);
    expect(fetchAssistantAttachment).toHaveBeenLastCalledWith(thumbnail + "&_retry=1", expect.any(AbortSignal));
    fireEvent.load(screen.getByAltText("shot.png"));
    expect(screen.queryByText("图片加载失败")).toBeNull();
  });

  test("renders no filename caption bar under the image", async () => {
    const onOpen = vi.fn();
    const { container } = render(
      <Attachment attachment={image} sessionId="s1" onOpen={onOpen} />,
    );
    expect(container.querySelector(".image-caption")).toBeNull();
    // The file name moves to the hover title.
    expect(container.querySelector(".message-image").getAttribute("title")).toBe(
      "shot.png\n单击查看大图",
    );
    // A single click opens the image viewer instead of the artifact panel.
    await finishPreview();
    expect(screen.getByAltText("shot.png")).toBeInTheDocument();
    fireEvent.click(screen.getByAltText("shot.png"));
    expect(
      screen.getByRole("dialog", { name: "查看大图 shot.png" }),
    ).toBeInTheDocument();
    await finishPreview();
    expect(fetchAssistantAttachment).toHaveBeenLastCalledWith(original, expect.any(AbortSignal));
    expect(screen.getByRole("dialog").querySelector("img")).toHaveAttribute("src", "blob:test");
    expect(onOpen).not.toHaveBeenCalled();
  });
});

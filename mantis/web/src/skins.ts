// SPDX-License-Identifier: GPL-3.0-only
export type ColorMode = "light" | "dark";
export type Appearance = ColorMode | "system";

export interface SkinPalette {
  accent: string;
  onAccent: string;
  canvas: string;
  surface: string;
  ink: string;
  muted: string;
  line: string;
}

interface Skin {
  label: { zh: string; en: string };
  light: SkinPalette;
  dark: SkinPalette;
}

export const defaultSkin = "green";
export const skinKey = "mantis.skins.v1";
export const skins = {
  green: {
    label: { zh: "Mantis 绿", en: "Mantis Green" },
    light: { accent: "#08774a", onAccent: "#ffffff", canvas: "#f2f7f4", surface: "#ffffff", ink: "#16261e", muted: "#4b6357", line: "#d5e3db" },
    dark: { accent: "#55e3a0", onAccent: "#092d1f", canvas: "#101b16", surface: "#182720", ink: "#eaf5ee", muted: "#b1c6b9", line: "#33493d" },
  },
  ocean: {
    label: { zh: "海蓝", en: "Ocean" },
    light: { accent: "#185c9d", onAccent: "#ffffff", canvas: "#f0f5fb", surface: "#ffffff", ink: "#172b40", muted: "#4b6279", line: "#d1deec" },
    dark: { accent: "#91c9fb", onAccent: "#112d4b", canvas: "#111e2d", surface: "#1a2b3e", ink: "#e9f3ff", muted: "#b2c7df", line: "#334b65" },
  },
  plum: {
    label: { zh: "暮紫", en: "Plum" },
    light: { accent: "#6c4798", onAccent: "#ffffff", canvas: "#f7f2fb", surface: "#ffffff", ink: "#30223e", muted: "#655471", line: "#e1d6e9" },
    dark: { accent: "#d6adfc", onAccent: "#321b4a", canvas: "#21182a", surface: "#2b2036", ink: "#f5ebff", muted: "#cab8d8", line: "#50405e" },
  },
  graphite: {
    label: { zh: "石墨", en: "Graphite" },
    light: { accent: "#434f5c", onAccent: "#ffffff", canvas: "#f3f5f6", surface: "#ffffff", ink: "#232b32", muted: "#535e68", line: "#d8dee3" },
    dark: { accent: "#c6d2df", onAccent: "#26313a", canvas: "#161a1e", surface: "#20262c", ink: "#edf1f5", muted: "#bcc7d1", line: "#3b454f" },
  },
} satisfies Record<string, Skin>;

export type SkinId = keyof typeof skins;
export type SkinPreference = Record<ColorMode, SkinId>;
export const skinIds = Object.keys(skins) as SkinId[];
export const defaultSkins: SkinPreference = { light: defaultSkin, dark: defaultSkin };

function knownSkin(value: unknown): SkinId {
  return typeof value === "string" && Object.hasOwn(skins, value) ? value as SkinId : defaultSkin;
}

export function parseSkins(raw: string | null): SkinPreference {
  if (raw === null) return defaultSkins;
  try {
    const value = JSON.parse(raw);
    return { light: knownSkin(value?.light), dark: knownSkin(value?.dark) };
  } catch {
    return defaultSkins;
  }
}

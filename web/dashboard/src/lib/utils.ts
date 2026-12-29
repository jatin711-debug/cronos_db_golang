import { clsx, type ClassValue } from "clsx";

// cn joins conditional class names. It does not resolve conflicts between
// Tailwind utilities: a className given to a component adds to the
// component's own classes and must not contradict them.
export function cn(...inputs: ClassValue[]): string {
  return clsx(inputs);
}

export function formatBytes(bytes: number): string {
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let value = bytes;
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit++;
  }
  return `${unit === 0 ? value : value.toFixed(1)} ${units[unit]}`;
}

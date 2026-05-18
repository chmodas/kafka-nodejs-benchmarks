import { execSync } from "node:child_process";
import { createConnection } from "node:net";

const BOOTSTRAP = process.env.BENCH_BOOTSTRAP ?? "localhost:9092";

export function bootstrapAddr(): string {
  return BOOTSTRAP;
}

// Synchronous probe (runs at module load so vitest's describe.each can
// statically decide whether to skip). Uses a short-lived `nc -z` probe; if
// `nc` isn't available we fall back to "assume unreachable" rather than block
// the test file.
export function brokerReachableSync(): boolean {
  const [host, portStr] = BOOTSTRAP.split(":");
  if (!host || !portStr) return false;
  try {
    execSync(`nc -z -w 1 ${host} ${portStr}`, { stdio: "ignore", timeout: 2000 });
    return true;
  } catch {
    return false;
  }
}

export async function brokerReachable(timeoutMs = 1000): Promise<boolean> {
  const [host, portStr] = BOOTSTRAP.split(":");
  const port = Number(portStr);
  if (!host || Number.isNaN(port)) return false;
  return await new Promise<boolean>((resolve) => {
    const socket = createConnection({ host, port });
    const timer = setTimeout(() => {
      socket.destroy();
      resolve(false);
    }, timeoutMs);
    socket.once("connect", () => {
      clearTimeout(timer);
      socket.destroy();
      resolve(true);
    });
    socket.once("error", () => {
      clearTimeout(timer);
      resolve(false);
    });
  });
}

/** File locks between processes. The kernel ends them with their process, so a crash leaves no stale lock. */
import { createRequire } from "node:module";
import type * as BunFfi from "bun:ffi";

const LOCK_EX_NB = 2 | 4;
const EINTR = 4;
const EWOULDBLOCK = 11;

type TryFlock = (fd: number) => boolean | null;

function load(): TryFlock {
  try {
    const { dlopen, FFIType, read }: typeof BunFfi = createRequire(import.meta.url)("bun:ffi");
    const { flock, __errno_location } = dlopen("libc.so.6", {
      flock: { args: [FFIType.i32, FFIType.i32], returns: FFIType.i32 },
      __errno_location: { args: [], returns: FFIType.ptr },
    }).symbols;
    return (fd) => {
      if (flock(fd, LOCK_EX_NB) === 0) return true;
      const errno = read.i32(__errno_location()!, 0);
      return errno === EWOULDBLOCK || errno === EINTR ? false : null;
    };
  } catch {
    return () => null;
  }
}

let loaded: TryFlock | undefined;

/**
 * Takes an exclusive flock(2) on an open file; closing it ends the lock. False
 * when another open file holds it. Null when there is no such lock: the file
 * system does not support it, the system is not Linux, or this is Node (pi),
 * which has no `bun:ffi`.
 */
export function tryFlock(fd: number): boolean | null {
  loaded ??= load();
  return loaded(fd);
}

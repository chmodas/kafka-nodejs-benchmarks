// Deterministic message generation with embedded send-timestamp.
//
// Layout of every produced value:
//
//     bytes 0..7   : hrtime send-timestamp, big-endian uint64 (nanoseconds)
//     bytes 8..11  : sequence number, big-endian uint32
//     bytes 12..   : deterministic filler derived from seed + seq
//
// The producer overwrites bytes 0..7 immediately before calling the client's
// produce method, so the timestamp reflects entry into the client (not the
// generator). Consumers parse both fields to compute end-to-end latency and
// to verify ordering / loss.
//
// Filler is generated via SHA-256(seed || seq) repeated to length. This is
// deterministic per (seed, seq) but not byte-identical to Python's
// Random.randbytes – both produce uniform-random bytes with equivalent
// compressibility (~1:1 ratio for lz4/zstd/snappy/gzip), which is what the
// suite needs.

import { createHash } from "node:crypto";

export const HEADER_SIZE = 12;

export interface Message {
  readonly key: Buffer;
  readonly value: Buffer;
  readonly seq: number;
}

function filler(seed: number, seq: number, length: number): Buffer {
  if (length <= 0) return Buffer.alloc(0);
  const out = Buffer.alloc(length);
  const seedBuf = Buffer.alloc(8);
  seedBuf.writeUInt32BE((seed >>> 16) & 0xffff, 0);
  seedBuf.writeUInt32BE(seed >>> 0, 4);
  const seqBuf = Buffer.alloc(4);
  seqBuf.writeUInt32BE(seq >>> 0, 0);
  let written = 0;
  let counter = 0;
  while (written < length) {
    const h = createHash("sha256");
    h.update(seedBuf);
    h.update(seqBuf);
    const counterBuf = Buffer.alloc(4);
    counterBuf.writeUInt32BE(counter, 0);
    h.update(counterBuf);
    const digest = h.digest();
    const take = Math.min(digest.length, length - written);
    digest.copy(out, written, 0, take);
    written += take;
    counter++;
  }
  return out;
}

export function makeMessage(seed: number, seq: number, sizeBytes: number): Message {
  if (sizeBytes < HEADER_SIZE) {
    throw new Error(`sizeBytes must be >= ${HEADER_SIZE}, got ${sizeBytes}`);
  }
  const value = Buffer.alloc(sizeBytes);
  // Bytes 0..7 are zero placeholder until stamp() is called.
  value.writeUInt32BE(seq >>> 0, 8);
  filler(seed, seq, sizeBytes - HEADER_SIZE).copy(value, HEADER_SIZE);
  const key = Buffer.alloc(4);
  key.writeUInt32BE(seq >>> 0, 0);
  return { key, value, seq };
}

export function stamp(value: Buffer, tsNs: bigint): void {
  value.writeBigUInt64BE(tsNs, 0);
}

export interface ParseResult {
  readonly sendTsNs: bigint;
  readonly seq: number;
}

export function parse(value: Buffer): ParseResult {
  return {
    sendTsNs: value.readBigUInt64BE(0),
    seq: value.readUInt32BE(8),
  };
}

export function* generator(
  seed: number,
  sizeBytes: number,
  count?: number,
): Generator<Message, void, unknown> {
  let seq = 0;
  while (count === undefined || seq < count) {
    yield makeMessage(seed, seq, sizeBytes);
    seq++;
  }
}

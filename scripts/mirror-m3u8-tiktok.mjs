#!/usr/bin/env node
/**
 * Mirror all Direct-CDN (.m3u8) AND Cloud-Offloaded fMP4 (.fmp4.json) episodes into your own
 * TikTok Ads CDN (ibyteimg.com) with 12-way parallel download+upload and shard support for GitHub Actions.
 */
import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

const TIKTOK_UPLOAD_URL = "https://ads.tiktok.com/instant_page/api/v1/file/upload/";
const GIF_1X1_HEADER = Buffer.from(
  "47494638396101000100800000ffffff00000021f90401000000002c00000000010001000002024401003b",
  "hex"
);

function parseArgs() {
  const args = { dir: "data/playlists", outDir: "", shard: 0, totalShards: 1, concurrency: 12 };
  for (const a of process.argv.slice(2)) {
    if (a.startsWith("--dir=")) args.dir = a.slice(6);
    else if (a.startsWith("--out=")) args.outDir = a.slice(6);
    else if (a.startsWith("--shard=")) args.shard = Number(a.slice(8)) || 0;
    else if (a.startsWith("--total-shards=")) args.totalShards = Math.max(1, Number(a.slice(15)) || 1);
    else if (a.startsWith("--concurrency=")) args.concurrency = Math.max(1, Math.min(20, Number(a.slice(14)) || 12));
  }
  return args;
}

function scoreMpegTs(u8) {
  const lim = Math.min(u8.length - 377, 4096);
  for (let i = 0; i < lim; i++) {
    if (u8[i] === 0x47 && u8[i + 188] === 0x47 && u8[i + 376] === 0x47) {
      const n = Math.min(64, Math.floor((u8.length - i) / 188));
      let ok = 0;
      for (let p = 0; p < n; p++) if (u8[i + p * 188] === 0x47) ok++;
      return { off: i, score: ok, n };
    }
  }
  return { off: 0, score: 0, n: 0 };
}

function unswapStreamfree(raw, key) {
  const rs = scoreMpegTs(raw);
  if (rs.n >= 8 && rs.score >= rs.n - 1) return raw.subarray(rs.off);
  const isPng = raw.length >= 71 && raw[0] === 0x89 && raw[1] === 0x50 && raw[2] === 0x4e && raw[3] === 0x47;
  if (!isPng) return raw;
  const marker = raw[70];
  const body = Buffer.from(raw.subarray(marker === 0xbb || marker === 0xaa ? 71 : 70));
  if (marker !== 0xbb || !key || key.length === 0 || body.length < 2) return body;
  const n = body.length;
  const count = Math.min(n, Math.max(n >> 3, 4 * key.length));
  const pairsA = new Int32Array(count);
  const pairsB = new Int32Array(count);
  let a = 0, b = n - 1;
  for (let i = 0; i < count; i++) {
    a = (a + key[i % key.length] + i) % n;
    b = (b + key[(i + 1) % key.length] + i + 1) % n;
    if (a === b) b = (b + 1) % n;
    pairsA[i] = a;
    pairsB[i] = b;
  }
  for (let i = count - 1; i >= 0; i--) {
    const x = pairsA[i], y = pairsB[i];
    const tmp = body[x]; body[x] = body[y]; body[y] = tmp;
  }
  const afterTs = scoreMpegTs(body);
  if (afterTs.n >= 8 && afterTs.score >= afterTs.n - 1 && afterTs.off > 0) return body.subarray(afterTs.off);
  return body;
}

async function withRetry(fn, retries = 4) {
  let lastErr;
  for (let att = 1; att <= retries; att++) {
    try {
      return await fn();
    } catch (err) {
      lastErr = err;
      if (att < retries) await new Promise((r) => setTimeout(r, 500 * att));
    }
  }
  throw lastErr;
}

function runFfmpeg(args) {
  return new Promise((resolve, reject) => {
    const proc = spawn("ffmpeg", args, { stdio: ["ignore", "pipe", "pipe"] });
    let stderr = "";
    proc.stderr.on("data", (d) => {
      stderr += d.toString();
      if (stderr.length > 3000) stderr = stderr.slice(-3000);
    });
    proc.on("error", reject);
    proc.on("close", (code) => {
      if (code === 0) resolve();
      else reject(new Error(`ffmpeg exited ${code}: ${stderr.slice(-400)}`));
    });
  });
}

async function uploadGifToTikTok(tsBuf, segName, headers) {
  return withRetry(async () => {
    const gifBuf = Buffer.concat([GIF_1X1_HEADER, tsBuf]);
    const form = new FormData();
    form.append("name", segName);
    form.append("file", new Blob([gifBuf], { type: "image/gif" }), segName);
    const up = await fetch(TIKTOK_UPLOAD_URL, {
      method: "POST",
      headers,
      body: form,
      signal: AbortSignal.timeout(120_000),
    });
    const text = (await up.text()).trim();
    if (!up.ok) throw new Error(`Upload HTTP ${up.status}: ${text.slice(0, 140)}`);
    const json = JSON.parse(text);
    if (json.code !== 0 || !json.data?.src) {
      throw new Error(`TikTok code ${json.code}: ${json.data?.err_msg || json.message || text.slice(0, 140)}`);
    }
    return json.data.src;
  }, 4);
}

async function mirrorFmp4Manifest(manifestPath, outDir, concurrency, headers) {
  const manifest = JSON.parse(fs.readFileSync(manifestPath, "utf8"));
  const { jobId, initB64, swapKeyHex, items } = manifest;
  const swapKey = swapKeyHex ? Buffer.from(swapKeyHex, "hex") : null;
  const workDir = fs.mkdtempSync(path.join(os.tmpdir(), `fmp4_${jobId}_`));

  try {
    if (initB64) {
      fs.writeFileSync(path.join(workDir, "init.mp4"), Buffer.from(initB64, "base64"));
    }

    // 1. Download & unswap all segments in parallel
    let cursor = 0;
    const dlWorker = async () => {
      while (cursor < items.length) {
        const idx = cursor++;
        const raw = await withRetry(async () => {
          const r = await fetch(items[idx].url, { signal: AbortSignal.timeout(90_000) });
          if (!r.ok) throw new Error(`DL HTTP ${r.status}`);
          return Buffer.from(await r.arrayBuffer());
        }, 4);
        const clean = unswapStreamfree(raw, swapKey);
        fs.writeFileSync(path.join(workDir, `seg_${String(idx).padStart(4, "0")}.m4s`), clean);
      }
    };
    await Promise.all(Array.from({ length: Math.min(concurrency, items.length) }, () => dlWorker()));

    // 2. Remux fMP4 to clean MPEG-TS with 0.0ms PTS gaps:
    // Prefer single binary-concatenated full.mp4 (init.mp4 + seg_*.m4s) so ffmpeg's mov demuxer
    // reads continuous timestamps without HLS per-segment boundary PTS jumps; fallback to raw.m3u8.
    const tsDir = path.join(workDir, "ts");
    fs.mkdirSync(tsDir, { recursive: true });
    const tsM3u8 = path.join(tsDir, "index.m3u8");
    let remuxed = false;

    if (initB64) {
      const fullMp4 = path.join(workDir, "full.mp4");
      const fd = fs.openSync(fullMp4, "w");
      try {
        fs.writeSync(fd, fs.readFileSync(path.join(workDir, "init.mp4")));
        for (let i = 0; i < items.length; i++) {
          const segPath = path.join(workDir, `seg_${String(i).padStart(4, "0")}.m4s`);
          fs.writeSync(fd, fs.readFileSync(segPath));
        }
      } finally {
        fs.closeSync(fd);
      }
      try {
        await runFfmpeg([
          "-y",
          "-i",
          fullMp4,
          "-c",
          "copy",
          "-f",
          "hls",
          "-hls_time",
          "3",
          "-hls_list_size",
          "0",
          "-hls_playlist_type",
          "vod",
          "-hls_segment_filename",
          path.join(tsDir, "out_%04d.ts"),
          tsM3u8,
        ]);
        remuxed = fs.existsSync(tsM3u8) && fs.readdirSync(tsDir).some((f) => f.endsWith(".ts"));
      } catch {
        remuxed = false;
      }
      try { fs.unlinkSync(fullMp4); } catch {}
    }

    if (!remuxed) {
      for (const f of fs.readdirSync(tsDir)) {
        try { fs.unlinkSync(path.join(tsDir, f)); } catch {}
      }
      const maxDur = Math.ceil(Math.max(...items.map((x) => x.dur || 4), 4));
      const rawLines = [
        "#EXTM3U",
        "#EXT-X-VERSION:7",
        `#EXT-X-TARGETDURATION:${maxDur}`,
        "#EXT-X-MEDIA-SEQUENCE:0",
        "#EXT-X-PLAYLIST-TYPE:VOD",
      ];
      if (initB64) rawLines.push('#EXT-X-MAP:URI="init.mp4"');
      for (let i = 0; i < items.length; i++) {
        rawLines.push(`#EXTINF:${(items[i].dur || 4).toFixed(3)},`);
        rawLines.push(`seg_${String(i).padStart(4, "0")}.m4s`);
      }
      rawLines.push("#EXT-X-ENDLIST");
      const rawM3u8 = path.join(workDir, "raw.m3u8");
      fs.writeFileSync(rawM3u8, rawLines.join("\n"), "utf8");

      await runFfmpeg([
        "-y",
        "-fflags",
        "+genpts",
        "-allowed_extensions",
        "ALL",
        "-i",
        rawM3u8,
        "-c",
        "copy",
        "-avoid_negative_ts",
        "make_zero",
        "-f",
        "hls",
        "-hls_time",
        "3",
        "-hls_flags",
        "independent_segments",
        "-hls_list_size",
        "0",
        "-hls_playlist_type",
        "vod",
        "-hls_segment_filename",
        path.join(tsDir, "out_%04d.ts"),
        tsM3u8,
      ]);
    }

    // 3. Upload all .ts segments as GIF+TS to TikTok Ads CDN in parallel
    const tsFiles = fs.readdirSync(tsDir).filter((f) => f.endsWith(".ts")).sort();
    const urlMap = new Map();
    let upCur = 0;
    const upWorker = async () => {
      while (upCur < tsFiles.length) {
        const f = tsFiles[upCur++];
        const buf = fs.readFileSync(path.join(tsDir, f));
        const url = await uploadGifToTikTok(buf, f.replace(/\.ts$/i, ".gif"), headers);
        urlMap.set(f, url);
      }
    };
    await Promise.all(Array.from({ length: Math.min(concurrency, tsFiles.length) }, () => upWorker()));

    const finalLines = fs
      .readFileSync(tsM3u8, "utf8")
      .split(/\r?\n/)
      .map((l) => urlMap.get(l.trim()) || l);
    fs.writeFileSync(path.join(outDir, `${jobId}.m3u8`), finalLines.join("\n"), "utf8");
    return tsFiles.length;
  } finally {
    try {
      fs.rmSync(workDir, { recursive: true, force: true });
    } catch {}
  }
}

async function mirrorTsWithRechunkFallback(inPath, outPath, concurrency, headers) {
  const rawText = fs.readFileSync(inPath, "utf8");
  const lines = rawText.split(/\r?\n/);
  const targets = [];
  for (let i = 0; i < lines.length; i++) {
    const t = lines[i].trim();
    if (/^https?:\/\/[^\s]*tiktokcdn\.com/i.test(t)) targets.push({ lineIdx: i, url: t });
  }

  const MAX_DIRECT_UPLOAD_BYTES = 20 * 1024 * 1024; // 20 MB safe ceiling for ads.tiktok.com gateway
  let needsRechunk = false;

  // Try fast direct mirror first; abort early & switch to 3s ffmpeg rechunk if any segment > 20MB or 502/413
  let cursor = 0;
  const worker = async () => {
    while (cursor < targets.length && !needsRechunk) {
      const idx = cursor++;
      const raw = await withRetry(async () => {
        const r = await fetch(targets[idx].url, { signal: AbortSignal.timeout(90_000) });
        if (!r.ok) throw new Error(`DL HTTP ${r.status}`);
        return Buffer.from(await r.arrayBuffer());
      }, 4);
      const cleanTs = unswapStreamfree(raw, null);
      if (cleanTs.length > MAX_DIRECT_UPLOAD_BYTES) {
        needsRechunk = true;
        return;
      }
      try {
        lines[targets[idx].lineIdx] = await uploadGifToTikTok(
          cleanTs,
          `s_${String(idx).padStart(4, "0")}.gif`,
          headers
        );
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        if (/HTTP (502|413|504)/i.test(msg)) {
          needsRechunk = true;
          return;
        }
        throw err;
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(concurrency, targets.length) }, () => worker()));

  if (!needsRechunk) {
    fs.writeFileSync(outPath, lines.join("\n"), "utf8");
    return targets.length;
  }

  // Fallback: download all TS segments -> ffmpeg -c copy -hls_time 3 (~6-10MB chunks) -> upload all
  const workDir = fs.mkdtempSync(path.join(os.tmpdir(), "ts_rechunk_"));
  try {
    let dlCur = 0;
    const dlWorker = async () => {
      while (dlCur < targets.length) {
        const idx = dlCur++;
        const raw = await withRetry(async () => {
          const r = await fetch(targets[idx].url, { signal: AbortSignal.timeout(90_000) });
          if (!r.ok) throw new Error(`DL HTTP ${r.status}`);
          return Buffer.from(await r.arrayBuffer());
        }, 4);
        const cleanTs = unswapStreamfree(raw, null);
        fs.writeFileSync(path.join(workDir, `in_${String(idx).padStart(4, "0")}.ts`), cleanTs);
      }
    };
    await Promise.all(Array.from({ length: Math.min(concurrency, targets.length) }, () => dlWorker()));

    // Binary-concatenate raw MPEG-TS stream (NEVER use ffmpeg -f concat on MPEG-TS,
    // which injects +70..160ms PTS holes at every segment boundary!)
    const fullTs = path.join(workDir, "full.ts");
    const fd = fs.openSync(fullTs, "w");
    try {
      for (let i = 0; i < targets.length; i++) {
        const segPath = path.join(workDir, `in_${String(i).padStart(4, "0")}.ts`);
        fs.writeSync(fd, fs.readFileSync(segPath));
        try { fs.unlinkSync(segPath); } catch {}
      }
    } finally {
      fs.closeSync(fd);
    }

    const tsDir = path.join(workDir, "ts");
    fs.mkdirSync(tsDir, { recursive: true });
    const tsM3u8 = path.join(tsDir, "index.m3u8");
    await runFfmpeg([
      "-y",
      "-i",
      fullTs,
      "-c",
      "copy",
      "-f",
      "hls",
      "-hls_time",
      "3",
      "-hls_list_size",
      "0",
      "-hls_playlist_type",
      "vod",
      "-hls_segment_filename",
      path.join(tsDir, "out_%04d.ts"),
      tsM3u8,
    ]);
    try { fs.unlinkSync(fullTs); } catch {}

    const tsFiles = fs.readdirSync(tsDir).filter((f) => f.endsWith(".ts")).sort();
    const urlMap = new Map();
    let upCur = 0;
    const upWorker = async () => {
      while (upCur < tsFiles.length) {
        const f = tsFiles[upCur++];
        const buf = fs.readFileSync(path.join(tsDir, f));
        const url = await uploadGifToTikTok(buf, f.replace(/\.ts$/i, ".gif"), headers);
        urlMap.set(f, url);
      }
    };
    await Promise.all(Array.from({ length: Math.min(concurrency, tsFiles.length) }, () => upWorker()));

    const finalLines = fs
      .readFileSync(tsM3u8, "utf8")
      .split(/\r?\n/)
      .map((l) => urlMap.get(l.trim()) || l);
    fs.writeFileSync(outPath, finalLines.join("\n"), "utf8");
    return tsFiles.length;
  } finally {
    try {
      fs.rmSync(workDir, { recursive: true, force: true });
    } catch {}
  }
}

async function main() {
  const args = parseArgs();
  const cookie = (process.env.TIKTOK_COOKIE || "").trim();
  if (!cookie) throw new Error("Missing TIKTOK_COOKIE env var");
  const csrfToken =
    (process.env.TIKTOK_CSRF || "").trim() ||
    cookie.match(/(?:^|;\s*)csrftoken=([^;]+)/)?.[1]?.trim() ||
    "";
  if (!csrfToken) throw new Error("Could not find csrftoken in TIKTOK_COOKIE");

  const headers = {
    accept: "application/json, text/plain, */*",
    origin: "https://ads.tiktok.com",
    referer: "https://ads.tiktok.com/instant_page/editor/main",
    "user-agent":
      process.env.TIKTOK_UA ||
      "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "x-csrftoken": csrfToken,
    cookie,
  };

  const outDir = args.outDir || args.dir;
  fs.mkdirSync(outDir, { recursive: true });

  const entries = fs.readdirSync(args.dir).sort();
  const fmp4Set = new Set(entries.filter((f) => f.endsWith(".fmp4.json")).map((f) => f.replace(/\.fmp4\.json$/, "")));

  const tasks = [];
  for (const f of entries) {
    if (f.endsWith(".fmp4.json")) {
      tasks.push({ type: "fmp4", file: f });
    } else if (f.endsWith(".m3u8")) {
      const base = f.replace(/\.m3u8$/, "");
      if (fmp4Set.has(base)) continue; // handled by fmp4 manifest
      const content = fs.readFileSync(path.join(args.dir, f), "utf8");
      if (/https?:\/\/[^\s]*tiktokcdn\.com/i.test(content)) {
        tasks.push({ type: "m3u8", file: f });
      }
    }
  }

  const mine = tasks.filter((_, idx) => idx % args.totalShards === args.shard);
  console.log(`[Shard ${args.shard}/${args.totalShards}] Pending: ${tasks.length} | Assigned: ${mine.length}`);

  let ok = 0, fail = 0;
  for (const task of mine) {
    const t0 = Date.now();
    try {
      if (task.type === "fmp4") {
        const cnt = await mirrorFmp4Manifest(path.join(args.dir, task.file), outDir, args.concurrency, headers);
        console.log(`  [OK fMP4] ${task.file} -> ${cnt} ts segs in ${((Date.now() - t0) / 1000).toFixed(1)}s`);
      } else {
        const cnt = await mirrorTsWithRechunkFallback(
          path.join(args.dir, task.file),
          path.join(outDir, task.file),
          args.concurrency,
          headers
        );
        console.log(`  [OK TS] ${task.file} (${cnt} segs in ${((Date.now() - t0) / 1000).toFixed(1)}s)`);
      }
      ok++;
    } catch (err) {
      fail++;
      console.error(`  [FAIL] ${task.file}: ${err instanceof Error ? err.message : String(err)}`);
    }
  }
  console.log(`[Shard ${args.shard}/${args.totalShards}] Done: OK=${ok}, FAIL=${fail}`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

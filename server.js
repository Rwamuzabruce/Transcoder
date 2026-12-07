import express from "express";
import multer from "multer";
import { spawn } from "node:child_process";
import { mkdir, rm, readdir, stat } from "node:fs/promises";
import path from "node:path";
import os from "node:os";
import crypto from "node:crypto";
import { fileURLToPath } from "node:url";
import { pipeline } from "node:stream/promises";
import { Readable, Transform } from "node:stream";
import { createWriteStream } from "node:fs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));

const {
  PORT = 3000,
  APP_PASSWORD,
  MAX_UPLOAD_MB = "300",
  TTL_HOURS = "3",
  DATA_DIR = path.join(os.tmpdir(), "hls-test-data"),
} = process.env;

// ffmpeg/ffprobe come from npm packages (no Docker needed); fall back to system installs
let FFMPEG = "ffmpeg";
let FFPROBE = "ffprobe";
try { FFMPEG = (await import("ffmpeg-static")).default || FFMPEG; } catch {}
try { FFPROBE = (await import("ffprobe-static")).default?.path || FFPROBE; } catch {}

const UPLOADS = path.join(DATA_DIR, "uploads");
const VIDEOS = path.join(DATA_DIR, "videos");
const WORK = path.join(DATA_DIR, "work");
await Promise.all([UPLOADS, VIDEOS, WORK].map((d) => mkdir(d, { recursive: true })));


// Quality ladder (height -> video bitrate in kbps)
const LADDER = [
  { h: 360, kbps: 800 },
  { h: 720, kbps: 2800 },
  { h: 1080, kbps: 5000 },
];

/* ---------------- helpers ---------------- */

function run(cmd, args, { cwd, onStdout } = {}) {
  return new Promise((resolve, reject) => {
    const p = spawn(cmd, args, { cwd, stdio: ["ignore", "pipe", "pipe"] });
    let out = "";
    let err = "";
    p.stdout.on("data", (d) => {
      out += d;
      onStdout?.(d.toString());
    });
    p.stderr.on("data", (d) => (err = (err + d).slice(-4000)));
    p.on("error", reject);
    p.on("close", (code) =>
      code === 0 ? resolve(out) : reject(new Error(`${cmd} failed (${code}): ${err.split("\n").slice(-4).join(" ").trim()}`))
    );
  });
}

async function probe(file) {
  const out = await run(FFPROBE, [
    "-v", "error", "-print_format", "json", "-show_streams", "-show_format", file,
  ]);
  const j = JSON.parse(out);
  const streams = j.streams || [];
  const video = streams.find((s) => s.codec_type === "video");
  if (!video) throw new Error("No video stream found in this file");
  return {
    height: video.height,
    hasAudio: streams.some((s) => s.codec_type === "audio"),
    duration: parseFloat(j.format?.duration) || 0,
  };
}

/* ---------------- job queue (one at a time) ---------------- */

const jobs = new Map();
const queue = [];
let busy = false;

function publicJob(j) {
  const { id, status, progress, message, qualities, playUrl, error, sourceHeight, createdAt } = j;
  return { id, status, progress, message, qualities, playUrl, error, sourceHeight, createdAt };
}

async function processJob(job) {
  const work = path.join(WORK, job.id);
  const outDir = path.join(VIDEOS, job.id);
  await mkdir(work, { recursive: true });
  try {
    let input;

    if (job.filePath) {
      input = job.filePath;
    } else {
      // 1. Download the link
      job.status = "downloading";
      job.message = "Downloading the video…";
      job.progress = 0.01;
      const maxBytes = Number(MAX_UPLOAD_MB) * 1024 * 1024;
      if (new URL(job.url).pathname.toLowerCase().endsWith(".m3u8")) {
        input = path.join(work, "input.mkv");
        await run(FFMPEG, ["-y", "-i", job.url, "-c", "copy", input]);
      } else {
        input = path.join(work, "input.bin");
        const res = await fetch(job.url, { redirect: "follow", headers: { "user-agent": "Mozilla/5.0" } });
        if (!res.ok) throw new Error(`Download failed: HTTP ${res.status}`);
        const total = Number(res.headers.get("content-length") || 0);
        if (total && total > maxBytes) throw new Error(`File is larger than ${MAX_UPLOAD_MB} MB`);
        let size = 0;
        const limiter = new Transform({
          transform(chunk, _enc, cb) {
            size += chunk.length;
            if (size > maxBytes) return cb(new Error(`File is larger than ${MAX_UPLOAD_MB} MB`));
            if (total) job.progress = 0.01 + 0.04 * (size / total);
            cb(null, chunk);
          },
        });
        await pipeline(Readable.fromWeb(res.body), limiter, createWriteStream(input));
      }
    }

    // 2. Probe and choose renditions
    const info = await probe(input);
    job.sourceHeight = info.height;
    let ladder = job.force ? LADDER : LADDER.filter((r) => r.h <= info.height);
    if (!ladder.length) ladder = [LADDER[0]];
    job.qualities = ladder.map((r) => `${r.h}p`);

    await rm(outDir, { recursive: true, force: true });
    for (const r of ladder) await mkdir(path.join(outDir, `${r.h}p`), { recursive: true });

    // 3. Transcode to HLS
    job.status = "transcoding";
    job.message = `Transcoding to ${job.qualities.join(", ")}…`;
    const n = ladder.length;
    const split = `[0:v]split=${n}${ladder.map((_, i) => `[v${i}]`).join("")}`;
    const scales = ladder.map((r, i) => `[v${i}]scale=-2:${r.h}[o${i}]`).join(";");
    const args = ["-y", "-nostats", "-progress", "pipe:1", "-i", input,
      "-filter_complex", `${split};${scales}`];

    ladder.forEach((r, i) => {
      args.push(
        "-map", `[o${i}]`,
        `-c:v:${i}`, "libx264", "-preset", "veryfast", "-pix_fmt", "yuv420p",
        `-b:v:${i}`, `${r.kbps}k`,
        `-maxrate:v:${i}`, `${Math.round(r.kbps * 1.07)}k`,
        `-bufsize:v:${i}`, `${r.kbps * 2}k`
      );
    });
    if (info.hasAudio) {
      ladder.forEach(() => args.push("-map", "0:a:0"));
      args.push("-c:a", "aac", "-b:a", "128k", "-ac", "2");
    }
    args.push(
      "-threads", "2",
      "-g", "48", "-keyint_min", "48", "-sc_threshold", "0",
      "-f", "hls", "-hls_time", "6", "-hls_playlist_type", "vod",
      "-hls_segment_filename", "%v/seg_%03d.ts",
      "-master_pl_name", "master.m3u8",
      "-var_stream_map",
      ladder.map((r, i) => (info.hasAudio ? `v:${i},a:${i},name:${r.h}p` : `v:${i},name:${r.h}p`)).join(" "),
      "%v/index.m3u8"
    );

    await run(FFMPEG, args, {
      cwd: outDir,
      onStdout: (chunk) => {
        const m = [...chunk.matchAll(/out_time_(?:us|ms)=(\d+)/g)].pop();
        if (m && info.duration) {
          const sec = parseInt(m[1], 10) / 1e6;
          job.progress = Math.min(0.97, 0.05 + 0.92 * (sec / info.duration));
        }
      },
    });

    job.playUrl = `/videos/${job.id}/master.m3u8`;
    job.progress = 1;
    job.status = "done";
    job.message = "Done";
  } catch (err) {
    console.error(err);
    job.status = "error";
    job.error = err.message;
    job.message = "Failed";
  } finally {
    await rm(work, { recursive: true, force: true });
    if (job.filePath) await rm(job.filePath, { force: true });
  }
}

async function pump() {
  if (busy) return;
  busy = true;
  while (queue.length) {
    const job = queue.shift();
    queue.forEach((j, i) => (j.message = `Waiting in queue (${i + 1} ahead)…`));
    await processJob(job);
  }
  busy = false;
}

/* ---------------- web server ---------------- */

const app = express();

const auth = (req, res, next) => {
  if (APP_PASSWORD && req.get("x-password") !== APP_PASSWORD) {
    return res.status(401).json({ error: "Wrong or missing password" });
  }
  next();
};

const upload = multer({
  storage: multer.diskStorage({
    destination: UPLOADS,
    filename: (_req, file, cb) =>
      cb(null, crypto.randomUUID() + path.extname(file.originalname).slice(0, 10)),
  }),
  limits: { fileSize: Number(MAX_UPLOAD_MB) * 1024 * 1024 },
});

app.get("/healthz", (_req, res) => res.send("ok"));

app.get("/api/config", (_req, res) =>
  res.json({ passwordRequired: !!APP_PASSWORD, maxUploadMb: Number(MAX_UPLOAD_MB) })
);

app.post("/api/jobs", auth, (req, res) => {
  upload.single("file")(req, res, (err) => {
    if (err) return res.status(400).json({ error: err.message });

    const url = (req.body?.url || "").trim();
    const force = req.body?.force === "true";
    if (!req.file && !url) return res.status(400).json({ error: "Paste a video link or choose a file" });
    if (!req.file) {
      try {
        if (!["http:", "https:"].includes(new URL(url).protocol)) throw new Error();
      } catch {
        return res.status(400).json({ error: "That is not a valid http(s) link" });
      }
    }

    const job = {
      id: crypto.randomBytes(6).toString("hex"),
      status: "queued",
      progress: 0,
      message: queue.length || busy ? "Waiting in queue…" : "Starting…",
      url: req.file ? null : url,
      filePath: req.file?.path || null,
      force,
      createdAt: Date.now(),
    };
    jobs.set(job.id, job);
    queue.push(job);
    pump();
    res.json(publicJob(job));
  });
});

app.get("/api/jobs/:id", (req, res) => {
  const job = jobs.get(req.params.id);
  if (!job) return res.status(404).json({ error: "Job not found (it may have been cleaned up)" });
  res.json(publicJob(job));
});

app.use(
  "/videos",
  (_req, res, next) => {
    res.set("Access-Control-Allow-Origin", "*");
    next();
  },
  express.static(VIDEOS, { maxAge: "1h" })
);

app.use("/vendor", express.static(path.join(__dirname, "node_modules/hls.js/dist")));
app.use(express.static(path.join(__dirname, "public")));

// Clean up old results so the disk does not fill up
setInterval(async () => {
  const cutoff = Date.now() - Number(TTL_HOURS) * 3600 * 1000;
  for (const [id, job] of jobs) {
    if (job.createdAt < cutoff && job.status !== "queued" && job.status !== "transcoding") {
      jobs.delete(id);
      await rm(path.join(VIDEOS, id), { recursive: true, force: true });
    }
  }
}, 15 * 60 * 1000).unref();

app.listen(PORT, () => console.log(`HLS test server on :${PORT}`));

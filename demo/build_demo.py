"""Build the 2–4 minute DEPI demo video from verified screenshots and TTS narration.

    python demo/build_demo.py --audio-only     # synthesize and measure narration
    python demo/build_demo.py                  # frames + audio + MP4

The final file is demo/financial_pipeline_demo.mp4 (1920x1080, H.264/AAC).
All source images are real captures from the project; no mock data is drawn.
"""

from __future__ import annotations

import argparse
import asyncio
import re
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

ROOT = Path(__file__).resolve().parent.parent
DEMO = ROOT / "demo"
FRAMES = DEMO / "frames"
AUDIO = DEMO / "audio"
BUILD = DEMO / "build"
OUTPUT = DEMO / "financial_pipeline_demo.mp4"

PUBLIC_URL = "https://ibrahimhamzza.github.io/financial-market-data-pipeline/"
REPO_URL = "https://github.com/ibrahimhamzza/financial-market-data-pipeline"
VIDEO_URL = REPO_URL + "/releases/tag/demo-v1"

VOICE = "en-US-AndrewNeural"
RATE = "-5%"
PAD_SECONDS = 0.35
FPS = 30
W, H = 1920, 1080

GREEN = (4, 121, 84)
GREEN_2 = (15, 171, 125)
BLUE = (51, 110, 168)
GOLD = (215, 177, 25)
INK = (22, 43, 43)
MUTED = (92, 112, 112)
LIGHT = (246, 247, 249)
WHITE = (255, 255, 255)
PALE = (215, 245, 234)

FONT_REG = "/usr/share/fonts/truetype/liberation2/LiberationSans-Regular.ttf"
FONT_BOLD = "/usr/share/fonts/truetype/liberation2/LiberationSans-Bold.ttf"


@dataclass
class Scene:
    key: str
    text: str
    title: str
    make_frame: object


def font(size: int, bold: bool = False) -> ImageFont.FreeTypeFont:
    return ImageFont.truetype(FONT_BOLD if bold else FONT_REG, size)


def wrap(draw: ImageDraw.ImageDraw, text: str, f: ImageFont.FreeTypeFont, max_width: int) -> list[str]:
    words, lines, line = text.split(), [], ""
    for word in words:
        trial = (line + " " + word).strip()
        if draw.textlength(trial, font=f) <= max_width:
            line = trial
        else:
            if line:
                lines.append(line)
            line = word
    if line:
        lines.append(line)
    return lines


def paragraph(draw: ImageDraw.ImageDraw, text: str, f, fill, xy, max_width: int, spacing: int = 8) -> int:
    x, y = xy
    for line in wrap(draw, text, f, max_width):
        draw.text((x, y), line, font=f, fill=fill)
        y += f.size + spacing
    return y


def gradient(size: tuple[int, int], top: tuple[int, int, int], bottom: tuple[int, int, int]) -> Image.Image:
    img = Image.new("RGB", size)
    px = img.load()
    for y in range(size[1]):
        t = y / max(1, size[1] - 1)
        color = tuple(round(top[i] * (1 - t) + bottom[i] * t) for i in range(3))
        for x in range(size[0]):
            px[x, y] = color
    return img


def fit(img: Image.Image, max_w: int, max_h: int) -> Image.Image:
    ratio = min(max_w / img.width, max_h / img.height)
    return img.resize((round(img.width * ratio), round(img.height * ratio)), Image.LANCZOS)


def card(draw: ImageDraw.ImageDraw, box, fill=WHITE, outline=(225, 230, 230), radius=22, width=2):
    draw.rounded_rectangle(box, radius=radius, fill=fill, outline=outline, width=width)


def header(img: Image.Image, kicker: str, title: str, subtitle: str | None = None):
    draw = ImageDraw.Draw(img)
    draw.text((90, 60), kicker.upper(), font=font(22, True), fill=GREEN_2)
    draw.text((90, 96), title, font=font(52, True), fill=GREEN)
    if subtitle:
        draw.text((90, 166), subtitle, font=font(26), fill=MUTED)
    return draw


def footer(draw: ImageDraw.ImageDraw, color=MUTED):
    draw.text((90, 1028), "Automated Financial Market Data Pipeline  ·  DEPI  ·  4 Dec 2026", font=font(19), fill=color)
    draw.text((W - 90, 1028), PUBLIC_URL.replace("https://", ""), font=font(19), fill=color, anchor="ra")


def make_title() -> Image.Image:
    img = gradient((W, H), (3, 61, 49), GREEN)
    draw = ImageDraw.Draw(img)
    draw.rounded_rectangle((90, 84, 510, 132), radius=24, fill=(7, 95, 76))
    draw.text((112, 96), "DEPI  ·  DATA ENGINEERING", font=font(20, True), fill=(151, 235, 207))
    draw.text((90, 220), "Automated Financial", font=font(92, True), fill=WHITE)
    draw.text((90, 322), "Market Data Pipeline", font=font(92, True), fill=(151, 235, 207))
    paragraph(
        draw,
        "Scheduled ETL for 8 US equities — from raw vendor JSON to validated PostgreSQL metrics.",
        font(32), (219, 245, 235), (92, 462), 1500, 10,
    )
    stats = [("8", "US equities"), ("2,216", "daily bars"), ("277", "XNYS sessions"), ("147", "tests passed")]
    x = 90
    for value, label in stats:
        draw.text((x, 620), value, font=font(58, True), fill=WHITE)
        draw.text((x, 688), label, font=font(22), fill=(183, 232, 216))
        x += 330
    draw.rounded_rectangle((90, 820, 1830, 956), radius=24, fill=(6, 88, 70))
    draw.text((120, 846), "PUBLIC DASHBOARD", font=font(18, True), fill=(151, 235, 207))
    draw.text((120, 880), PUBLIC_URL, font=font(34, True), fill=WHITE)
    footer(draw, (183, 232, 216))
    return img


def make_problem() -> Image.Image:
    img = Image.open(ROOT / "presentation/renders/slide-02.png").convert("RGB")
    return img.resize((W, H), Image.LANCZOS)


def make_architecture() -> Image.Image:
    img = Image.new("RGB", (W, H), LIGHT)
    draw = header(img, "Architecture", "Five gated tasks, one auditable flow",
                  "Apache Airflow orchestrates the batch; PostgreSQL is the system of record.")
    tasks = [
        ("1", "Extract", "vendor JSON", GREEN),
        ("2", "Validate", "schema + OHLC", GREEN_2),
        ("3", "Transform", "returns + MAs", BLUE),
        ("4", "Load", "idempotent upsert", GREEN),
        ("5", "Quality", "pass / fail gate", GOLD),
    ]
    bw, bh, gap = 292, 158, 52
    start = (W - (len(tasks) * bw + (len(tasks) - 1) * gap)) // 2
    y = 300
    for i, (num, name, detail, color) in enumerate(tasks):
        x = start + i * (bw + gap)
        draw.rounded_rectangle((x, y, x + bw, y + bh), radius=18, fill=color)
        draw.text((x + 20, y + 16), num, font=font(22, True), fill=WHITE)
        draw.text((x + 20, y + 52), name, font=font(32, True), fill=WHITE)
        draw.text((x + 20, y + 104), detail, font=font(20), fill=(235, 245, 242))
        if i < len(tasks) - 1:
            ax = x + bw + 10
            draw.line((ax, y + bh // 2, ax + gap - 20, y + bh // 2), fill=(150, 165, 165), width=4)
            draw.polygon([(ax + gap - 20, y + bh // 2 - 9), (ax + gap - 20, y + bh // 2 + 9), (ax + gap - 8, y + bh // 2)], fill=(150, 165, 165))

    boxes = [
        ("ORCHESTRATION", "Apache Airflow 2.8.1", ["Weekdays 18:00 America/New_York", "3 retries · 1 active run · audit row"], BLUE),
        ("STORAGE", "PostgreSQL 14.24", ["raw_market_data · transformed_market_data", "pipeline_runs · 4 reusable views"], GREEN),
        ("READ-ONLY OUTPUTS", "SQL · notebook · dashboard", ["10 analytical queries + CSV results", "Public snapshot + local SSE app"], GOLD),
    ]
    bx, by, bw2, bh2, gap2 = 90, 620, 566, 250, 26
    for i, (kicker, title, lines, color) in enumerate(boxes):
        x = bx + i * (bw2 + gap2)
        card(draw, (x, by, x + bw2, by + bh2))
        draw.rounded_rectangle((x, by, x + 10, by + bh2), radius=5, fill=color)
        draw.text((x + 32, by + 26), kicker, font=font(18, True), fill=color)
        draw.text((x + 32, by + 58), title, font=font(27, True), fill=INK)
        yy = by + 110
        for line in lines:
            draw.text((x + 32, yy), line, font=font(19), fill=MUTED)
            yy += 30
    footer(draw)
    return img


def make_airflow() -> Image.Image:
    img = Image.new("RGB", (W, H), LIGHT)
    draw = header(img, "Orchestration", "A real run: five green tasks",
                  "Every task is gated; every execution writes an audit row.")
    shots = [
        ("docs/screenshots/airflow_graph.png", "DAG graph · extract → validate → transform → load → quality"),
        ("docs/screenshots/airflow_run_success.png", "Run #6 · success · idempotent re-run inserted 0 rows"),
    ]
    x = 90
    for rel, caption in shots:
        card(draw, (x, 238, x + 860, 846))
        shot = Image.open(ROOT / rel).convert("RGB")
        shot = fit(shot, 820, 520)
        img.paste(shot, (x + (860 - shot.width) // 2, 260))
        draw.text((x + 24, 800), caption, font=font(19), fill=MUTED)
        x += 880
    draw.rounded_rectangle((90, 890, 1830, 980), radius=16, fill=(231, 244, 238))
    draw.text((120, 914), "Backfill 2,008 bars", font=font(28, True), fill=GREEN)
    draw.text((500, 914), "Incremental +208 bars", font=font(28, True), fill=GREEN)
    draw.text((920, 914), "Re-runs +0 rows", font=font(28, True), fill=GREEN)
    draw.text((1300, 914), "Runs #2–#6 success", font=font(28, True), fill=GREEN)
    footer(draw)
    return img


def make_dashboard() -> Image.Image:
    img = Image.open(ROOT / "docs/screenshots/public_dashboard_snapshot.png").convert("RGB")
    img = img.resize((W, H), Image.LANCZOS)
    overlay = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    draw = ImageDraw.Draw(overlay)
    draw.rectangle((0, H - 112, W, H), fill=(4, 121, 84, 238))
    draw.text((60, H - 88), "PUBLIC INTERACTIVE SNAPSHOT", font=font(20, True), fill=(151, 235, 207))
    draw.text((60, H - 56), "8 symbols  ·  1M / 3M / 6M / 1Y / All  ·  quality panel  ·  run audit",
              font=font(27, True), fill=WHITE)
    draw.text((W - 60, H - 74), "generated from PostgreSQL on 4 Dec 2026", font=font(22), fill=(219, 245, 235), anchor="ra")
    return Image.alpha_composite(img.convert("RGBA"), overlay).convert("RGB")


def make_quality() -> Image.Image:
    img = gradient((W, H), (3, 61, 49), (4, 121, 84))
    draw = ImageDraw.Draw(img)
    draw.text((90, 76), "DATA QUALITY", font=font(22, True), fill=(151, 235, 207))
    draw.text((90, 112), "Quality is enforced, not claimed.", font=font(56, True), fill=WHITE)
    draw.text((90, 190), "The same checks run inside the DAG and behind the public page.",
              font=font(27), fill=(219, 245, 235))
    stats = [
        ("2,216", "raw = transformed bars", "1 : 1"),
        ("277", "XNYS sessions", "100% coverage"),
        ("0", "duplicate / OHLC / orphan defects", "0 close mismatches"),
        ("147", "tests passed", "0 failed · 0 skipped"),
    ]
    positions = [(90, 300), (990, 300), (90, 590), (990, 590)]
    for (x, y), (value, label, sub) in zip(positions, stats):
        draw.rounded_rectangle((x, y, x + 840, y + 240), radius=24, fill=(6, 88, 70), outline=(28, 132, 108), width=2)
        draw.text((x + 34, y + 28), value, font=font(86, True), fill=WHITE)
        draw.text((x + 36, y + 132), label, font=font(25, True), fill=(219, 245, 235))
        draw.text((x + 36, y + 176), sub, font=font(21), fill=(151, 235, 207))
    footer(draw, (183, 232, 216))
    return img


def make_github() -> Image.Image:
    shot_path = ROOT / "docs/screenshots/github_repo_docs.png"
    if not shot_path.exists():
        shot_path = ROOT / "docs/screenshots/github_repo.png"
    if not shot_path.exists():
        shot_path = ROOT / "presentation/renders/contact-sheet.png"
    img = Image.open(shot_path).convert("RGB").resize((W, H), Image.LANCZOS)
    overlay = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    draw = ImageDraw.Draw(overlay)
    draw.rectangle((0, H - 126, W, H), fill=(4, 121, 84, 238))
    draw.text((60, H - 102), "EVERYTHING IS REPRODUCIBLE FROM GITHUB", font=font(20, True), fill=(151, 235, 207))
    draw.text((60, H - 68), "code · schema · DAG · 10 SQL queries · notebook · quality report · deployment guide · deck",
              font=font(24, True), fill=WHITE)
    return Image.alpha_composite(img.convert("RGBA"), overlay).convert("RGB")


def make_close() -> Image.Image:
    path = ROOT / "presentation/renders/slide-10.png"
    if path.exists():
        return Image.open(path).convert("RGB").resize((W, H), Image.LANCZOS)
    img = gradient((W, H), (3, 61, 49), GREEN)
    draw = ImageDraw.Draw(img)
    draw.text((90, 300), "Thank you.", font=font(96, True), fill=WHITE)
    draw.text((90, 470), PUBLIC_URL, font=font(32, True), fill=(151, 235, 207))
    draw.text((90, 540), VIDEO_URL, font=font(26), fill=(219, 245, 235))
    footer(draw, (183, 232, 216))
    return img


SCENES = [
    Scene("01_title", """This is the Automated Financial Market Data Pipeline, our DEPI data engineering
graduation project. Eight US equities, one scheduled ETL flow, and a verified PostgreSQL warehouse.
The public dashboard is live on GitHub Pages.""", "Title", make_title),
    Scene("02_problem", """Market data arrives messy. Vendor payloads mix types, repeat bars, and miss
values. Manual downloads are slow, and nobody can prove which load produced a number. We built one
scheduled path that turns that raw JSON into validated OHLCV and derived metrics.""", "Problem", make_problem),
    Scene("03_architecture", """The flow has five gated tasks. Extract pulls each symbol, validate checks
the payload, transform computes returns and moving averages, load upserts into PostgreSQL, and quality
check blocks bad data. Airflow runs it every weekday at six PM New York time, with three retries and a
full audit row per run.""", "Architecture", make_architecture),
    Scene("04_airflow", """Here is a real Airflow run. All five tasks are green: extract, validate,
transform, load, and quality check. The backfill loaded two thousand and eight bars; the next
incremental run added two hundred and eight. Re-runs insert zero rows because every key is unique and
every write is an upsert. The run log records status, rows, duration, and errors.""", "Airflow", make_airflow),
    Scene("05_dashboard", """The public page is a static interactive snapshot generated from PostgreSQL,
so it needs no server and no hosting account. It shows eight symbols, twenty-two hundred and sixteen
bars, and the latest session. Choose a symbol, then a range: one month, six months, or all. The price
chart, volume, and daily return redraw from the exported JSON. The quality panel shows zero duplicates,
zero invalid prices, and zero orphans; the run panel shows the audit history. The full SSE app still
runs on localhost and is documented in the repository.""", "Dashboard", make_dashboard),
    Scene("06_quality", """Quality is enforced, not claimed. Two thousand two hundred and sixteen raw bars
equal two thousand two hundred and sixteen transformed bars. Two hundred and seventy-seven XNYS
sessions, one hundred percent coverage, zero duplicate keys, zero OHLC violations, zero close
mismatches. The test suite finishes with one hundred and forty-seven passed, zero failed, zero skipped.""",
          "Quality", make_quality),
    Scene("07_github", """Everything is reproducible from GitHub: code, schema, Airflow DAG, ten analytical
SQL queries, the executed notebook, the quality report, the deployment guide, and the final ten-slide
deck.""", "GitHub", make_github),
    Scene("08_close", """The public dashboard and the demo video are linked in the README and the deck.
Thank you from the DEPI data engineering team.""", "Close", make_close),
]


def ffmpeg() -> str:
    import imageio_ffmpeg

    return imageio_ffmpeg.get_ffmpeg_exe()


def run(cmd: list[str], **kwargs):
    return subprocess.run(cmd, check=True, capture_output=True, text=True, **kwargs)


def duration_seconds(path: Path) -> float:
    out = subprocess.run([ffmpeg(), "-hide_banner", "-i", str(path)], capture_output=True, text=True).stderr
    match = re.search(r"Duration: (\d+):(\d+):(\d+(?:\.\d+)?)", out)
    if not match:
        raise RuntimeError(f"Could not read duration of {path}")
    h, m, s = match.groups()
    return int(h) * 3600 + int(m) * 60 + float(s)


async def synthesize_chunk(text: str, out: Path) -> None:
    import edge_tts

    last_error: Exception | None = None
    for attempt in range(6):
        try:
            communicate = edge_tts.Communicate(" ".join(text.split()), VOICE, rate=RATE)
            await communicate.save(str(out))
            if out.exists() and out.stat().st_size > 1000:
                return
        except Exception as exc:  # noqa: BLE001 — retry transient TTS/network errors
            last_error = exc
        await asyncio.sleep(3 + attempt * 2)
    raise RuntimeError(f"edge-tts failed for {out.name}: {last_error}")


def split_text(text: str, limit: int = 220) -> list[str]:
    """Split narration at sentence boundaries so one dropped stream cannot lose a scene."""
    sentences = [s.strip() for s in re.split(r"(?<=[.!?])\s+", " ".join(text.split())) if s.strip()]
    chunks: list[str] = []
    current = ""
    for sentence in sentences:
        if current and len(current) + 1 + len(sentence) > limit:
            chunks.append(current)
            current = sentence
        else:
            current = (current + " " + sentence).strip()
    if current:
        chunks.append(current)
    return chunks or [" ".join(text.split())]


async def synthesize(text: str, out: Path) -> None:
    parts = split_text(text)
    if len(parts) == 1:
        await synthesize_chunk(parts[0], out)
        return
    part_paths: list[Path] = []
    for index, part in enumerate(parts, 1):
        part_path = out.with_name(f"{out.stem}.part{index:02d}.mp3")
        await synthesize_chunk(part, part_path)
        part_paths.append(part_path)
    listing = out.with_name(f"{out.stem}.parts.txt")
    listing.write_text("".join(f"file '{p.name}'\n" for p in part_paths), encoding="utf-8")
    run([
        ffmpeg(), "-y", "-hide_banner", "-loglevel", "error", "-f", "concat", "-safe", "0",
        "-i", str(listing), "-c", "copy", str(out),
    ])
    for part in part_paths:
        part.unlink(missing_ok=True)
    listing.unlink(missing_ok=True)


def build_audio() -> list[float]:
    AUDIO.mkdir(parents=True, exist_ok=True)
    durations: list[float] = []
    for scene in SCENES:
        mp3 = AUDIO / f"{scene.key}.mp3"
        wav = AUDIO / f"{scene.key}.wav"
        asyncio.run(synthesize(scene.text, mp3))
        run([
            ffmpeg(), "-y", "-hide_banner", "-loglevel", "error", "-i", str(mp3),
            "-af", f"apad=pad_dur={PAD_SECONDS}", "-ar", "48000", "-ac", "2",
            "-c:a", "pcm_s16le", str(wav),
        ])
        durations.append(duration_seconds(wav))
        print(f"{scene.key:16s} {durations[-1]:6.2f}s  {scene.title}")
    total = sum(durations)
    print(f"TOTAL narration: {total:.2f}s ({int(total // 60)}:{total % 60:04.1f})")
    return durations


def build_frames() -> None:
    FRAMES.mkdir(parents=True, exist_ok=True)
    for scene in SCENES:
        frame = scene.make_frame()
        if frame.size != (W, H):
            frame = frame.resize((W, H), Image.LANCZOS)
        frame.save(FRAMES / f"{scene.key}.png", optimize=True)
        print(f"frame {scene.key}.png")


def build_video(durations: list[float]) -> None:
    BUILD.mkdir(parents=True, exist_ok=True)
    video_parts = []
    for scene, seconds in zip(SCENES, durations):
        part = BUILD / f"{scene.key}.mp4"
        run([
            ffmpeg(), "-y", "-hide_banner", "-loglevel", "error",
            "-loop", "1", "-i", str(FRAMES / f"{scene.key}.png"),
            "-t", f"{seconds:.3f}", "-r", str(FPS),
            "-vf", "scale=1920:1080,format=yuv420p",
            "-c:v", "libx264", "-preset", "medium", "-crf", "20",
            "-movflags", "+faststart", str(part),
        ])
        video_parts.append(part)

    concat_video = BUILD / "video.txt"
    concat_video.write_text("".join(f"file '{p.resolve()}'\n" for p in video_parts), encoding="utf-8")
    silent = BUILD / "silent.mp4"
    run([ffmpeg(), "-y", "-hide_banner", "-loglevel", "error", "-f", "concat", "-safe", "0",
         "-i", str(concat_video), "-c", "copy", str(silent)])

    concat_audio = BUILD / "audio.txt"
    concat_audio.write_text(
        "".join(f"file '{(AUDIO / (s.key + '.wav')).resolve()}'\n" for s in SCENES), encoding="utf-8"
    )
    narration = BUILD / "narration.m4a"
    run([ffmpeg(), "-y", "-hide_banner", "-loglevel", "error", "-f", "concat", "-safe", "0",
         "-i", str(concat_audio), "-c:a", "aac", "-b:a", "192k", str(narration)])

    run([
        ffmpeg(), "-y", "-hide_banner", "-loglevel", "error",
        "-i", str(silent), "-i", str(narration),
        "-map", "0:v:0", "-map", "1:a:0", "-c:v", "copy", "-c:a", "aac", "-b:a", "192k",
        "-shortest", "-movflags", "+faststart",
        "-metadata", "title=Automated Financial Market Data Pipeline — DEPI Demo",
        "-metadata", "comment=Public snapshot: " + PUBLIC_URL,
        str(OUTPUT),
    ])


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build the DEPI demo video")
    parser.add_argument("--audio-only", action="store_true", help="synthesize narration and print durations")
    parser.add_argument("--skip-audio", action="store_true", help="reuse existing demo/audio WAV files")
    args = parser.parse_args(argv)

    if args.skip_audio:
        missing = [s.key for s in SCENES if not (AUDIO / f"{s.key}.wav").exists()]
        if missing:
            parser.error("missing audio for: " + ", ".join(missing))
        durations = [duration_seconds(AUDIO / f"{s.key}.wav") for s in SCENES]
        for scene, seconds in zip(SCENES, durations):
            print(f"{scene.key:16s} {seconds:6.2f}s  {scene.title}")
    else:
        durations = build_audio()
    total = sum(durations)
    if total < 150 or total > 210:
        print(f"WARNING: narration is {total:.1f}s; target is 150–210s. Adjust demo/demo_script.md or RATE.",
              file=sys.stderr)
    if args.audio_only:
        return 0

    build_frames()
    build_video(durations)
    print(f"Wrote {OUTPUT} ({OUTPUT.stat().st_size / 1_000_000:.1f} MB, {total:.1f}s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

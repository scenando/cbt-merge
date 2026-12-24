#!/usr/bin/env python3
"""
CBT Recording Batch FFmpeg Merge Worker (GitHub Actions - Free Linux Runner)
- Pure Python 3 stdlib (zero pip install needed)
- Claims queued recording merge jobs from CBT server via X-Worker-Secret
- Downloads chunks in parallel from Google Drive API
- Merges via 2-Tier FFmpeg:
    Tier 1: Stream Copy (-c copy) -> blazingly fast, zero quality loss
    Tier 2: Safe Transcode to H.264/AAC MP4 (handles mismatched resolution/codec/audio)
- Uploads unified file directly to Google Drive via chunked Resumable Upload (8 MiB PUT)
- Calls CBT commit endpoint (verifies file on Drive & deletes old chunks safely)
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed

DRIVE_API = "https://www.googleapis.com/drive/v3"
DRIVE_UPLOAD_API = "https://www.googleapis.com/upload/drive/v3"
UPLOAD_CHUNK_SIZE = 8 * 1024 * 1024  # 8 MiB (multiple of 256 KiB required by Google Drive)
MAX_RUNTIME_SECONDS = 315 * 60       # 5h 15m (safely inside GitHub's 6h limit)


def api_post(base_url, path, secret, payload, timeout=60):
    url = base_url.rstrip("/") + "/" + path.lstrip("/")
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "CBT-GitHub-Merge-Worker/1.0",
            "X-Worker-Secret": secret,
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8", errors="replace")
        return resp.status, json.loads(raw) if raw else {}


def report_progress(base_url, secret, id_queue, pct, label):
    try:
        api_post(
            base_url,
            "recording/gh_job_progress",
            secret,
            {
                "id_queue": id_queue,
                "progress_pct": max(0, min(99, int(pct))),
                "stage_label": str(label)[:120],
            },
            timeout=15,
        )
    except Exception:
        pass


def download_drive_file(access_token, file_id, dest_path, retries=3):
    url = f"{DRIVE_API}/files/{urllib.parse.quote(file_id)}?alt=media&supportsAllDrives=true"
    last_err = ""
    for attempt in range(retries):
        try:
            req = urllib.request.Request(
                url,
                headers={
                    "Authorization": f"Bearer {access_token}",
                    "User-Agent": "CBT-GitHub-Merge-Worker/1.0",
                },
            )
            with urllib.request.urlopen(req, timeout=120) as resp, open(dest_path, "wb") as fh:
                while True:
                    chunk = resp.read(1024 * 1024)
                    if not chunk:
                        break
                    fh.write(chunk)
            if os.path.exists(dest_path) and os.path.getsize(dest_path) > 0:
                return True, os.path.getsize(dest_path), ""
            last_err = "Downloaded file is 0 bytes"
        except Exception as e:
            last_err = str(e)
            if attempt < retries - 1:
                time.sleep(1.5 * (attempt + 1))
    return False, 0, last_err


def ffprobe_info(path):
    cmd = [
        "ffprobe",
        "-v", "error",
        "-show_entries", "format=duration:stream=codec_type,codec_name,width,height,duration",
        "-of", "json",
        path,
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
    if res.returncode != 0 or not res.stdout.strip():
        return {"valid": False, "duration": 0.0, "video_codec": "", "width": 0, "height": 0, "has_audio": False}
    try:
        dec = json.loads(res.stdout)
    except Exception:
        return {"valid": False, "duration": 0.0, "video_codec": "", "width": 0, "height": 0, "has_audio": False}
    streams = dec.get("streams") or []
    v_codec = ""
    w = 0
    h = 0
    has_audio = False
    s_dur = 0.0
    for st in streams:
        stype = st.get("codec_type", "")
        if stype == "video" and not v_codec:
            v_codec = str(st.get("codec_name", "")).lower()
            w = int(st.get("width") or 0)
            h = int(st.get("height") or 0)
            try:
                s_dur = max(s_dur, float(st.get("duration") or 0))
            except Exception:
                pass
        elif stype == "audio":
            has_audio = True
            try:
                s_dur = max(s_dur, float(st.get("duration") or 0))
            except Exception:
                pass
    try:
        fmt_dur = float((dec.get("format") or {}).get("duration") or 0)
    except Exception:
        fmt_dur = 0.0
    dur = fmt_dur if fmt_dur > 0 else s_dur
    return {
        "valid": bool(v_codec and w > 0 and h > 0),
        "duration": max(0.0, dur),
        "video_codec": v_codec,
        "width": w,
        "height": h,
        "has_audio": has_audio,
    }


def write_concat_file(paths, concat_path):
    with open(concat_path, "w", encoding="utf-8") as fh:
        for p in paths:
            norm = p.replace("\\", "/").replace("'", "'\\''")
            fh.write(f"file '{norm}'\n")


def run_ffmpeg_merge(segments, work_dir, output_basename):
    if not segments:
        raise RuntimeError("Tidak ada segmen video valid untuk digabung.")

    uniform = True
    first = segments[0]["probe"]
    for seg in segments[1:]:
        pr = seg["probe"]
        if (
            pr["video_codec"] != first["video_codec"]
            or pr["width"] != first["width"]
            or pr["height"] != first["height"]
            or pr["has_audio"] != first["has_audio"]
        ):
            uniform = False
            break

    # Tier 1: Fast Stream Copy (-c copy)
    if uniform:
        is_mp4 = first["video_codec"] in ("h264", "hevc", "avc1")
        ext = "mp4" if is_mp4 else "webm"
        mime = "video/mp4" if is_mp4 else "video/webm"
        out_path = os.path.join(work_dir, f"{output_basename}.{ext}")
        if len(segments) == 1:
            cmd = ["ffmpeg", "-y", "-v", "error", "-i", segments[0]["path"], "-c", "copy"]
        else:
            concat_path = os.path.join(work_dir, "concat_t1.txt")
            write_concat_file([s["path"] for s in segments], concat_path)
            cmd = ["ffmpeg", "-y", "-v", "error", "-f", "concat", "-safe", "0", "-i", concat_path, "-c", "copy"]
        cmd += ["-movflags", "+faststart"] if is_mp4 else ["-fflags", "+genpts"]
        cmd.append(out_path)
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
        if res.returncode == 0 and os.path.exists(out_path) and os.path.getsize(out_path) > 0:
            probe = ffprobe_info(out_path)
            if probe["valid"]:
                return out_path, mime, ext, probe

    # Tier 2: Safe Transcode to MP4 H.264/AAC (handles mixed resolution/codec/audio)
    target_w = min(1920, max(320, max(s["probe"]["width"] for s in segments)))
    target_h = min(1080, max(240, max(s["probe"]["height"] for s in segments)))
    if target_w % 2 != 0:
        target_w += 1
    if target_h % 2 != 0:
        target_h += 1
    any_audio = any(s["probe"]["has_audio"] for s in segments)
    vf = (
        f"scale={target_w}:{target_h}:force_original_aspect_ratio=decrease,"
        f"pad={target_w}:{target_h}:(ow-iw)/2:(oh-ih)/2,setsar=1,fps=8,format=yuv420p"
    )

    norm_paths = []
    for idx, seg in enumerate(segments):
        norm_out = os.path.join(work_dir, f"norm_{idx:04d}.mp4")
        dur = max(1.0, float(seg["duration_sec"]))
        if any_audio:
            if seg["probe"]["has_audio"]:
                cmd = [
                    "ffmpeg", "-y", "-v", "error", "-i", seg["path"],
                    "-vf", vf,
                    "-c:v", "libx264", "-preset", "ultrafast", "-crf", "28",
                    "-pix_fmt", "yuv420p", "-video_track_timescale", "90000",
                    "-c:a", "aac", "-b:a", "64k", "-ar", "48000", "-ac", "1",
                    norm_out,
                ]
            else:
                cmd = [
                    "ffmpeg", "-y", "-v", "error", "-i", seg["path"],
                    "-f", "lavfi", "-t", f"{dur:.3f}", "-i", "anullsrc=r=48000:cl=mono",
                    "-map", "0:v:0", "-map", "1:a:0", "-shortest",
                    "-vf", vf,
                    "-c:v", "libx264", "-preset", "ultrafast", "-crf", "28",
                    "-pix_fmt", "yuv420p", "-video_track_timescale", "90000",
                    "-c:a", "aac", "-b:a", "64k", "-ar", "48000", "-ac", "1",
                    norm_out,
                ]
        else:
            cmd = [
                "ffmpeg", "-y", "-v", "error", "-i", seg["path"],
                "-vf", vf, "-an",
                "-c:v", "libx264", "-preset", "ultrafast", "-crf", "28",
                "-pix_fmt", "yuv420p", "-video_track_timescale", "90000",
                norm_out,
            ]
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
        if res.returncode != 0 or not os.path.exists(norm_out) or os.path.getsize(norm_out) <= 0:
            raise RuntimeError(f"FFmpeg transcode segmen {idx} gagal: {res.stderr[-200:]}")
        norm_paths.append(norm_out)

    concat_path = os.path.join(work_dir, "concat_t2.txt")
    write_concat_file(norm_paths, concat_path)
    out_path = os.path.join(work_dir, f"{output_basename}.mp4")
    cmd = [
        "ffmpeg", "-y", "-v", "error", "-f", "concat", "-safe", "0", "-i", concat_path,
        "-c", "copy", "-movflags", "+faststart", out_path,
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
    if res.returncode != 0 or not os.path.exists(out_path) or os.path.getsize(out_path) <= 0:
        raise RuntimeError(f"FFmpeg concat MP4 gagal: {res.stderr[-200:]}")
    probe = ffprobe_info(out_path)
    if not probe["valid"]:
        raise RuntimeError("Output video hasil gabungan tidak valid menurut ffprobe.")
    return out_path, "video/mp4", "mp4", probe


def upload_drive_resumable(access_token, folder_id, filename, abs_path, mime_type, on_progress=None):
    total_size = os.path.getsize(abs_path)
    meta = {"name": filename, "mimeType": mime_type}
    if folder_id:
        meta["parents"] = [folder_id]

    init_req = urllib.request.Request(
        f"{DRIVE_UPLOAD_API}/files?uploadType=resumable&fields=id,size",
        data=json.dumps(meta).encode("utf-8"),
        method="POST",
        headers={
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json; charset=UTF-8",
            "X-Upload-Content-Type": mime_type,
            "X-Upload-Content-Length": str(total_size),
        },
    )
    with urllib.request.urlopen(init_req, timeout=30) as resp:
        upload_url = resp.headers.get("Location")
    if not upload_url:
        raise RuntimeError("Google Drive tidak mengembalikan Location resumable upload URL.")

    offset = 0
    file_id = ""
    with open(abs_path, "rb") as fh:
        while offset < total_size:
            fh.seek(offset)
            chunk = fh.read(UPLOAD_CHUNK_SIZE)
            if not chunk:
                break
            end = offset + len(chunk) - 1
            is_last = end >= total_size - 1

            ok = False
            last_err = ""
            for attempt in range(3):
                req = urllib.request.Request(
                    upload_url,
                    data=chunk,
                    method="PUT",
                    headers={
                        "Content-Type": mime_type,
                        "Content-Range": f"bytes {offset}-{end}/{total_size}",
                    },
                )
                try:
                    with urllib.request.urlopen(req, timeout=180) as resp:
                        raw = resp.read().decode("utf-8", errors="replace")
                        if resp.status in (200, 201):
                            dec = json.loads(raw) if raw else {}
                            file_id = str(dec.get("id") or "")
                            ok = True
                            break
                        if not is_last and resp.status == 308:
                            ok = True
                            break
                        last_err = f"HTTP {resp.status}"
                except urllib.error.HTTPError as he:
                    if not is_last and he.code == 308:
                        ok = True
                        break
                    last_err = f"HTTP {he.code}: {he.read().decode('utf-8', errors='replace')[:120]}"
                except Exception as e:
                    last_err = str(e)
                if attempt < 2:
                    time.sleep(2 * (attempt + 1))

            if not ok:
                raise RuntimeError(f"Upload Google Drive gagal pada byte {offset}: {last_err}")
            offset = end + 1
            if callable(on_progress):
                pct = int(round((offset / total_size) * 100))
                on_progress(min(100, pct), offset, total_size)

    if not file_id:
        raise RuntimeError("Google Drive tidak mengembalikan ID file hasil upload.")
    return file_id, total_size


def process_one_job(base_url, secret, job, access_token):
    id_queue = int(job["id_queue"])
    chunks = list(job.get("chunks") or [])
    prev_id = str(job.get("prev_merged_gdrive_id") or "").strip()
    work_dir = tempfile.mkdtemp(prefix=f"cbt_q{id_queue}_")

    try:
        tasks = []
        if prev_id:
            tasks.append({
                "idx": 0,
                "gdrive_file_id": prev_id,
                "orig_start": int(job.get("prev_merged_start_offset") or 0),
                "duration_sec": max(1, int(job.get("prev_merged_duration_sec") or 1)),
                "path": os.path.join(work_dir, "0000_prev.webm"),
            })
        for i, ch in enumerate(chunks, start=1):
            ext = "mp4" if "mp4" in str(ch.get("mime_type") or "").lower() else "webm"
            tasks.append({
                "idx": i,
                "gdrive_file_id": str(ch["gdrive_file_id"]),
                "orig_start": int(ch.get("orig_start") or 0),
                "duration_sec": max(1, int(ch.get("duration_sec") or 1)),
                "path": os.path.join(work_dir, f"{i:04d}_chunk.{ext}"),
            })

        total_dl = len(tasks)
        report_progress(base_url, secret, id_queue, 8, f"Mengunduh 0/{total_dl} potongan dari Drive...")

        done_dl = 0
        downloaded = []
        with ThreadPoolExecutor(max_workers=4) as pool:
            futs = {
                pool.submit(download_drive_file, access_token, t["gdrive_file_id"], t["path"]): t
                for t in tasks
            }
            for fut in as_completed(futs):
                t = futs[fut]
                ok, sz, err = fut.result()
                done_dl += 1
                if not ok:
                    raise RuntimeError(f"Gagal mengunduh chunk {t['idx']}/{total_dl}: {err}")
                pr = ffprobe_info(t["path"])
                if pr["valid"]:
                    t["probe"] = pr
                    t["duration_sec"] = pr["duration"] if pr["duration"] > 0 else float(t["duration_sec"])
                    downloaded.append(t)
                dl_pct = 8 + int(round((done_dl / max(1, total_dl)) * 37))
                report_progress(base_url, secret, id_queue, dl_pct, f"Mengunduh {done_dl}/{total_dl} potongan...")

        downloaded.sort(key=lambda x: (x["orig_start"], x["idx"]))
        if not downloaded:
            raise RuntimeError("Seluruh file potongan rusak atau tidak dapat dibaca ffprobe.")

        report_progress(base_url, secret, id_queue, 48, f"Menyatukan {len(downloaded)} potongan dengan FFmpeg...")
        out_path, out_mime, out_ext, out_probe = run_ffmpeg_merge(
            downloaded, work_dir, str(job.get("output_basename") or f"merged_{id_queue}")
        )
        out_name = os.path.basename(out_path)

        # Build clean segment_map
        seg_map = []
        v_cursor = 0.0
        for seg in downloaded:
            s_dur = max(1.0, float(seg["duration_sec"]))
            o_start = max(0, int(seg["orig_start"]))
            seg_map.append({
                "orig_start": o_start,
                "orig_end": o_start + int(round(s_dur)),
                "video_start": round(v_cursor, 2),
                "video_end": round(v_cursor + s_dur, 2),
                "duration_sec": int(round(s_dur)),
            })
            v_cursor += s_dur
        total_dur_sec = max(1, int(round(out_probe["duration"] if out_probe["duration"] > 0 else v_cursor)))

        # Upload unified file to Google Drive
        last_reported = [-1]

        def on_up_progress(pct, loaded, total):
            if pct == 100 or pct - last_reported[0] >= 5:
                last_reported[0] = pct
                overall = 56 + int(round((pct / 100) * 38))
                mb_done = loaded / 1048576.0
                mb_tot = total / 1048576.0
                report_progress(
                    base_url, secret, id_queue, overall,
                    f"Mengunggah ke Google Drive... {pct}% ({mb_done:.1f}/{mb_tot:.1f} MB)"
                )

        file_id, uploaded_size = upload_drive_resumable(
            access_token,
            str(job.get("target_folder_id") or ""),
            out_name,
            out_path,
            out_mime,
            on_progress=on_up_progress,
        )

        report_progress(base_url, secret, id_queue, 96, "Memverifikasi & menghapus potongan lama...")
        status_code, conf = api_post(
            base_url,
            "recording/gh_complete_job",
            secret,
            {
                "id_queue": id_queue,
                "gdrive_file_id": file_id,
                "storage_key": out_name,
                "mime_type": out_mime,
                "file_size_bytes": uploaded_size,
                "duration_sec": total_dur_sec,
                "segment_map_json": json.dumps(seg_map),
            },
            timeout=120,
        )
        if status_code >= 300 or not conf.get("status"):
            raise RuntimeError(f"Commit gagal: {conf.get('message', f'HTTP {status_code}')}")
        print(f"[OK] Job #{id_queue} selesai: {uploaded_size / 1048576:.1f} MB, hapus {conf.get('deleted_chunks', 0)} chunk.")
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


def main():
    base_url = os.environ.get("CBT_CALLBACK_URL", "").strip().rstrip("/")
    secret = os.environ.get("CBT_WEBHOOK_SECRET", "").strip()
    id_jadwal = os.environ.get("CBT_ID_JADWAL", "0").strip()
    gh_run_id = os.environ.get("GITHUB_RUN_ID", "").strip()

    if not base_url or not secret:
        print("ERROR: CBT_CALLBACK_URL dan CBT_WEBHOOK_SECRET wajib diisi.", file=sys.stderr)
        sys.exit(1)

    start_ts = time.time()
    processed = 0

    while (time.time() - start_ts) < MAX_RUNTIME_SECONDS:
        try:
            code, resp = api_post(
                base_url,
                "recording/gh_claim_job",
                secret,
                {"id_jadwal": int(id_jadwal) if id_jadwal.isdigit() else 0, "gh_run_id": gh_run_id},
                timeout=30,
            )
        except Exception as e:
            print(f"[ERR] Gagal claim job: {e}", file=sys.stderr)
            break

        if code >= 300 or not resp.get("has_job"):
            print(f"[DONE] Tidak ada antrean tersisa. Total diproses: {processed}.")
            break

        job = resp.get("job") or {}
        token = str(resp.get("gdrive_access_token") or "")
        if token:
            print(f"::add-mask::{token}", flush=True)

        id_queue = int(job.get("id_queue") or 0)
        print(f"[START] Job #{id_queue} (Jadwal #{job.get('id_jadwal')}, Siswa #{job.get('id_siswa')})")
        try:
            process_one_job(base_url, secret, job, token)
            processed += 1
        except Exception as e:
            err_text = str(e)[:240]
            print(f"[FAIL] Job #{id_queue}: {err_text}", file=sys.stderr)
            try:
                api_post(
                    base_url,
                    "recording/gh_fail_job",
                    secret,
                    {"id_queue": id_queue, "error": err_text},
                    timeout=20,
                )
            except Exception:
                pass


if __name__ == "__main__":
    main()

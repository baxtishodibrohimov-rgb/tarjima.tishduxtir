"""
Lokal (bepul) matn olish: faster-whisper + spikerlarni ajratish (sherpa-onnx).

Hammasi serverning o'zida, protsessorda ishlaydi - API kalit va pul kerak emas.
  - Matn: faster-whisper (CTranslate2, int8). Model hajmi Sozlamalarda tanlanadi.
  - Spikerlar: sherpa-onnx OfflineSpeakerDiarization - pyannote segmentation-3.0 (ONNX nusxasi)
    + WeSpeaker ResNet34 ovoz izi. HuggingFace token ham, PyTorch ham kerak emas.

Og'ir ish ALOHIDA JARAYONDA bajariladi (`python -m local_stt ...`): ko'p xotira olsa yoki
yiqilsa ham asosiy dastur (sayt, audio, video yig'ish) ishlashda davom etadi, tugagach
xotira to'liq bo'shaydi. Bola jarayon stdout'ga JSON qatorlar yozadi:
    {"progress": 0.42, "message": "..."}    - jarayon
    {"done": true}                          - natija --out faylida
Modellar STORAGE_DIR/models ichiga birinchi ishlatilganda bir marta yuklanadi.
"""
import argparse
import importlib.util
import json
import os
import sys
import tarfile
import time
import urllib.request
import wave
from pathlib import Path

MODELS = ("large-v2", "large-v3", "large-v3-turbo", "medium", "small")
# large-v2 - OpenAI'ning whisper-1 API'si ishlatadigan modelning o'zi: sifat aynan bir xil.
DEFAULT_MODEL = "large-v2"
# Taxminiy disk hajmi (MB) - Sozlamalarda ko'rsatish uchun.
MODEL_SIZE_MB = {"large-v2": 3100, "large-v3": 3100, "large-v3-turbo": 1600, "medium": 1500, "small": 480}

_GH = "https://github.com/k2-fsa/sherpa-onnx/releases/download"
SEGMENTATION_URL = f"{_GH}/speaker-segmentation-models/sherpa-onnx-pyannote-segmentation-3-0.tar.bz2"
EMBEDDING_URL = f"{_GH}/speaker-recongition-models/wespeaker_en_voxceleb_resnet34_LM.onnx"
SAMPLE_RATE = 16000


def is_installed() -> bool:
    """Kutubxonalar image'da bormi (requirements.txt orqali o'rnatiladi)."""
    return all(importlib.util.find_spec(m) is not None for m in ("faster_whisper", "sherpa_onnx", "numpy"))


def default_threads() -> int:
    env = os.environ.get("LOCAL_STT_THREADS", "").strip()
    if env.isdigit() and int(env) > 0:
        return int(env)
    # Server boshqa dasturlar bilan bo'lingan - yarmidan ko'p olmaymiz.
    return max(1, (os.cpu_count() or 2) // 2)


def models_dir(storage_dir: Path) -> Path:
    return Path(storage_dir) / "models"


def model_status(storage_dir: Path) -> dict:
    root = models_dir(storage_dir)
    whisper = {m: any((root / "whisper").glob(f"models--Systran--faster-whisper-{m}/snapshots/*/model.bin"))
               or any((root / "whisper").glob(f"models--*--faster-whisper-{m}/snapshots/*/model.bin"))
               for m in MODELS}
    dia = (root / "diarization" / "segmentation.onnx").exists() and (root / "diarization" / "embedding.onnx").exists()
    return {"installed": is_installed(), "whisper": whisper, "diarization": dia, "threads": default_threads(),
            "sizes_mb": MODEL_SIZE_MB}


# --------------------------------------------------------------------------- yordamchi (bola jarayon)

_LAST_PCT = {"v": -1}


def _emit_progress(x: float, message: str):
    """Foiz butun songa o'zgarganda yoziladi (bazaga ortiqcha yozuv bo'lmasin)."""
    pct = int(x * 100)
    if pct != _LAST_PCT["v"]:
        _LAST_PCT["v"] = pct
        _emit(progress=round(x, 4), message=message)


def _emit(**kw):
    sys.stdout.write(json.dumps(kw, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def _download(url: str, dest: Path, label: str):
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    _emit(stage="download", message=f"{label} yuklanmoqda (bir marta)...")
    with urllib.request.urlopen(url, timeout=120) as r, tmp.open("wb") as f:
        while True:
            chunk = r.read(1 << 20)
            if not chunk:
                break
            f.write(chunk)
    tmp.replace(dest)


def ensure_diarization_models(root: Path) -> tuple:
    d = root / "diarization"
    seg, emb = d / "segmentation.onnx", d / "embedding.onnx"
    if not seg.exists():
        archive = d / "segmentation.tar.bz2"
        _download(SEGMENTATION_URL, archive, "Spiker modeli (segmentatsiya, ~7 MB)")
        with tarfile.open(archive, "r:bz2") as tf:
            member = next(m for m in tf.getmembers() if m.name.endswith("model.int8.onnx"))
            src = tf.extractfile(member)
            seg.write_bytes(src.read())
        archive.unlink(missing_ok=True)
    if not emb.exists():
        _download(EMBEDDING_URL, emb, "Spiker modeli (ovoz izi, ~26 MB)")
    return seg, emb


def read_wav(path: Path):
    import numpy as np
    with wave.open(str(path), "rb") as w:
        if w.getframerate() != SAMPLE_RATE or w.getnchannels() != 1 or w.getsampwidth() != 2:
            raise ValueError("Audio 16 kHz mono 16-bit WAV bo'lishi kerak.")
        data = w.readframes(w.getnframes())
    return np.frombuffer(data, dtype=np.int16).astype(np.float32) / 32768.0


def diarize(audio, root: Path, threads: int, num_speakers: int = 0, progress=None) -> list:
    """[(boshi, oxiri, spiker_0dan)] - vaqt bo'yicha tartiblangan."""
    import sherpa_onnx as so
    seg, emb = ensure_diarization_models(root)
    cfg = so.OfflineSpeakerDiarizationConfig(
        segmentation=so.OfflineSpeakerSegmentationModelConfig(
            pyannote=so.OfflineSpeakerSegmentationPyannoteModelConfig(model=str(seg)), num_threads=threads),
        embedding=so.SpeakerEmbeddingExtractorConfig(model=str(emb), num_threads=threads),
        clustering=so.FastClusteringConfig(num_clusters=int(num_speakers) if num_speakers else -1, threshold=0.5),
        min_duration_on=0.3, min_duration_off=0.5)
    if not cfg.validate():
        raise RuntimeError("Spiker modeli sozlamasi noto'g'ri.")
    sd = so.OfflineSpeakerDiarization(cfg)

    def cb(done, total):
        if progress and total:
            progress(done / total)
        return 0
    result = sd.process(audio, callback=cb).sort_by_start_time()
    return [(float(s.start), float(s.end), int(s.speaker)) for s in result]


def assign_speakers(words: list, turns: list) -> list:
    """Har so'zga eng ko'p ustma-ust tushgan spikerni beradi (1, 2, 3 ... birinchi paydo bo'lish tartibida).
    Hech qaysi bo'lakka tushmasa - eng yaqin bo'lak spikeri."""
    if not turns:
        return words
    ids: dict = {}
    out = []
    j = 0
    for w in words:
        s, e = w["s"], max(w["e"], w["s"] + 0.01)
        while j < len(turns) and turns[j][1] < s - 5:
            j += 1
        best, best_ov, nearest, near_d = None, 0.0, None, float("inf")
        for k in range(j, len(turns)):
            ts, te, spk = turns[k]
            if ts > e + 5:
                break
            ov = min(e, te) - max(s, ts)
            if ov > best_ov:
                best, best_ov = spk, ov
            d = 0 if ov > 0 else min(abs(ts - e), abs(s - te))
            if d < near_d:
                nearest, near_d = spk, d
        if best is None:
            best = nearest if nearest is not None else min(turns, key=lambda t: min(abs(t[0] - e), abs(s - t[1])))[2]
        out.append({**w, "spk": ids.setdefault(best, len(ids) + 1)})
    return out


def transcribe_words(audio_path: Path, root: Path, model: str, language: str, threads: int,
                     prompt: str = "", hotwords: str = "", progress=None) -> tuple:
    """faster-whisper -> ([{"w","s","e","spk":None,"lp"}], aniqlangan_til, davomiylik)."""
    from faster_whisper import WhisperModel
    import math
    _emit(stage="model", message=f"Whisper '{model}' modeli tayyorlanmoqda (birinchi marta yuklanadi)...")
    wm = WhisperModel(model, device="cpu", compute_type="int8", cpu_threads=threads,
                      download_root=str(root / "whisper"))
    segments, info = wm.transcribe(
        str(audio_path), language=language or None, word_timestamps=True, vad_filter=True,
        vad_parameters={"min_silence_duration_ms": 500}, beam_size=5,
        condition_on_previous_text=False, initial_prompt=prompt or None, hotwords=hotwords or None,
        hallucination_silence_threshold=2.0)
    duration = float(info.duration or 0)
    words = []
    for seg in segments:
        for w in seg.words or []:
            text = (w.word or "").strip()
            if not text:
                continue
            words.append({"w": text, "s": round(float(w.start), 3), "e": round(float(w.end), 3), "spk": None,
                          "lp": round(math.log(max(float(w.probability or 0), 1e-6)), 4)})
        if progress and duration:
            progress(min(1.0, float(seg.end) / duration))
    return words, (info.language or ""), duration


def run(args) -> int:
    root = Path(args.models)
    threads = int(args.threads or default_threads())
    t0 = time.time()
    span = 0.85 if args.diarize else 1.0

    def p_text(x):
        _emit_progress(x * span, f"Matn olinmoqda: {int(x * 100)}%")

    words, lang, duration = transcribe_words(Path(args.audio), root, args.model, args.language, threads,
                                             args.prompt, args.hotwords, p_text)
    turns = []
    if args.diarize and words:
        _emit(progress=span, message="Spikerlar ajratilmoqda...")
        audio = read_wav(Path(args.audio))
        turns = diarize(audio, root, threads, int(args.num_speakers or 0),
                        lambda x: _emit_progress(span + (1 - span) * x, f"Spikerlar ajratilmoqda: {int(x * 100)}%"))
        words = assign_speakers(words, turns)
    Path(args.out).write_text(json.dumps({"words": words, "language": lang, "duration": duration,
                                          "speakers": len({t[2] for t in turns}), "seconds": round(time.time() - t0, 1),
                                          "model": args.model, "threads": threads}, ensure_ascii=False),
                              encoding="utf-8")
    _emit(done=True)
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="local_stt")
    ap.add_argument("--audio", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--models", required=True)
    ap.add_argument("--model", default=DEFAULT_MODEL, choices=MODELS)
    ap.add_argument("--language", default="")
    ap.add_argument("--threads", type=int, default=0)
    ap.add_argument("--diarize", action="store_true")
    ap.add_argument("--num-speakers", type=int, default=0)
    ap.add_argument("--prompt", default="")
    ap.add_argument("--hotwords", default="")
    return run(ap.parse_args(argv))


if __name__ == "__main__":
    sys.exit(main())

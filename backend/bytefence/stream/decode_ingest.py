"""样本字节缓冲、解码预览与正式记录写入。"""

from __future__ import annotations

import hashlib
import json
import sqlite3

from backend.bytefence.clock import now_text
from backend.bytefence.codec.frame import decode_container, decode_stream
from backend.bytefence.db import one
from backend.bytefence.lookup import normalize_stream_id, require_session

# 切口 13（甲路径·互斥拒写）：同一份帧内容全台只许入正式册一次。
REASON_RACE_LOSER = "同缓冲争用败方拒写"
REASON_DUP_OFFICIAL = "重复帧已在正式册拒写"


def frame_digest(parsed) -> str:
    """按帧的解码产物（版本 + 记录集）取摘要，作为认领键。"""
    canon = json.dumps(
        {"version": parsed.version, "records": parsed.records},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def claim_frame(conn, digest: str, session_code: str, stream_id: str, decoder_label: str) -> bool:
    """认领一帧的入册权；唯一约束兜底，并发下也只有一路能认领成功。"""
    try:
        conn.execute(
            """
            INSERT INTO decode_claims (frame_digest, session_code, stream_id, decoder_label, claimed_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (digest, session_code, stream_id, decoder_label, now_text()),
        )
        return True
    except sqlite3.IntegrityError:
        return False


def commit_frame_guarded(
    conn,
    parsed,
    session_code: str,
    stream_id: str,
    decoder_label: str,
) -> tuple[bool, list[int]]:
    """先认领后写入：认领失败说明同内容帧已在正式册，本路拒写。"""
    if not parsed.records:
        return True, []
    digest = frame_digest(parsed)
    if not claim_frame(conn, digest, session_code, stream_id, decoder_label):
        return False, []
    return True, _write_records(conn, session_code, parsed, stream_id)


def _load_buffer(conn, session_code: str, stream_id: str) -> bytes:
    row = one(
        conn,
        "SELECT raw_bytes FROM ingest_buffer WHERE session_code = ? AND stream_id = ?",
        (session_code, stream_id),
    )
    if row is None:
        return b""
    return bytes(row["raw_bytes"])


def _save_buffer(conn, session_code: str, stream_id: str, data: bytes) -> None:
    conn.execute(
        """
        INSERT INTO ingest_buffer (session_code, stream_id, raw_bytes, updated_at)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(session_code, stream_id) DO UPDATE SET
          raw_bytes = excluded.raw_bytes,
          updated_at = excluded.updated_at
        """,
        (session_code, stream_id, data, now_text()),
    )


def _log_reject(conn, session_code: str, stream_id: str, reason: str, byte_len: int) -> None:
    conn.execute(
        """
        INSERT INTO ingest_rejects (session_code, stream_id, reason, rejected_at, byte_len)
        VALUES (?, ?, ?, ?, ?)
        """,
        (session_code, stream_id, reason, now_text(), byte_len),
    )


def _isolate(conn, session_code: str, reason: str, raw: bytes) -> int:
    preview = raw[:120].hex()
    conn.execute(
        """
        INSERT INTO isolated_drafts (session_code, reason, hex_preview, isolated_at, byte_len)
        VALUES (?, ?, ?, ?, ?)
        """,
        (session_code, reason, preview, now_text(), len(raw)),
    )
    return conn.execute("SELECT last_insert_rowid() AS id").fetchone()["id"]


def _write_records(conn, session_code: str, parsed, stream_id: str) -> list[int]:
    ids: list[int] = []
    for rec in parsed.records:
        conn.execute(
            """
            INSERT INTO official_records (
              session_code, record_id, title, body, payload_json, decoded_at, container_version, official
            ) VALUES (?, ?, ?, ?, ?, ?, ?, 1)
            """,
            (
                session_code,
                str(rec.get("record_id", f"auto-{stream_id}")),
                str(rec.get("title", "未命名记录")),
                str(rec.get("body", "")),
                __import__("json").dumps(rec, ensure_ascii=False),
                now_text(),
                parsed.version,
            ),
        )
        ids.append(conn.execute("SELECT last_insert_rowid() AS id").fetchone()["id"])
    return ids


def append_chunk(conn, session_code: str, stream_id: str, chunk: bytes) -> dict:
    require_session(conn, session_code)
    stream_id = normalize_stream_id(stream_id)
    merged = _load_buffer(conn, session_code, stream_id) + chunk
    oks, rejects, tail = decode_stream(merged)
    official_ids: list[int] = []
    isolate_ids: list[int] = []
    from backend.bytefence.codec.frame import PARTIAL_REASONS, DecodeReject

    for reject in rejects:
        if reject.reason in PARTIAL_REASONS:
            continue
        _log_reject(conn, session_code, stream_id, reject.reason, reject.byte_len)
        if reject.reason not in ("帧前噪声",):
            isolate_ids.append(_isolate(conn, session_code, reject.reason, chunk))
    committed_frames = 0
    for ok in oks:
        claimed, ids = commit_frame_guarded(conn, ok, session_code, stream_id, "投喂解码")
        if not claimed:
            # 同内容帧已由别的解码路入册：本路可见拒绝，禁双成
            _log_reject(conn, session_code, stream_id, REASON_DUP_OFFICIAL, ok.raw_len)
            isolate_ids.append(_isolate(conn, session_code, REASON_DUP_OFFICIAL, chunk))
            rejects.append(DecodeReject(REASON_DUP_OFFICIAL, ok.raw_len))
            continue
        committed_frames += 1
        official_ids.extend(ids)
    _save_buffer(conn, session_code, stream_id, tail)
    return {
        "session_code": session_code,
        "stream_id": stream_id,
        "appended": len(chunk),
        "buffer_len": len(tail),
        "frames_ok": committed_frames,
        "rejects": [{"reason": r.reason, "byte_len": r.byte_len} for r in rejects],
        "official_ids": official_ids,
        "isolated_ids": isolate_ids,
        "complete": len(tail) == 0 and committed_frames > 0 and not rejects,
    }


def preview_bytes(conn, session_code: str, raw: bytes) -> dict:
    require_session(conn, session_code)
    from backend.bytefence.codec.frame import preview_tree

    return preview_tree(raw)


def one_shot_ingest(conn, session_code: str, raw: bytes) -> dict:
    from backend.bytefence.codec.frame import DecodeReject

    require_session(conn, session_code)
    parsed = decode_container(raw)
    if isinstance(parsed, DecodeReject):
        _log_reject(conn, session_code, "oneshot", parsed.reason, parsed.byte_len)
        draft_id = _isolate(conn, session_code, parsed.reason, raw)
        return {
            "ok": False,
            "reason": parsed.reason,
            "isolated_id": draft_id,
            "official_ids": [],
        }
    claimed, ids = commit_frame_guarded(conn, parsed, session_code, "oneshot", "整包解码")
    if not claimed:
        _log_reject(conn, session_code, "oneshot", REASON_DUP_OFFICIAL, len(raw))
        draft_id = _isolate(conn, session_code, REASON_DUP_OFFICIAL, raw)
        return {
            "ok": False,
            "reason": REASON_DUP_OFFICIAL,
            "isolated_id": draft_id,
            "official_ids": [],
        }
    return {"ok": True, "official_ids": ids, "records": parsed.records, "version": parsed.version}


def buffer_state(conn, session_code: str | None = None) -> list[dict]:
    if session_code:
        rows = conn.execute(
            """
            SELECT session_code, stream_id, length(raw_bytes) AS buf_len, updated_at
            FROM ingest_buffer WHERE session_code = ? AND length(raw_bytes) > 0
            ORDER BY updated_at DESC
            """,
            (session_code,),
        ).fetchall()
    else:
        rows = conn.execute(
            """
            SELECT session_code, stream_id, length(raw_bytes) AS buf_len, updated_at
            FROM ingest_buffer WHERE length(raw_bytes) > 0
            ORDER BY updated_at DESC LIMIT 200
            """
        ).fetchall()
    return [dict(r) for r in rows]
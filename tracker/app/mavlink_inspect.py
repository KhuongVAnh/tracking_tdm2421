from typing import Optional, Tuple


def extract_remote_id(topic: str) -> str:
    """Extract the Remote ID from topics like `p3000m/c2/<RID>/tx` or `p3000m/c2/<RID>/event/<kind>`."""
    parts = [p for p in topic.strip("/").split("/") if p]
    for idx, part in enumerate(parts):
        if part == "c2" and idx + 1 < len(parts):
            return parts[idx + 1]
    if len(parts) >= 3 and parts[-2] == "event":
        return parts[-3]
    if len(parts) >= 2 and parts[-1] in ("tx", "rx", "data"):
        return parts[-2]
    return parts[-1] if parts else "unknown"


def extract_event_subtopic(topic: str) -> Optional[str]:
    """Return event subtopic (`boot`, `outage`, `ip`, `hb`) if `topic` ends with `/event/<kind>`, else None."""
    parts = [p for p in topic.strip("/").split("/") if p]
    if len(parts) >= 2 and parts[-2] == "event":
        return parts[-1].lower()
    return None


def inspect_mavlink_payload(payload: bytes) -> Tuple[int, int, int, Optional[int]]:
    """Count MAVLink v1/v2 frames, ATTITUDE (#30), HEARTBEAT (#0), and first sysid."""
    pos = 0
    length = len(payload)
    total_frames = 0
    att_frames = 0
    hb_frames = 0
    first_sysid: Optional[int] = None

    while pos < length:
        stx = payload[pos]
        if stx == 0xFD and pos + 12 <= length:
            plen = payload[pos + 1]
            incompat = payload[pos + 2]
            sysid = payload[pos + 5]
            msgid = payload[pos + 7] | (payload[pos + 8] << 8) | (payload[pos + 9] << 16)
            tlen = 10 + plen + 2 + (13 if (incompat & 0x01) else 0)
            if pos + tlen > length:
                break
            total_frames += 1
            if first_sysid is None and sysid > 0:
                first_sysid = sysid
            if msgid == 30:
                att_frames += 1
            elif msgid == 0:
                hb_frames += 1
            pos += tlen
        elif stx == 0xFE and pos + 8 <= length:
            plen = payload[pos + 1]
            sysid = payload[pos + 3]
            msgid = payload[pos + 5]
            tlen = 6 + plen + 2
            if pos + tlen > length:
                break
            total_frames += 1
            if first_sysid is None and sysid > 0:
                first_sysid = sysid
            if msgid == 30:
                att_frames += 1
            elif msgid == 0:
                hb_frames += 1
            pos += tlen
        else:
            pos += 1

    return total_frames, att_frames, hb_frames, first_sysid

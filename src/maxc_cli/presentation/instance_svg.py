"""Render validated DataWorks cross-cycle timeline DAG specs as standalone SVGs."""

from __future__ import annotations

import math
import re
from html import escape
from typing import Any

_XML_CONTROL = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff\ufffe\uffff]")

WIDTH = 1160
PLOT_X0 = 186.0
PLOT_X1 = 1126.0
PLOT_W = PLOT_X1 - PLOT_X0

_CATEGORY_STYLES: dict[str, tuple[str, str, str, str]] = {
    # category -> (bar_fill, bar_stroke, inside_text_fill, note_text_fill)
    "slow": ("#ef4444", "#dc2626", "#ffffff", "#dc2626"),
    "gate": ("#f59e0b", "#d97706", "#ffffff", "#b45309"),
    "normal": ("#3b82f6", "#2563eb", "#ffffff", "#1d4ed8"),
    "chain": ("#64748b", "#475569", "#ffffff", "#475569"),
    "not_run": ("#f1f5f9", "#94a3b8", "#334155", "#64748b"),
}


def _xml(value: Any) -> str:
    return escape(_XML_CONTROL.sub("", str(value)), quote=True)


def _short(value: str, limit: int) -> str:
    text = str(value or "").strip()
    return text if len(text) <= limit else text[: max(1, limit - 1)] + "…"


def _finite_num(value: Any) -> bool:
    if type(value) not in (int, float):
        return False
    if type(value) is int:
        return -1_000_000_000 <= value <= 1_000_000_000
    return math.isfinite(value) and -1e9 <= value <= 1e9


def _bounded_str(value: Any, max_len: int, *, allow_empty: bool = False) -> bool:
    if not isinstance(value, str) or len(value) > max_len:
        return False
    return True if allow_empty else bool(value.strip())


def _est_text_px(value: str, font_size: float = 11.5) -> float:
    scale = font_size / 11.5
    total = 0.0
    for ch in value:
        total += (12.0 if ord(ch) > 127 else 6.7) * scale
    return total


def _place_non_overlapping(
    center_x: float,
    text_w: float,
    occupied: list[tuple[float, float]],
    *,
    min_x: float = PLOT_X0 - 6.0,
    max_x: float = PLOT_X1 + 14.0,
) -> float | None:
    half = text_w / 2.0
    x0 = max(min_x, min(max_x - text_w, center_x - half))
    for _ in range(6):
        x1 = x0 + text_w
        conflict = next(
            (occ for occ in occupied if not (x1 + 6.0 <= occ[0] or x0 >= occ[1] + 6.0)),
            None,
        )
        if conflict is None:
            if x1 <= max_x + 4.0:
                occupied.append((x0, x1))
                return x0 + half
            return None
        x0 = conflict[1] + 7.0
        if x0 + text_w > max_x + 4.0:
            break
    return None


def baseline_dag_chart(data: Any) -> tuple[str, bytes] | None:
    """Validate a `baseline_dag_timeline_v1` dict and render a static standalone SVG."""
    if not isinstance(data, dict) or data.get("kind") != "baseline_dag_timeline_v1":
        return None
    title = data.get("title")
    subtitle = data.get("subtitle")
    if not _bounded_str(title, 160) or not _bounded_str(subtitle, 220):
        return None

    axis = data.get("axis")
    bands = data.get("bands")
    connectors = data.get("gate_connectors")
    if (
        not isinstance(axis, dict)
        or not isinstance(bands, list)
        or len(bands) != 2
        or not isinstance(connectors, list)
        or len(connectors) > 8
    ):
        return None

    min_sec_raw, max_sec_raw = axis.get("min_sec"), axis.get("max_sec")
    ticks = axis.get("ticks")
    if (
        not _finite_num(min_sec_raw)
        or not _finite_num(max_sec_raw)
        or float(max_sec_raw) <= float(min_sec_raw)
        or not isinstance(ticks, list)
        or not (2 <= len(ticks) <= 24)
    ):
        return None

    min_sec = float(min_sec_raw)
    max_sec = float(max_sec_raw)
    span_sec = max_sec - min_sec

    for tick in ticks:
        if (
            not isinstance(tick, dict)
            or not _finite_num(tick.get("sec"))
            or not _bounded_str(tick.get("label"), 24)
        ):
            return None

    sla_marker = axis.get("sla_marker")
    if sla_marker is not None:
        if (
            not isinstance(sla_marker, dict)
            or not _finite_num(sla_marker.get("sec"))
            or not _bounded_str(sla_marker.get("label"), 40)
            or sla_marker.get("style") not in ("sla", "ref_finish")
        ):
            return None

    for band in bands:
        if (
            not isinstance(band, dict)
            or band.get("role") not in ("reference", "current")
            or not _bounded_str(band.get("label"), 48)
            or not _bounded_str(band.get("sublabel"), 64)
            or not isinstance(band.get("lanes"), list)
            or not (1 <= len(band["lanes"]) <= 12)
            or not isinstance(band.get("edges"), list)
            or len(band["edges"]) > 32
        ):
            return None
        for lane in band["lanes"]:
            if (
                not isinstance(lane, dict)
                or not _bounded_str(lane.get("id"), 48)
                or not _bounded_str(lane.get("label"), 40)
                or not isinstance(lane.get("items"), list)
                or len(lane["items"]) > 10
            ):
                return None
            for item in lane["items"]:
                if (
                    not isinstance(item, dict)
                    or not _bounded_str(item.get("id"), 64)
                    or not _bounded_str(item.get("label"), 48)
                    or not _finite_num(item.get("start_sec"))
                    or not _finite_num(item.get("end_sec"))
                    or item.get("category") not in _CATEGORY_STYLES
                    or not _bounded_str(item.get("top_note", ""), 48, allow_empty=True)
                    or not _bounded_str(item.get("bottom_note", ""), 48, allow_empty=True)
                    or not _bounded_str(item.get("wait_label", ""), 40, allow_empty=True)
                ):
                    return None
                ws = item.get("wait_start_sec")
                if ws is not None and not _finite_num(ws):
                    return None
        for edge in band["edges"]:
            if (
                not isinstance(edge, dict)
                or not _bounded_str(edge.get("from"), 64)
                or not _bounded_str(edge.get("to"), 64)
            ):
                return None

    for conn in connectors:
        if (
            not isinstance(conn, dict)
            or not _bounded_str(conn.get("label"), 48)
            or not _finite_num(conn.get("ref_sec"))
            or not _finite_num(conn.get("cur_sec"))
        ):
            return None
        delta_raw = conn.get("delta_sec")
        if delta_raw is not None and not _finite_num(delta_raw):
            return None
        for id_key in ("ref_item_id", "cur_item_id"):
            id_val = conn.get(id_key)
            if id_val is not None and not _bounded_str(id_val, 64, allow_empty=True):
                return None

    def x_of(sec: float) -> float:
        ratio = (sec - min_sec) / span_sec
        clamped = max(0.0, min(1.0, ratio))
        return round(PLOT_X0 + clamped * PLOT_W, 2)

    header_h = 125
    band_hdr_h = 32
    lane_h = 72
    band_pad_bottom = 12
    middle_gap_h = 72 if connectors else 32

    ref_band, cur_band = bands[0], bands[1]
    ref_y0 = float(header_h)
    ref_h = float(band_hdr_h + len(ref_band["lanes"]) * lane_h + band_pad_bottom)
    cur_y0 = ref_y0 + ref_h + middle_gap_h
    cur_h = float(band_hdr_h + len(cur_band["lanes"]) * lane_h + band_pad_bottom)
    total_h = int(cur_y0 + cur_h + 22)

    els: list[str] = [
        "<defs>"
        '<marker id="dag-arr-slate" viewBox="0 0 10 10" refX="8" refY="5" '
        'markerWidth="5.5" markerHeight="5.5" orient="auto-start-reverse">'
        '<path d="M 0 1.5 L 8.5 5 L 0 8.5 z" fill="#64748b"/></marker>'
        '<marker id="dag-arr-amber" viewBox="0 0 10 10" refX="8" refY="5" '
        'markerWidth="5.5" markerHeight="5.5" orient="auto-start-reverse">'
        '<path d="M 0 1.5 L 8.5 5 L 0 8.5 z" fill="#d97706"/></marker>'
        '<marker id="dag-arr-red" viewBox="0 0 10 10" refX="8" refY="5" '
        'markerWidth="5.5" markerHeight="5.5" orient="auto-start-reverse">'
        '<path d="M 0 1.5 L 8.5 5 L 0 8.5 z" fill="#dc2626"/></marker>'
        "</defs>"
    ]

    # Reserve a full row for the legend so long mixed-language task names fit.
    legend_items = (
        ("#ef4444", "变慢 / 新增依赖阻塞"),
        ("#f59e0b", "汇合门 / 定时空档"),
        ("#3b82f6", "耗时持平主干"),
        ("#64748b", "常规前置链"),
    )
    lx = 28.0
    for color, ltext in legend_items:
        els.append(
            f'<rect x="{lx:.1f}" y="76" width="11" height="11" rx="2.5" fill="{color}"/>'
            f'<text x="{lx + 16:.1f}" y="85.5" font-size="11.5" fill="#475569" '
            f'font-weight="500">{_xml(ltext)}</text>'
        )
        lx += 24.0 + _est_text_px(ltext, 11.5)

    # Band container backgrounds.
    els.append(
        f'<rect x="20" y="{ref_y0:.1f}" width="{WIDTH - 40}" height="{ref_h:.1f}" '
        'rx="10" fill="#f5f9ff" stroke="#bfdbfe" stroke-width="1.2"/>'
    )
    els.append(
        f'<rect x="20" y="{cur_y0:.1f}" width="{WIDTH - 40}" height="{cur_h:.1f}" '
        'rx="10" fill="#fff7f7" stroke="#fecaca" stroke-width="1.2"/>'
    )

    # Shared time axis ticks + vertical dashed gridlines.
    grid_bottom = cur_y0 + cur_h
    for tick in ticks:
        tx = x_of(float(tick["sec"]))
        els.append(
            f'<line x1="{tx:.2f}" y1="{ref_y0 - 4:.1f}" x2="{tx:.2f}" y2="{grid_bottom:.1f}" '
            'stroke="#e2e8f0" stroke-width="1" stroke-dasharray="2 4"/>'
            f'<text x="{tx:.2f}" y="{ref_y0 - 10:.1f}" font-size="11.5" fill="#64748b" '
            f'text-anchor="middle">{_xml(tick["label"])}</text>'
        )

    item_anchors: dict[str, dict[str, float | str]] = {}

    def _draw_band(band: dict[str, Any], y0: float) -> None:
        is_ref = band["role"] == "reference"
        hdr_color = "#1d4ed8" if is_ref else "#dc2626"
        sub_color = "#3b82f6" if is_ref else "#ef4444"
        band_title = f"{band['label']}  ({band['sublabel']})"
        els.append(
            f'<text x="32" y="{y0 + 21:.1f}" font-size="12.5" font-weight="700" '
            f'fill="{hdr_color}">{_xml(band["label"])}</text>'
            f'<text x="{38 + _est_text_px(str(band["label"]), 12.5):.1f}" y="{y0 + 21:.1f}" '
            f'font-size="11.5" font-weight="500" fill="{sub_color}">'
            f"({_xml(band['sublabel'])})</text>"
        )
        _ = band_title

        edge_layer = len(els)
        for l_idx, lane in enumerate(band["lanes"]):
            ly_top = y0 + band_hdr_h + l_idx * lane_h
            bar_y = ly_top + 22.0
            bar_h = 24.0
            bar_mid_y = bar_y + bar_h / 2.0

            if l_idx > 0:
                els.append(
                    f'<line x1="30" y1="{ly_top:.1f}" x2="{WIDTH - 30}" y2="{ly_top:.1f}" '
                    'stroke="#e2e8f0" stroke-opacity="0.65" stroke-width="1"/>'
                )

            lane_lbl_color = (
                "#dc2626"
                if lane.get("highlight")
                else ("#1e293b" if "主干" in str(lane["label"]) else "#475569")
            )
            lane_lbl_weight = (
                "700" if (lane.get("highlight") or "主干" in str(lane["label"])) else "500"
            )
            els.append(
                f'<text x="32" y="{bar_mid_y + 4:.1f}" font-size="12" '
                f'font-weight="{lane_lbl_weight}" fill="{lane_lbl_color}">'
                f"{_xml(_short(str(lane['label']), 16))}</text>"
            )

            top_occupied: list[tuple[float, float]] = []
            bot_occupied: list[tuple[float, float]] = []

            for item in lane["items"]:
                s_sec = float(item["start_sec"])
                e_sec = max(s_sec, float(item["end_sec"]))
                x_start = x_of(s_sec)
                x_end_raw = x_of(e_sec)
                bar_w = max(4.0, x_end_raw - x_start)
                if x_start + bar_w > PLOT_X1 + 8.0:
                    x_start = max(PLOT_X0, PLOT_X1 + 8.0 - bar_w)
                x_end = x_start + bar_w
                x_center = x_start + bar_w / 2.0

                # Optional pre-execution wait dashed box (TriggerTime gate or queue/rerun).
                ws_raw = item.get("wait_start_sec")
                w_label = str(item.get("wait_label") or "").strip()
                left_entry_x = x_start
                if ws_raw is not None and float(ws_raw) < s_sec - 0.5:
                    wx0 = x_of(float(ws_raw))
                    ww = max(14.0, x_start - wx0)
                    wx0 = max(PLOT_X0, x_start - ww)
                    if x_start - wx0 >= 8.0:
                        left_entry_x = wx0
                        is_trig = item.get("wait_kind") == "trigger_gate"
                        w_fill = "#fef3c7" if is_trig else "#fee2e2"
                        w_stroke = "#f59e0b" if is_trig else "#ef4444"
                        w_txt_color = "#b45309" if is_trig else "#dc2626"
                        els.append(
                            f'<rect x="{wx0:.2f}" y="{bar_y + 2:.1f}" '
                            f'width="{x_start - wx0:.2f}" height="{bar_h - 4:.1f}" rx="4" '
                            f'fill="{w_fill}" stroke="{w_stroke}" stroke-width="1.2" '
                            'stroke-dasharray="4 3"/>'
                        )
                        if w_label:
                            w_short = _short(w_label, 26)
                            w_px = _est_text_px(w_short, 10.5)
                            w_cx = wx0 + (x_start - wx0) / 2.0
                            placed_wx = _place_non_overlapping(w_cx, w_px, top_occupied)
                            if placed_wx is not None:
                                els.append(
                                    f'<text x="{placed_wx:.2f}" y="{bar_y - 5:.1f}" '
                                    f'font-size="10.5" font-weight="600" fill="{w_txt_color}" '
                                    f'text-anchor="middle">{_xml(w_short)}</text>'
                                )

                cat = str(item["category"])
                fill_c, stroke_c, in_txt_c, note_c = _CATEGORY_STYLES[cat]
                dash_attr = ' stroke-dasharray="4 3"' if cat == "not_run" else ""
                els.append(
                    f'<rect x="{x_start:.2f}" y="{bar_y:.1f}" width="{bar_w:.2f}" '
                    f'height="{bar_h:.1f}" rx="5" fill="{fill_c}" stroke="{stroke_c}" '
                    f'stroke-width="1.2"{dash_attr}/>'
                )

                lbl_text = _short(str(item["label"]), 26)
                lbl_px = _est_text_px(lbl_text, 11.0)
                if bar_w >= lbl_px + 12.0:
                    els.append(
                        f'<text x="{x_center:.2f}" y="{bar_mid_y + 4:.1f}" font-size="11" '
                        f'font-weight="600" fill="{in_txt_c}" text-anchor="middle">'
                        f"{_xml(lbl_text)}</text>"
                    )
                else:
                    placed_top = _place_non_overlapping(x_center, lbl_px, top_occupied)
                    if placed_top is not None:
                        top_c = note_c if cat in ("slow", "gate") else "#334155"
                        els.append(
                            f'<text x="{placed_top:.2f}" y="{bar_y - 5:.1f}" font-size="10.5" '
                            f'font-weight="600" fill="{top_c}" text-anchor="middle">'
                            f"{_xml(lbl_text)}</text>"
                        )

                top_note = _short(str(item.get("top_note") or "").strip(), 26)
                if top_note:
                    tn_px = _est_text_px(top_note, 10.5)
                    placed_tn = _place_non_overlapping(x_center, tn_px, top_occupied)
                    if placed_tn is not None:
                        els.append(
                            f'<text x="{placed_tn:.2f}" y="{bar_y - 5:.1f}" font-size="10.5" '
                            f'font-weight="600" fill="{note_c}" text-anchor="middle">'
                            f"{_xml(top_note)}</text>"
                        )

                bot_note = _short(str(item.get("bottom_note") or "").strip(), 34)
                if bot_note:
                    bn_px = _est_text_px(bot_note, 10.5)
                    placed_bn = _place_non_overlapping(x_center, bn_px, bot_occupied)
                    if placed_bn is not None:
                        bn_weight = "700" if cat in ("slow", "gate") else "500"
                        els.append(
                            f'<text x="{placed_bn:.2f}" y="{bar_y + bar_h + 14:.1f}" '
                            f'font-size="10.5" font-weight="{bn_weight}" fill="{note_c}" '
                            f'text-anchor="middle">{_xml(bot_note)}</text>'
                        )

                item_anchors[str(item["id"])] = {
                    "left_x": left_entry_x,
                    "bar_x": x_start,
                    "right_x": x_end,
                    "raw_end_x": x_end_raw,
                    "mid_y": bar_mid_y,
                    "top_y": bar_y,
                    "bot_y": bar_y + bar_h,
                    "category": cat,
                }

        # Place dependency lines behind task names and execution bars.
        paths = []
        for edge in band["edges"]:
            src = item_anchors.get(str(edge["from"]))
            dst = item_anchors.get(str(edge["to"]))
            if src is None or dst is None:
                continue
            x1 = float(src["right_x"])
            y1 = float(src["mid_y"])
            x2 = float(dst["left_x"])
            y2 = float(dst["mid_y"])
            edash = ' stroke-dasharray="3 3"' if edge.get("dashed") else ""
            if abs(y1 - y2) < 2.0:
                if x2 - x1 >= 7.0:
                    paths.append(
                        f'<line x1="{x1 + 1.5:.2f}" y1="{y1:.1f}" x2="{x2 - 2.5:.2f}" '
                        f'y2="{y2:.1f}" stroke="#64748b" stroke-width="1.3"{edash} '
                        'marker-end="url(#dag-arr-slate)"/>'
                    )
            else:
                src_cat = str(src["category"])
                e_color = "#dc2626" if src_cat == "slow" else "#d97706"
                arr_id = "dag-arr-red" if src_cat == "slow" else "dag-arr-amber"
                tx = float(dst["bar_x"])
                cx1 = x1 + max(12.0, (tx - x1) * 0.5)
                cx2 = tx - max(10.0, (tx - x1) * 0.35)
                paths.append(
                    f'<path d="M {x1 + 1:.2f} {y1:.1f} C {cx1:.2f} {y1:.1f}, '
                    f'{cx2:.2f} {y2:.1f}, {tx - 2:.2f} {y2:.1f}" fill="none" '
                    f'stroke="{e_color}" stroke-width="1.4"{edash} '
                    f'marker-end="url(#{arr_id})"/>'
                )

        els[edge_layer:edge_layer] = paths

    _draw_band(ref_band, ref_y0)
    _draw_band(cur_band, cur_y0)

    # Vertical SLA or Reference Finish dashed line spanning both bands.
    if sla_marker is not None:
        sx = x_of(float(sla_marker["sec"]))
        is_sla = sla_marker["style"] == "sla"
        line_c = "#dc2626" if is_sla else "#475569"
        pill_bg = "#fef2f2" if is_sla else "#f1f5f9"
        pill_bd = "#fca5a5" if is_sla else "#cbd5e1"
        s_label = _short(str(sla_marker["label"]), 26)
        s_w = _est_text_px(s_label, 11.0) + 14.0
        px = max(PLOT_X0 + 2.0, min(PLOT_X1 - s_w - 2.0, sx - s_w - 5.0))
        els.append(
            f'<line x1="{sx:.2f}" y1="{ref_y0 + 2:.1f}" x2="{sx:.2f}" '
            f'y2="{cur_y0 + cur_h - 2:.1f}" stroke="{line_c}" stroke-width="1.7" '
            'stroke-dasharray="6 4"/>'
            f'<rect x="{px:.2f}" y="{ref_y0 + 7:.1f}" width="{s_w:.2f}" height="19" '
            f'rx="4" fill="{pill_bg}" stroke="{pill_bd}" stroke-width="1"/>'
            f'<text x="{px + s_w / 2.0:.2f}" y="{ref_y0 + 20:.1f}" font-size="11" '
            f'font-weight="700" fill="{line_c}" text-anchor="middle">'
            f"{_xml(s_label)}</text>"
        )

    # Cross-band gate & terminal drift dashed connectors + middle gap callout pills.
    gap_y_top = ref_y0 + ref_h
    gap_y_bot = cur_y0
    gap_row_occupied: list[list[tuple[float, float]]] = [[], []]
    for conn in connectors:
        r_anc = item_anchors.get(str(conn.get("ref_item_id") or ""))
        c_anc = item_anchors.get(str(conn.get("cur_item_id") or ""))
        x1 = float(r_anc["right_x"]) if r_anc else x_of(float(conn["ref_sec"]))
        y1 = float(r_anc["bot_y"]) if r_anc else gap_y_top
        x2 = float(c_anc["right_x"]) if c_anc else x_of(float(conn["cur_sec"]))
        y2 = float(c_anc["top_y"]) if c_anc else gap_y_bot
        ym = (gap_y_top + gap_y_bot) / 2.0

        d_raw = conn.get("delta_sec")
        delta_val = float(d_raw) if d_raw is not None else 0.0
        c_stroke = (
            "#d97706" if delta_val >= 5.0 else ("#059669" if delta_val <= -5.0 else "#64748b")
        )
        p_bg = "#fffbeb" if delta_val >= 5.0 else ("#ecfdf5" if delta_val <= -5.0 else "#f8fafc")
        p_bd = "#fcd34d" if delta_val >= 5.0 else ("#6ee7b7" if delta_val <= -5.0 else "#cbd5e1")
        p_txt = "#b45309" if delta_val >= 5.0 else ("#047857" if delta_val <= -5.0 else "#475569")

        els.append(
            f'<path d="M {x1:.2f} {y1:.1f} C {x1:.2f} {ym:.1f}, {x2:.2f} {ym:.1f}, '
            f'{x2:.2f} {y2:.1f}" fill="none" stroke="{c_stroke}" stroke-width="1.6" '
            'stroke-dasharray="5 4"/>'
        )

        clbl = _short(str(conn["label"]), 30)
        cw = _est_text_px(clbl, 11.0) + 16.0
        mid_x = (x1 + x2) / 2.0
        placed_cx = _place_non_overlapping(mid_x, cw, gap_row_occupied[0])
        pill_y = gap_y_top + 13.0
        if placed_cx is None:
            placed_cx = _place_non_overlapping(mid_x, cw, gap_row_occupied[1])
            pill_y = gap_y_top + 38.0
        if placed_cx is not None:
            els.append(
                f'<rect x="{placed_cx - cw / 2.0:.2f}" y="{pill_y:.1f}" width="{cw:.2f}" '
                f'height="21" rx="10" fill="{p_bg}" stroke="{p_bd}" stroke-width="1.1"/>'
                f'<text x="{placed_cx:.2f}" y="{pill_y + 14.2:.1f}" font-size="11" '
                f'font-weight="700" fill="{p_txt}" text-anchor="middle">'
                f"{_xml(clbl)}</text>"
            )

    clean_title = _short(str(title), 72)
    clean_sub = _short(str(subtitle), 120)
    svg_doc = (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {total_h}" role="img">'
        f"<title>{_xml(clean_title)}</title><desc>{_xml(clean_sub)}</desc>"
        f'<rect x="1" y="1" width="{WIDTH - 2}" height="{total_h - 2}" rx="16" '
        'fill="#ffffff" stroke="#dbe4f0" stroke-width="1.2"/>'
        "<g font-family=\"system-ui, -apple-system, 'PingFang SC', 'Microsoft YaHei', sans-serif\">"
        f'<text x="28" y="34" font-size="19" font-weight="700" fill="#18243c">'
        f"{_xml(clean_title)}</text>"
        f'<text x="28" y="57" font-size="12.5" font-weight="400" fill="#64748b">'
        f"{_xml(clean_sub)}</text>"
        f"{''.join(els)}</g></svg>"
    ).encode()
    return clean_title, svg_doc

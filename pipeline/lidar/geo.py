"""Pure-Python + NumPy geospatial utilities for Web Mercator, UTM, AK Albers, and polygon clipping.

Works with zero native GDAL/PROJ/Shapely dependencies on Windows and Linux,
with automatic Shapely fast-path acceleration when installed.
"""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Iterable, Optional

import numpy as np

EARTH_RADIUS_M = 6378137.0
HALF_WORLD_M = math.pi * EARTH_RADIUS_M  # 20037508.342789244
MAX_MERC_LAT = 85.0511287798066

# GRS80 ellipsoid (NAD83 / EPSG:4269, EPSG:269xx, EPSG:3338)
GRS80_A = 6378137.0
GRS80_F = 1.0 / 298.257222101
GRS80_E2 = 2.0 * GRS80_F - GRS80_F * GRS80_F
GRS80_EP2 = GRS80_E2 / (1.0 - GRS80_E2)


def lon2x(lon: float, z: int) -> int:
    n = 1 << z
    clamped = max(-180.0, min(180.0 - 1e-12, float(lon)))
    return max(0, min(n - 1, int(math.floor(((clamped + 180.0) / 360.0) * n))))


def lat2y(lat: float, z: int) -> int:
    n = 1 << z
    clamped = max(-MAX_MERC_LAT, min(MAX_MERC_LAT, float(lat)))
    rad = math.radians(clamped)
    y = int(math.floor((1.0 - math.log(math.tan(rad) + 1.0 / math.cos(rad)) / math.pi) / 2.0 * n))
    return max(0, min(n - 1, y))


def tile_bbox_ll(z: int, x: int, y: int) -> tuple[float, float, float, float]:
    """Return (west, south, east, north) in EPSG:4326 for slippy XYZ tile."""
    n = float(1 << z)
    w = (x / n) * 360.0 - 180.0
    e = ((x + 1) / n) * 360.0 - 180.0
    no = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * y / n))))
    so = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * (y + 1) / n))))
    return (w, so, e, no)


def tile_bounds_3857(z: int, x: int, y: int) -> tuple[float, float, float, float]:
    """Return (xmin, ymin, xmax, ymax) in EPSG:3857 meters for slippy XYZ tile."""
    span = (2.0 * HALF_WORLD_M) / float(1 << z)
    xmin = -HALF_WORLD_M + x * span
    xmax = xmin + span
    ymax = HALF_WORLD_M - y * span
    ymin = ymax - span
    return (xmin, ymin, xmax, ymax)


def tile_pixel_res_m(z: int, lat_deg: float, tile_pixels: int = 512) -> float:
    """Ground resolution in meters/pixel for a tile of width `tile_pixels` at zoom z."""
    circ = 2.0 * HALF_WORLD_M
    return (circ * max(0.05, math.cos(math.radians(lat_deg)))) / float(tile_pixels * (1 << z))


def bboxes_intersect(
    a: tuple[float, float, float, float] | list[float],
    b: tuple[float, float, float, float] | list[float],
) -> bool:
    if a[0] <= a[2] and b[0] <= b[2] and -180.0 <= a[0] and a[2] <= 180.0 and -180.0 <= b[0] and b[2] <= 180.0:
        return a[0] < b[2] and a[2] > b[0] and a[1] < b[3] and a[3] > b[1]
    boxes_a = split_antimeridian_bboxes(a)
    boxes_b = split_antimeridian_bboxes(b)
    for pa in boxes_a:
        for pb in boxes_b:
            if pa[0] < pb[2] and pa[2] > pb[0] and pa[1] < pb[3] and pa[3] > pb[1]:
                return True
    return False


def intersect_bboxes(
    a: tuple[float, float, float, float] | list[float],
    b: tuple[float, float, float, float] | list[float],
) -> Optional[tuple[float, float, float, float]]:
    w = max(a[0], b[0])
    s = max(a[1], b[1])
    e = min(a[2], b[2])
    n = min(a[3], b[3])
    if w >= e or s >= n:
        return None
    return (w, s, e, n)


def parse_block_key(block_key: str) -> tuple[int, int, int]:
    """Parse '6-x-y', '7-x-y', or '8-x-y' and REJECT z9+ per engine.html demHdMap rule."""
    parts = block_key.strip().split("-")
    if len(parts) != 3:
        raise ValueError(f"Invalid block key {block_key!r}: expected 'z-x-y'")
    bz, bx, by = int(parts[0]), int(parts[1]), int(parts[2])
    if bz not in (6, 7, 8):
        raise ValueError(
            f"Unsupported terrain_hd block zoom z={bz} in {block_key!r}: "
            "engine.html demHdMap ONLY indexes z6, z7, and z8 (NEVER z9!)"
        )
    limit = 1 << bz
    if not (0 <= bx < limit and 0 <= by < limit):
        raise ValueError(f"Block coordinates out of range for z{bz}: {block_key!r}")
    return (bz, bx, by)


def block_to_z6_parent(bz: int, bx: int, by: int) -> tuple[int, int]:
    """Map a z6/z7/z8 block to its Mapterhorn 6-x-y parent tile coordinates."""
    if bz not in (6, 7, 8):
        raise ValueError(f"Expected bz in (6, 7, 8), got {bz}")
    shift = bz - 6
    return (bx >> shift, by >> shift)


def z7_to_z8_children(cx: int, cy: int) -> list[tuple[int, int, int]]:
    """Return the 4 z8 child block tuples (8, sx, sy) for a z7 block."""
    out: list[tuple[int, int, int]] = []
    for dy in (0, 1):
        for dx in (0, 1):
            out.append((8, cx * 2 + dx, cy * 2 + dy))
    return out


def split_antimeridian_bboxes(
    bbox: list[float] | tuple[float, float, float, float],
    antimeridian_bbox: Optional[list[float] | tuple[float, float, float, float]] = None,
) -> list[tuple[float, float, float, float]]:
    """Normalize state bbox (plus optional Alaska antimeridianBbox) into clean EPSG:4326 boxes."""
    boxes: list[tuple[float, float, float, float]] = []
    w, s, e, n = map(float, bbox)
    if w > e:
        boxes.append((w, s, 179.9999, n))
        boxes.append((-179.9999, s, e, n))
    elif w < -180.0:
        boxes.append((w + 360.0, s, 179.9999, n))
        boxes.append((-179.9999, s, min(179.9999, e), n))
    elif e > 180.0:
        boxes.append((max(-179.9999, w), s, 179.9999, n))
        boxes.append((-179.9999, s, e - 360.0, n))
    else:
        boxes.append((w, s, e, n))
    if antimeridian_bbox is not None:
        aw, as_, ae, an = map(float, antimeridian_bbox)
        if aw < ae and as_ < an:
            boxes.append((aw, as_, ae, an))
    return boxes


# ---------------------------------------------------------------------------
# Vectorized Coordinate Transforms (NumPy, <0.5 mm accuracy on GRS80/WGS84)
# ---------------------------------------------------------------------------

def tile_grid_lonlat(z: int, x: int, y: int, size: int = 512) -> tuple[np.ndarray, np.ndarray]:
    """Return 2D (lon_deg, lat_deg) pixel-center grids of shape (size, size) for Web Mercator tile."""
    xmin, ymin, xmax, ymax = tile_bounds_3857(z, x, y)
    xs = np.linspace(xmin + 0.5 * (xmax - xmin) / size, xmax - 0.5 * (xmax - xmin) / size, size, dtype=np.float64)
    ys = np.linspace(ymax - 0.5 * (ymax - ymin) / size, ymin + 0.5 * (ymax - ymin) / size, size, dtype=np.float64)
    lon_1d = (xs / EARTH_RADIUS_M) * (180.0 / math.pi)
    lat_1d = np.degrees(2.0 * np.arctan(np.exp(ys / EARTH_RADIUS_M)) - 0.5 * math.pi)
    lon_2d, lat_2d = np.meshgrid(lon_1d, lat_1d)
    return lon_2d, lat_2d


def lonlat_to_utm(
    lon_deg: np.ndarray,
    lat_deg: np.ndarray,
    zone: int,
    south: bool = False,
) -> tuple[np.ndarray, np.ndarray]:
    """Vectorized EPSG:4269/4326 -> UTM (EPSG:269xx / 326xx) in meters (Snyder / GRS80)."""
    a = GRS80_A
    e2 = GRS80_E2
    ep2 = GRS80_EP2
    k0 = 0.9996
    lon0 = math.radians((zone - 1) * 6.0 - 180.0 + 3.0)

    phi = np.radians(lat_deg)
    lam = np.radians(lon_deg)

    sin_phi = np.sin(phi)
    cos_phi = np.cos(phi)
    tan_phi = np.tan(phi)

    N = a / np.sqrt(1.0 - e2 * sin_phi * sin_phi)
    T = tan_phi * tan_phi
    C = ep2 * cos_phi * cos_phi
    dlon = (lam - lon0 + math.pi) % (2.0 * math.pi) - math.pi
    A = cos_phi * dlon

    e4 = e2 * e2
    e6 = e4 * e2
    M = a * (
        (1.0 - e2 / 4.0 - 3.0 * e4 / 64.0 - 5.0 * e6 / 256.0) * phi
        - (3.0 * e2 / 8.0 + 3.0 * e4 / 32.0 + 45.0 * e6 / 1024.0) * np.sin(2.0 * phi)
        + (15.0 * e4 / 256.0 + 45.0 * e6 / 1024.0) * np.sin(4.0 * phi)
        - (35.0 * e6 / 3072.0) * np.sin(6.0 * phi)
    )

    A2 = A * A
    A3 = A2 * A
    A4 = A2 * A2
    A5 = A4 * A
    A6 = A4 * A2

    easting = 500000.0 + k0 * N * (
        A
        + (1.0 - T + C) * A3 / 6.0
        + (5.0 - 18.0 * T + T * T + 72.0 * C - 58.0 * ep2) * A5 / 120.0
    )
    northing = k0 * (
        M
        + N * tan_phi * (
            A2 / 2.0
            + (5.0 - T + 9.0 * C + 4.0 * C * C) * A4 / 24.0
            + (61.0 - 58.0 * T + T * T + 600.0 * C - 330.0 * ep2) * A6 / 720.0
        )
    )
    if south:
        northing = northing + 10000000.0
    return easting, northing


def lonlat_to_alaska_albers(lon_deg: np.ndarray, lat_deg: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Vectorized EPSG:4269/4326 -> NAD83 / Alaska Albers (EPSG:3338) in meters."""
    a = GRS80_A
    e2 = GRS80_E2
    e = math.sqrt(e2)
    phi1 = math.radians(55.0)
    phi2 = math.radians(65.0)
    phi0 = math.radians(50.0)
    lam0 = math.radians(-154.0)

    def _m(p: float) -> float:
        return math.cos(p) / math.sqrt(1.0 - e2 * math.sin(p) ** 2)

    def _q_scalar(p: float) -> float:
        sp = math.sin(p)
        return (1.0 - e2) * (sp / (1.0 - e2 * sp * sp) - (1.0 / (2.0 * e)) * math.log((1.0 - e * sp) / (1.0 + e * sp)))

    def _q_arr(p: np.ndarray) -> np.ndarray:
        sp = np.sin(p)
        return (1.0 - e2) * (sp / (1.0 - e2 * sp * sp) - (1.0 / (2.0 * e)) * np.log((1.0 - e * sp) / (1.0 + e * sp)))

    m1, m2 = _m(phi1), _m(phi2)
    q0, q1, q2 = _q_scalar(phi0), _q_scalar(phi1), _q_scalar(phi2)
    n = (m1 * m1 - m2 * m2) / (q2 - q1)
    C = m1 * m1 + n * q1
    rho0 = a * math.sqrt(C - n * q0) / n

    phi = np.radians(lat_deg)
    lam = np.radians(lon_deg)
    q = _q_arr(phi)
    rho = a * np.sqrt(np.maximum(0.0, C - n * q)) / n
    dlon = (lam - lam0 + math.pi) % (2.0 * math.pi) - math.pi
    theta = n * dlon
    x = rho * np.sin(theta)
    y = rho0 - rho * np.cos(theta)
    return x, y


def utm_to_lonlat_scalar(easting: float, northing: float, zone: int, south: bool = False) -> tuple[float, float]:
    """Inverse UTM -> (lon_deg, lat_deg) for COG bounding-box calculation."""
    a = GRS80_A
    e2 = GRS80_E2
    ep2 = GRS80_EP2
    k0 = 0.9996
    e1 = (1.0 - math.sqrt(1.0 - e2)) / (1.0 + math.sqrt(1.0 - e2))
    x = easting - 500000.0
    y = northing - (10000000.0 if south else 0.0)
    M = y / k0
    e4 = e2 * e2
    e6 = e4 * e2
    mu = M / (a * (1.0 - e2 / 4.0 - 3.0 * e4 / 64.0 - 5.0 * e6 / 256.0))
    phi1 = (
        mu
        + (3.0 * e1 / 2.0 - 27.0 * (e1 ** 3) / 32.0) * math.sin(2.0 * mu)
        + (21.0 * e1 * e1 / 16.0 - 55.0 * (e1 ** 4) / 32.0) * math.sin(4.0 * mu)
        + (151.0 * (e1 ** 3) / 96.0) * math.sin(6.0 * mu)
        + (1097.0 * (e1 ** 4) / 512.0) * math.sin(8.0 * mu)
    )
    sin_p = math.sin(phi1)
    cos_p = math.cos(phi1)
    tan_p = math.tan(phi1)
    N1 = a / math.sqrt(1.0 - e2 * sin_p * sin_p)
    T1 = tan_p * tan_p
    C1 = ep2 * cos_p * cos_p
    R1 = a * (1.0 - e2) / ((1.0 - e2 * sin_p * sin_p) ** 1.5)
    D = x / (N1 * k0)
    lat = phi1 - (N1 * tan_p / R1) * (
        D * D / 2.0
        - (5.0 + 3.0 * T1 + 10.0 * C1 - 4.0 * C1 * C1 - 9.0 * ep2) * (D ** 4) / 24.0
        + (61.0 + 90.0 * T1 + 298.0 * C1 + 45.0 * T1 * T1 - 252.0 * ep2 - 3.0 * C1 * C1) * (D ** 6) / 720.0
    )
    lon0 = math.radians((zone - 1) * 6.0 - 180.0 + 3.0)
    lon = lon0 + (
        D
        - (1.0 + 2.0 * T1 + C1) * (D ** 3) / 6.0
        + (5.0 - 2.0 * C1 + 28.0 * T1 - 3.0 * C1 * C1 + 8.0 * ep2 + 24.0 * T1 * T1) * (D ** 5) / 120.0
    ) / cos_p
    lon_deg = math.degrees(lon)
    if lon_deg < -180.0 or lon_deg > 180.0:
        lon_deg = ((lon_deg + 180.0) % 360.0) - 180.0
    return (lon_deg, math.degrees(lat))


def alaska_albers_to_lonlat_scalar(x: float, y: float) -> tuple[float, float]:
    """Inverse EPSG:3338 Alaska Albers -> (lon_deg, lat_deg) for COG bounding boxes."""
    a = GRS80_A
    e2 = GRS80_E2
    e = math.sqrt(e2)
    phi1 = math.radians(55.0)
    phi2 = math.radians(65.0)
    phi0 = math.radians(50.0)
    lam0 = math.radians(-154.0)

    def _m(p: float) -> float:
        return math.cos(p) / math.sqrt(1.0 - e2 * math.sin(p) ** 2)

    def _q(p: float) -> float:
        sp = math.sin(p)
        return (1.0 - e2) * (sp / (1.0 - e2 * sp * sp) - (1.0 / (2.0 * e)) * math.log((1.0 - e * sp) / (1.0 + e * sp)))

    m1, m2 = _m(phi1), _m(phi2)
    q0, q1, q2 = _q(phi0), _q(phi1), _q(phi2)
    n = (m1 * m1 - m2 * m2) / (q2 - q1)
    C = m1 * m1 + n * q1
    rho0 = a * math.sqrt(C - n * q0) / n

    rho = math.hypot(x, rho0 - y)
    theta = math.atan2(x, rho0 - y)
    q = (C - (rho * n / a) ** 2) / n
    phi = math.asin(max(-1.0, min(1.0, q / 2.0)))
    for _ in range(6):
        sp = math.sin(phi)
        cp = math.cos(phi)
        denom = 1.0 - e2 * sp * sp
        delta = ((denom * denom) / (2.0 * cp)) * (
            q / (1.0 - e2) - sp / denom + (1.0 / (2.0 * e)) * math.log((1.0 - e * sp) / (1.0 + e * sp))
        )
        phi += delta
        if abs(delta) < 1e-11:
            break
    lon = lam0 + theta / n
    lon_deg = math.degrees(lon)
    if lon_deg < -180.0 or lon_deg > 180.0:
        lon_deg = ((lon_deg + 180.0) % 360.0) - 180.0
    return (lon_deg, math.degrees(phi))


# ---------------------------------------------------------------------------
# Pure-Python GeoJSON Polygon Clipper (with automatic Shapely fast-path)
# ---------------------------------------------------------------------------

def _point_in_ring(px: float, py: float, ring: list[tuple[float, float]]) -> bool:
    inside = False
    n = len(ring)
    if n < 3:
        return False
    x1, y1 = ring[0]
    for i in range(1, n):
        x2, y2 = ring[i]
        if (y1 > py) != (y2 > py):
            x_int = (x2 - x1) * (py - y1) / (y2 - y1) + x1
            if px < x_int:
                inside = not inside
        x1, y1 = x2, y2
    return inside


def _segments_intersect(
    ax: float, ay: float, bx: float, by: float,
    cx: float, cy: float, dx: float, dy: float,
) -> bool:
    def _ccw(p1x: float, p1y: float, p2x: float, p2y: float, p3x: float, p3y: float) -> float:
        return (p3y - p1y) * (p2x - p1x) - (p2y - p1y) * (p3x - p1x)

    d1 = _ccw(cx, cy, dx, dy, ax, ay)
    d2 = _ccw(cx, cy, dx, dy, bx, by)
    d3 = _ccw(ax, ay, bx, by, cx, cy)
    d4 = _ccw(ax, ay, bx, by, dx, dy)
    return ((d1 > 0 and d2 < 0) or (d1 < 0 and d2 > 0)) and ((d3 > 0 and d4 < 0) or (d3 < 0 and d4 > 0))


class PolygonClipper:
    """Fast tile-bbox intersection clipper from GeoJSON Feature/FeatureCollection or bbox list."""

    def __init__(
        self,
        bboxes: list[tuple[float, float, float, float]],
        geojson_obj: Optional[dict] = None,
    ) -> None:
        self.bboxes = [tuple(map(float, b)) for b in bboxes]
        self._shapely_prep = None
        self._shapely_box = None
        self._polygons: list[tuple[tuple[float, float, float, float], list[tuple[float, float]]]] = []

        if geojson_obj is not None:
            self._load_geojson(geojson_obj)

    @classmethod
    def from_file(
        cls,
        geojson_path: Path | str,
        fallback_bboxes: Optional[list[tuple[float, float, float, float]]] = None,
    ) -> "PolygonClipper":
        data = json.loads(Path(geojson_path).read_text(encoding="utf-8"))
        clipper = cls(fallback_bboxes or [], geojson_obj=data)
        if not clipper.bboxes and clipper._polygons:
            ws = [p[0][0] for p in clipper._polygons]
            ss = [p[0][1] for p in clipper._polygons]
            es = [p[0][2] for p in clipper._polygons]
            ns = [p[0][3] for p in clipper._polygons]
            clipper.bboxes = [(min(ws), min(ss), max(es), max(ns))]
        return clipper

    def _load_geojson(self, obj: dict) -> None:
        geoms: list[dict] = []
        gtype = obj.get("type")
        if gtype == "FeatureCollection":
            for feat in obj.get("features") or []:
                g = (feat or {}).get("geometry")
                if g:
                    geoms.append(g)
        elif gtype == "Feature":
            if obj.get("geometry"):
                geoms.append(obj["geometry"])
        elif gtype in ("Polygon", "MultiPolygon"):
            geoms.append(obj)

        if not geoms:
            return

        # Try shapely fast-path if installed
        try:
            from shapely.geometry import box as shp_box, shape as shp_shape
            from shapely.ops import unary_union
            from shapely.prepared import prep as shp_prep

            merged = unary_union([shp_shape(g) for g in geoms])
            self._shapely_prep = shp_prep(merged)
            self._shapely_box = shp_box
        except ImportError:
            pass

        # Always extract outer rings for pure-Python fallback & bbox summary
        for g in geoms:
            gt = g.get("type")
            polys = [g.get("coordinates") or []] if gt == "Polygon" else (g.get("coordinates") or [] if gt == "MultiPolygon" else [])
            for poly in polys:
                if not poly or not poly[0]:
                    continue
                ring = [(float(pt[0]), float(pt[1])) for pt in poly[0]]
                if ring[0] != ring[-1]:
                    ring.append(ring[0])
                xs = [p[0] for p in ring]
                ys = [p[1] for p in ring]
                self._polygons.append(((min(xs), min(ys), max(xs), max(ys)), ring))

    def intersects_bbox(self, bbox: tuple[float, float, float, float]) -> bool:
        if self._shapely_prep is not None and self._shapely_box is not None:
            return bool(self._shapely_prep.intersects(self._shapely_box(*bbox)))

        if not self._polygons:
            return any(bboxes_intersect(bbox, b) for b in self.bboxes)

        w, s, e, n = bbox
        corners = ((w, s), (e, s), (e, n), (w, n), (0.5 * (w + e), 0.5 * (s + n)))
        edges = ((w, s, e, s), (e, s, e, n), (e, n, w, n), (w, n, w, s))

        for pbbox, ring in self._polygons:
            if not bboxes_intersect(bbox, pbbox):
                continue
            # 1. Any polygon vertex inside tile bbox?
            for rx, ry in ring:
                if w <= rx <= e and s <= ry <= n:
                    return True
            # 2. Any tile corner/center inside polygon ring?
            for cx, cy in corners:
                if _point_in_ring(cx, cy, ring):
                    return True
            # 3. Any polygon edge crosses any tile bbox edge?
            for i in range(len(ring) - 1):
                x1, y1 = ring[i]
                x2, y2 = ring[i + 1]
                if max(x1, x2) < w or min(x1, x2) > e or max(y1, y2) < s or min(y1, y2) > n:
                    continue
                for ex1, ey1, ex2, ey2 in edges:
                    if _segments_intersect(x1, y1, x2, y2, ex1, ey1, ex2, ey2):
                        return True
        return False

    def intersects_tile(self, z: int, x: int, y: int) -> bool:
        return self.intersects_bbox(tile_bbox_ll(z, x, y))


def enumerate_z7_blocks(
    bboxes: Iterable[tuple[float, float, float, float]],
    clipper: Optional[PolygonClipper] = None,
) -> list[tuple[int, int, int]]:
    """Return sorted unique (7, cx, cy) blocks intersecting the target bboxes / polygon."""
    seen: set[tuple[int, int, int]] = set()
    eps = 1e-5
    for w, s, e, n in bboxes:
        x1, x2 = lon2x(w + eps, 7), lon2x(e - eps, 7)
        y1, y2 = lat2y(n - eps, 7), lat2y(s + eps, 7)
        for cy in range(y1, y2 + 1):
            for cx in range(x1, x2 + 1):
                tb = tile_bbox_ll(7, cx, cy)
                if not bboxes_intersect(tb, (w, s, e, n)):
                    continue
                if clipper is not None and not clipper.intersects_bbox(tb):
                    continue
                seen.add((7, cx, cy))
    return sorted(seen)

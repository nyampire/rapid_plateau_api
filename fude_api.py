"""
筆ポリゴン（農林水産省）を範囲で読み、OSM XML にする。
"""

import json
import logging
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from typing import Dict, List, Tuple

from psycopg2.extras import RealDictCursor

logger = logging.getLogger(__name__)

# PLATEAU の way は絶対値が最大で約 2.15e12、ノードは約 8.32e16 まで。
# 筆はその上に置く。way は JavaScript の安全整数 (約 9e15) に収める。
FUDE_WAY_ID_OFFSET = 10**13
FUDE_NODE_ID_OFFSET = 10**17
FUDE_MAX_RING_NODES = 10_000

# 窓口の上限。富山市で測った筆の密度（z16 のタイルで最大 218 件、99 パーセンタイル 159 件）に
# 照らして確かめ、そのまま使う。測り方と結果は README にある。
FUDE_MAX_BBOX_SPAN_DEG = 0.02
FUDE_DEFAULT_LIMIT = 2000
FUDE_MAX_LIMIT = 5000

FUDE_SOURCE_URL = 'https://opendata.fude.maff.go.jp/'


def fude_way_id(fude_id: int) -> int:
    return -(FUDE_WAY_ID_OFFSET + fude_id)


def fude_node_id(fude_id: int, index: int) -> int:
    return -(FUDE_NODE_ID_OFFSET + fude_id * FUDE_MAX_RING_NODES + index)


def get_fude_in_bbox(conn, min_lon: float, min_lat: float,
                     max_lon: float, max_lat: float, limit: int) -> List[Dict]:
    """範囲に触れる筆を id の昇順で最大 limit 件返す。

    接続の既定のカーソルが tuple でも dict でも動くよう、ここで
    RealDictCursor を明示して開く。
    """
    sql = '''
        SELECT id, polygon_uuid::text AS polygon_uuid, land_type, issue_year,
               ST_AsGeoJSON(geom, 7) AS geojson
        FROM fude_polygons
        WHERE geom && ST_MakeEnvelope(%s, %s, %s, %s, 4326)
          AND ST_Intersects(geom, ST_MakeEnvelope(%s, %s, %s, %s, 4326))
        ORDER BY id
        LIMIT %s
    '''
    box = (min_lon, min_lat, max_lon, max_lat)
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(sql, box + box + (limit,))
        fetched = cur.fetchall()
    rows = []
    for r in fetched:
        outer = json.loads(r['geojson'])['coordinates'][0]
        rows.append({
            'id': r['id'],
            'polygon_uuid': r['polygon_uuid'],
            'land_type': r['land_type'],
            'issue_year': r['issue_year'],
            'ring': [(lon, lat) for lon, lat in outer],
        })
    return rows


def _tags_for(row: Dict) -> List[Tuple[str, str]]:
    tags = [('landuse', 'farmland')]
    if row['land_type'] == 100:
        tags += [('farmland', 'paddy'), ('crop', 'rice')]
    # fude: は Rapid が筆の識別と changeset の年度に使う内部タグ。
    # OSM に送るかは別に決めるので、Rapid 側で外せるよう接頭辞を付ける。
    tags += [('fude:polygon_uuid', row['polygon_uuid']),
             ('fude:issue_year', str(row['issue_year']))]
    return tags


def _dedupe_rounded(points: List[Tuple[float, float]]) -> List[Tuple[float, float]]:
    """小数 7 桁に丸めて、直前（環の末尾は始点）と同じになる点を除く。"""
    kept = []
    last = None
    for lon, lat in points:
        key = (f'{lon:.7f}', f'{lat:.7f}')
        if key == last:
            continue
        kept.append((lon, lat))
        last = key
    while len(kept) > 1 and (f'{kept[-1][0]:.7f}', f'{kept[-1][1]:.7f}') == \
            (f'{kept[0][0]:.7f}', f'{kept[0][1]:.7f}'):
        kept.pop()
    return kept


def fude_to_osm_xml(rows: List[Dict]) -> str:
    osm = ET.Element('osm')
    osm.set('version', '0.6')
    osm.set('generator', 'osmfj-plateau-api')
    osm.set('copyright', 'MAFF Japan')
    osm.set('attribution', FUDE_SOURCE_URL)
    osm.set('license', FUDE_SOURCE_URL)

    timestamp = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    too_long = 0
    degenerate = 0
    for row in rows:
        points = row['ring'][:-1]   # 終点は始点と同じなので除く
        if len(points) >= FUDE_MAX_RING_NODES:
            too_long += 1
            continue
        points = _dedupe_rounded(points)
        if len(points) < 3:
            degenerate += 1
            continue
        node_ids = []
        for i, (lon, lat) in enumerate(points):
            nid = fude_node_id(row['id'], i)
            node_ids.append(nid)
            node = ET.SubElement(osm, 'node')
            node.set('id', str(nid))
            node.set('version', '1')
            node.set('timestamp', timestamp)
            node.set('lat', f'{lat:.7f}')
            node.set('lon', f'{lon:.7f}')
        way = ET.SubElement(osm, 'way')
        way.set('id', str(fude_way_id(row['id'])))
        way.set('version', '1')
        way.set('timestamp', timestamp)
        for nid in node_ids + node_ids[:1]:
            ET.SubElement(way, 'nd').set('ref', str(nid))
        for k, v in _tags_for(row):
            tag = ET.SubElement(way, 'tag')
            tag.set('k', k)
            tag.set('v', v)

    if degenerate:
        logger.warning(f'fude: 丸めると 3 点未満になる筆 {degenerate} 件を出さなかった')
    if too_long:
        logger.warning(f'fude: 環の点が {FUDE_MAX_RING_NODES} 以上の筆 {too_long} 件を出さなかった')
    return '<?xml version="1.0" encoding="UTF-8"?>\n' + ET.tostring(osm, encoding='unicode')

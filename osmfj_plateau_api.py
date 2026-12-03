#!/usr/bin/env python3
"""
OSMFJ Plateau MapWithAI API - PostgreSQL/PostGIS版
日本のPlateau都市データをMapWithAI/RapiD形式で配信

機能:
- PostGISによる空間検索（ST_Intersects/ST_Contains切り替え可能）
- OSM XML形式でのデータ配信
- RapiDエディタとの互換性確保
"""

from fastapi import FastAPI, HTTPException, Response
from fastapi.middleware.cors import CORSMiddleware
import psycopg2
from psycopg2.extras import RealDictCursor
import xml.etree.ElementTree as ET
import logging
import os
import uvicorn
from typing import List, Dict, Any, Optional, Callable
from datetime import datetime
import re
import hashlib

import fude_api
from plateau_coverage import CoverageManager
from plateau_height_outliers import DEFAULT_NEEDLE_HEIGHT_M
from plateau_height_warning import annotate_height_warnings

# ログ設定
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def _valid_start_date(value) -> bool:
    """True if `value` is a plausible construction year worth emitting.

    PLATEAU stores start_date as a bare 'YYYY' year. Source CityGML with a
    missing year of construction comes through as '0001' (year 1) -- a
    placeholder, not a real date, that currently affects ~11% of dated buildings.
    Emit start_date only when the leading year is 4 digits within a realistic
    range (1000 .. current year + 1); drop '0001', '0000', far-future, or
    malformed values so they never reach OSM.
    """
    if not value:
        return False
    year_str = str(value).strip()[:4]
    if not year_str.isdigit():
        return False
    year = int(year_str)
    return 1000 <= year <= datetime.now().year + 1


class OSMFJPlateauAPI:
    """Plateau建物データAPI"""

    def __init__(self, database_url: Optional[str] = None):
        if database_url is None:
            database_url = os.getenv('DATABASE_URL',
                'postgresql://osmfj_user:secure_plateau_password@localhost:5432/osmfj_plateau')
        self.database_url = database_url
        self._test_connection()

    def _test_connection(self):
        """データベース接続テスト"""
        try:
            conn = psycopg2.connect(self.database_url)
            cursor = conn.cursor()
            cursor.execute("SELECT PostGIS_Version()")
            version = cursor.fetchone()[0]
            logger.info(f"PostgreSQL/PostGIS接続成功: {version}")

            cursor.execute("""
                SELECT table_name FROM information_schema.tables
                WHERE table_schema = 'public'
                AND table_name IN ('plateau_buildings', 'plateau_building_nodes')
            """)
            tables = cursor.fetchall()
            logger.info(f"利用可能テーブル: {[table[0] for table in tables]}")
            conn.close()
        except Exception as e:
            logger.error(f"PostgreSQL接続失敗: {e}")
            raise HTTPException(status_code=500, detail=f"Database connection failed: {str(e)}")

    def get_connection(self):
        """データベース接続を取得"""
        try:
            return psycopg2.connect(self.database_url, cursor_factory=RealDictCursor)
        except Exception as e:
            logger.error(f"Database connection error: {e}")
            raise HTTPException(status_code=500, detail="Database connection failed")

    def get_buildings_in_bbox(self, min_lon: float, min_lat: float,
                             max_lon: float, max_lat: float,
                             limit: int = 1000, city: Optional[str] = None,
                             use_intersects: bool = True) -> List[Dict]:
        """
        PostGIS空間検索による建物取得

        Args:
            min_lon, min_lat, max_lon, max_lat: バウンディングボックス
            limit: 最大取得件数
            city: 市区町村フィルタ（未実装）
            use_intersects: True=ST_Intersects, False=ST_Contains(centroid)
        """
        conn = self.get_connection()
        cursor = conn.cursor()

        try:
            if use_intersects:
                spatial_condition = """
                    ST_Intersects(
                        ST_MakeEnvelope(%s, %s, %s, %s, 4326),
                        b.geom
                    )
                """
            else:
                spatial_condition = """
                    ST_Contains(
                        ST_MakeEnvelope(%s, %s, %s, %s, 4326),
                        b.centroid
                    )
                """

            # Cross-city mesh duplicate guard (Rapid#35):
            # PLATEAU は都市別配布だが標準地域メッシュは複数 city にまたがる。
            # 共有メッシュ内の建物は両方の都市の bundle で別レコードとして取り込まれて
            # おり、bbox クエリでそのまま両方返してしまうと、ユーザ画面に同じ建物が
            # 微妙に違う形状・属性で 2 重に出る。
            # ここでは「建物の centroid が source city の N03 行政界
            # (dash_city_master.boundary_geom) に含まれるレコードだけ通す」フィルタ
            # を CTE の WHERE 句に重ねる。
            #   - boundary_geom IS NULL の city（特殊データセット 13999 / 27999 など）
            #     はフィルタ対象外、従来通り全件残す。
            #   - dash_city_master に行が無い city_code もフィルタしない（LEFT JOIN）。
            # 根本的な dedup は importer 修正 + 再 import (#35) で別途実施するが、
            # 当面は本フィルタが defense-in-depth として残る想定。
            city_boundary_filter = """
                AND NOT EXISTS (
                    SELECT 1 FROM dash_city_master m
                    WHERE m.city_code = b.city_code
                      AND m.boundary_geom IS NOT NULL
                      AND NOT ST_Contains(m.boundary_geom, b.centroid)
                )
            """

            # Cross-city duplicate dedup at API output (#31).
            # 入口の city_boundary_filter を通り抜けた重複（=両 city とも boundary
            # が centroid を含む / どちらも dash_city_master 行が無い等）を出口で
            # 1 件に畳む。dedup key は同一建物の判定に必要十分な 5 タプル。
            # tiebreaker は (1) N03 boundary に centroid を含む city を優先、
            # (2) smallest city_code (deterministic) の順。
            dedup_key = """
                ROUND(ST_X(b.centroid)::numeric, 6),
                ROUND(ST_Y(b.centroid)::numeric, 6),
                COALESCE(b.height::text, ''),
                COALESCE(b.building_levels::text, ''),
                COALESCE(b.building_part, '')
            """
            dedup_tiebreaker = """
                (CASE WHEN EXISTS (
                    SELECT 1 FROM dash_city_master m
                    WHERE m.city_code = b.city_code
                      AND m.boundary_geom IS NOT NULL
                      AND ST_Contains(m.boundary_geom, b.centroid)
                ) THEN 0 ELSE 1 END),
                b.city_code
            """

            # Phase 2: bbox 内の outline / simple を取得後、それらの parts も追加で取得。
            # さらに bbox 内の orphan part (relation 無しの building:part) も併せて返す。
            # LATERAL JOIN で各 building のノードを個別に集約（GROUP BY 不要）。
            query = f"""
                -- planar_area と footprint_m2 は、高さの警告の判定に使います。
                -- 球面上の面積は、平面での面積が正で、高さが needle の下限を超えるときだけ計算します。
                -- 面積が 0 以下の輪郭では、球面上の計算が内部エラーで止まるためです。
                WITH bbox_outlines AS (
                    -- bbox 内の outline / simple (building_part IS NULL)
                    SELECT DISTINCT ON ({dedup_key})
                        b.id, b.osm_id, b.building, b.height, b.ele,
                        b.building_levels, b.name, b.addr_housenumber,
                        b.addr_street, b.start_date, b.building_material,
                        b.roof_material, b.roof_shape, b.amenity, b.shop,
                        b.tourism, b.leisure, b.landuse, b.building_part,
                        b.parent_building_id,
                        ST_AsGeoJSON(ST_PointOnSurface(b.geom))::jsonb -> 'coordinates'
                            AS representative_point,
                        ST_Area(b.geom) AS planar_area,
                        CASE WHEN b.height > {DEFAULT_NEEDLE_HEIGHT_M}
                                  AND ST_Area(b.geom) > 0
                             THEN ST_Area(b.geom::geography)
                        END AS footprint_m2,
                        COUNT(*) OVER () AS pre_dedup_count,
                        NULL::boolean AS intersects_parent,
                        FALSE AS promoted_part
                    FROM plateau_buildings b
                    WHERE {spatial_condition}
                      AND b.building_part IS NULL
                      {city_boundary_filter}
                    ORDER BY {dedup_key}, {dedup_tiebreaker}
                    LIMIT %s
                ),
                bbox_outline_geom AS (
                    -- 交差判定と包含判定に外形のジオメトリが要る。
                    -- bbox_outlines に geom を足すと UNION ALL の列が増えて
                    -- Python まで運ばれるので、判定用に別で引く。
                    SELECT bo.id, ST_MakeValid(pb.geom) AS geom
                    FROM bbox_outlines bo
                    JOIN plateau_buildings pb ON pb.id = bo.id
                ),
                related_parts AS (
                    -- 上記 outline に紐づく part (bbox 内外を問わず全て)
                    SELECT
                        b.id, b.osm_id, b.building, b.height, b.ele,
                        b.building_levels, b.name, b.addr_housenumber,
                        b.addr_street, b.start_date, b.building_material,
                        b.roof_material, b.roof_shape, b.amenity, b.shop,
                        b.tourism, b.leisure, b.landuse, b.building_part,
                        b.parent_building_id,
                        ST_AsGeoJSON(ST_PointOnSurface(b.geom))::jsonb -> 'coordinates'
                            AS representative_point,
                        ST_Area(b.geom) AS planar_area,
                        CASE WHEN b.height > {DEFAULT_NEEDLE_HEIGHT_M}
                                  AND ST_Area(b.geom) > 0
                             THEN ST_Area(b.geom::geography)
                        END AS footprint_m2,
                        0 AS pre_dedup_count,
                        ST_Intersects(ST_MakeValid(b.geom), g.geom) AS intersects_parent,
                        FALSE AS promoted_part
                    FROM plateau_buildings b
                    JOIN bbox_outline_geom g ON g.id = b.parent_building_id
                ),
                orphan_parts AS (
                    -- bbox 内で relation 無しの building:part
                    -- 独立した建物として返すので、building_part と parent_building_id は
                    -- NULL にします。WHERE と dedup_key は元の列を使います。
                    -- outline と同じ dedup key + tiebreaker で出口防御 (#31)
                    SELECT DISTINCT ON ({dedup_key})
                        b.id, b.osm_id, b.building, b.height, b.ele,
                        b.building_levels, b.name, b.addr_housenumber,
                        b.addr_street, b.start_date, b.building_material,
                        b.roof_material, b.roof_shape, b.amenity, b.shop,
                        b.tourism, b.leisure, b.landuse,
                        NULL::text AS building_part,
                        NULL::bigint AS parent_building_id,
                        ST_AsGeoJSON(ST_PointOnSurface(b.geom))::jsonb -> 'coordinates'
                            AS representative_point,
                        ST_Area(b.geom) AS planar_area,
                        CASE WHEN b.height > {DEFAULT_NEEDLE_HEIGHT_M}
                                  AND ST_Area(b.geom) > 0
                             THEN ST_Area(b.geom::geography)
                        END AS footprint_m2,
                        0 AS pre_dedup_count,
                        NULL::boolean AS intersects_parent,
                        TRUE AS promoted_part
                    FROM plateau_buildings b
                    WHERE b.building_part = 'yes'
                      AND b.parent_building_id IS NULL
                      AND {spatial_condition}
                      {city_boundary_filter}
                    ORDER BY {dedup_key}, {dedup_tiebreaker}
                ),
                detached_parts AS (
                    -- 親の外形と重ならない building:part を、独立した建物として返す。
                    -- 親が bbox の外にあっても、部分立体自身の位置で拾います。
                    -- 建物IDが無い (NULL / 'Null') もの、同じ親に同じ建物IDの兄弟が
                    -- いるものは対象外です。
                    SELECT DISTINCT ON ({dedup_key})
                        b.id, b.osm_id, b.building, b.height, b.ele,
                        b.building_levels, b.name, b.addr_housenumber,
                        b.addr_street, b.start_date, b.building_material,
                        b.roof_material, b.roof_shape, b.amenity, b.shop,
                        b.tourism, b.leisure, b.landuse,
                        NULL::text AS building_part,
                        NULL::bigint AS parent_building_id,
                        ST_AsGeoJSON(ST_PointOnSurface(b.geom))::jsonb -> 'coordinates'
                            AS representative_point,
                        ST_Area(b.geom) AS planar_area,
                        CASE WHEN b.height > {DEFAULT_NEEDLE_HEIGHT_M}
                                  AND ST_Area(b.geom) > 0
                             THEN ST_Area(b.geom::geography)
                        END AS footprint_m2,
                        0 AS pre_dedup_count,
                        NULL::boolean AS intersects_parent,
                        TRUE AS promoted_part
                    FROM plateau_buildings b
                    JOIN plateau_buildings o ON o.id = b.parent_building_id
                    WHERE b.building_part = 'yes'
                      AND {spatial_condition}
                      AND NOT ST_Intersects(ST_MakeValid(b.geom), ST_MakeValid(o.geom))
                      AND b.ref_mlit_plateau IS NOT NULL
                      AND b.ref_mlit_plateau <> 'Null'
                      AND NOT EXISTS (
                          SELECT 1 FROM plateau_buildings s
                          WHERE s.parent_building_id = b.parent_building_id
                            AND s.id <> b.id
                            AND s.ref_mlit_plateau = b.ref_mlit_plateau
                      )
                      {city_boundary_filter}
                    ORDER BY {dedup_key}, {dedup_tiebreaker}
                ),
                all_buildings AS (
                    -- UNION ALL: bbox_outlines / related_parts / orphan_parts は
                    -- WHERE で互いに重ならない (outlines: building_part IS NULL;
                    -- related_parts: parent_building_id IN outlines; orphan_parts:
                    -- building_part='yes' AND parent_building_id IS NULL) ので、
                    -- ソートやハッシュでの重複除去は不要です。
                    -- detached_parts の行は related_parts の行と同じ建物になりうるので、
                    -- その重なりは buildings_to_osm_xml で外します。
                    SELECT * FROM bbox_outlines
                    UNION ALL
                    SELECT * FROM related_parts
                    UNION ALL
                    SELECT * FROM orphan_parts
                    UNION ALL
                    SELECT * FROM detached_parts
                )
                SELECT
                    ub.id, ub.osm_id, ub.building, ub.height, ub.ele,
                    ub.building_levels, ub.name, ub.addr_housenumber,
                    ub.addr_street, ub.start_date, ub.building_material,
                    ub.roof_material, ub.roof_shape, ub.amenity, ub.shop,
                    ub.tourism, ub.leisure, ub.landuse, ub.building_part,
                    ub.parent_building_id,
                    ub.representative_point,
                    ub.planar_area,
                    ub.footprint_m2,
                    ub.pre_dedup_count,
                    ub.intersects_parent,
                    ub.promoted_part,
                    bn.nodes
                FROM all_buildings ub
                LEFT JOIN LATERAL (
                    SELECT ARRAY_AGG(
                        json_build_object(
                            'id', n.id,
                            'osm_id', n.osm_id,
                            'lat', n.lat,
                            'lon', n.lon,
                            'sequence_id', n.sequence_id,
                            'ring_id', n.ring_id
                        ) ORDER BY n.ring_id, n.sequence_id
                    ) as nodes
                    FROM plateau_building_nodes n
                    WHERE n.building_id = ub.id
                ) bn ON true
                ORDER BY ub.osm_id
            """

            params = [min_lon, min_lat, max_lon, max_lat, limit,
                      min_lon, min_lat, max_lon, max_lat,
                      min_lon, min_lat, max_lon, max_lat]

            cursor.execute(query, params)
            buildings = cursor.fetchall()
            result = [dict(building) for building in buildings]

            # Normalize representative_point: psycopg2 decodes the jsonb
            # `-> 'coordinates'` column into a Python list ([lon, lat])
            # automatically. ST_PointOnSurface returns SQL NULL for a NULL
            # input geometry, and an empty coordinates array ([]) for an
            # empty-but-non-NULL geometry (e.g. `POLYGON EMPTY`) — both are
            # "no usable point" and collapse to None here so downstream XML
            # emission can skip the tag with a single check.
            for r in result:
                rp = r.get('representative_point')
                if rp is not None and len(rp) >= 2:
                    r['representative_point'] = [float(rp[0]), float(rp[1])]
                else:
                    r['representative_point'] = None

            # 高さの警告を判定して、各行に書き込みます。
            # 部分立体は、同じ応答に含まれる外形と比べます。
            annotate_height_warnings(result)

            # Observability for dedup effectiveness and LIMIT truncation.
            # raw_count = COUNT(*) OVER () inside bbox_outlines = outline
            # candidates that passed WHERE, before DISTINCT ON and LIMIT.
            # Returns the outline window count when any outline is present
            # (related/orphan part rows carry 0); 0 when result is empty.
            raw_count = max(
                (r.get('pre_dedup_count', 0) or 0) for r in result
            ) if result else 0
            outline_in_result = sum(
                1 for r in result
                if r.get('parent_building_id') is None
                and r.get('building_part') is None
                and not r.get('promoted_part')
            )
            # raw_count > limit ⇔ LIMIT truncation definitely happened, in
            # which case post-LIMIT dedup state is unknowable without re-querying.
            # raw_count <= limit ⇔ LIMIT did not fire, so deduped is exactly
            # raw_count - outline_in_result.
            if raw_count > limit:
                obs = f"outline_candidates: {raw_count}, limit_hit: true (limit={limit})"
            else:
                deduped = max(0, raw_count - outline_in_result)
                obs = f"outline_candidates: {raw_count}, deduped: {deduped}件"
            # Strip the internal column from the response so the API output
            # shape is unchanged.
            for r in result:
                r.pop('pre_dedup_count', None)
                # planar_area は判定にだけ使う列で、応答には含めません。
                r.pop('planar_area', None)

            logger.info(
                f"検索結果: {len(result)}件 "
                f"(bbox: {min_lon:.4f},{min_lat:.4f},{max_lon:.4f},{max_lat:.4f}, "
                f"{obs})"
            )
            return result

        except Exception as e:
            logger.error(f"PostGIS query error: {e}")
            raise HTTPException(status_code=500, detail=f"Database query failed: {str(e)}")
        finally:
            conn.close()

    # 合成 OSM id の採番。型ごとに (建物id, 役割) から一意に決める。
    #
    #   way      : -(建物id * WAY_ID_RING_MULTIPLIER + 環番号)
    #   relation : -(建物id * RELATION_ID_KIND_MULTIPLIER + 種別)
    #
    # 環番号は外側リングが 0、内側リングが 1 から。種別は下の 2 定数。
    #
    # 単射である理由: 環番号が乗数未満なら商と余りが一意に決まるので、
    # 値が一致するには建物 id と役割の両方が一致するしかない。
    # 種別は {1, 2} の 2 値で乗数 10 未満なので、relation 側は前提なしに
    # 成立する。way 側の前提は「環番号 < WAY_ID_RING_MULTIPLIER」の一つだけで、
    # これを越えると建物 N の環が建物 N+1 の通常 way id を奪う。
    # 上限は出力側で守る (buildings_to_osm_xml)。
    #
    # OSM の id は型ごとに独立しており、Rapid も entityID を型の頭文字付きで
    # 作る (osmEntity.id.fromOSM) ので、way と relation の間では衝突しない。
    # 確認が要るのは同じ型の中だけである。
    #
    # 桁: way id の上限は乗数がどう変わっても「plateau_buildings.id の上限 ×
    # WAY_ID_RING_MULTIPLIER」で決まる。現行の乗数 1000 では
    # 2.1e9 × 1000 = 2.1e12 で、JavaScript の安全整数 9e15 の約 4000 分の
    # 1 に収まる。先に尽きるのは plateau_buildings.id の方で、これは
    # SERIAL (int4) なので上限は 2,147,483,647 (DEPLOY.md のスキーマ参照)。
    # 再取り込みは都市ごとに行が削除されるだけでシーケンスは戻らないため、
    # 全都市 1 周あたり約 1,490 万ずつ増える。int4 を使い切るまでには
    # 約 144 周かかり、JS の安全整数に達するよりずっと早い。
    WAY_ID_RING_MULTIPLIER = 1000
    RELATION_ID_KIND_MULTIPLIER = 10
    RELATION_KIND_BUILDING = 1
    RELATION_KIND_MULTIPOLYGON = 2

    def _way_id(self, building_db_id: int, ring_no: int = 0) -> int:
        """way の合成 OSM id。ring_no 0 が外側リング (穴の無い建物もこれ)。"""
        return -(building_db_id * self.WAY_ID_RING_MULTIPLIER + ring_no)

    def _relation_id(self, building_db_id: int, kind: int) -> int:
        """relation の合成 OSM id。kind は RELATION_KIND_* のいずれか。"""
        return -(building_db_id * self.RELATION_ID_KIND_MULTIPLIER + kind)

    # ノードの id は建物ではなく座標から決める。
    #
    #   node : -(1 + lat_i * NODE_LON_STEPS + lon_i)
    #
    # way と relation は建物 id から決めているが、ノードだけは違う規則を使う。
    # 同じ角が複数の建物に属し、DB にはその建物の数だけ行があるためで、
    # 行の id から決めると「その応答で先に来た建物」で値が変わる (#51)。
    #
    # 範囲は緯度 20..46 度、経度 122..154 度。沖ノ鳥島から択捉島、
    # 与那国島から南鳥島までを含む。
    #
    # 単射である理由: lon_i の最大値が NODE_LON_STEPS より小さいので、
    # 商と余りが一意に決まり、lat_i と lon_i の両方が一致するしかない。
    #
    # 桁: 最大 83,200,000,580,000,001 で int64 の上限の約 111 分の 1。
    # way id の側にある「JavaScript の安全整数 9e15」の見積もりはこちらには
    # 当てはまらない。Rapid は entityID を文字列として持ち、数値に変換するのは
    # relation を並べ替える osmRelation.creationOrder だけで、ノードは通らない。
    # アップロードを受ける cgimap は仮 id を int64 で読み、条件は「負」と
    # 「0 でない」の 2 つだけである。
    NODE_COORD_SCALE = 10_000_000        # 7 桁
    NODE_LAT_OFFSET = 200_000_000        # 20.0 * NODE_COORD_SCALE
    NODE_LON_OFFSET = 1_220_000_000      # 122.0 * NODE_COORD_SCALE
    NODE_LAT_STEPS = 260_000_001         # 緯度 20..46 度の刻み数
    NODE_LON_STEPS = 320_000_001         # 経度 122..154 度の刻み数

    def _node_id(self, lat: float, lon: float, db_node_id: int,
                 on_out_of_range: Optional[Callable[[], None]] = None) -> int:
        """座標から決まるノードの合成 OSM id。

        範囲外の座標だけ、DB の行 id に落ちる。丸めた値が範囲を外れると他の
        座標と id が衝突し、Rapid が後から来た角を捨てて way の形が壊れるため、
        id の安定性より出力の完全性を優先する。

        `_register_element_id` による衝突検知は way / relation にしか掛けて
        いない。ノードは同じ id が複数回出ることが意図した動作（複数建物が
        同じ角を共有する）なので、対象から外している。そのため、範囲外の
        フォールバック id (`-db_node_id`) が座標由来の id と衝突しても、
        それを検知する仕組みは無い。

        範囲外の通知先は `on_out_of_range` で選べる。渡さなければここで直接
        `logger.warning` を出す（このメソッドを単体で呼ぶときの後方互換）。
        応答生成のホットパス (`_make_way_elem`) はノード 1 件ごとに呼ばれるので、
        件数だけを集計するコールバックを渡し、応答単位で 1 回だけログを出す。
        """
        # 先に 1e7 倍してから原点を引く。原点を先に引いて掛けると引き算の
        # 誤差でずれることがあるため、掛け算を先にするのはそれを避けるためで、
        # これだけでは出力の f"{lat:.7f}" と丸めが一致する保証にはならない。
        # 1e7 倍した時点の lat は既に浮動小数点の丸め誤差を含んでいるので、
        # その積を丸めても "35.00000015" のような half-way 値では
        # f"{lat:.7f}" の丸めと食い違うことがある。round(lat, 7) で先に
        # 7 桁に丸めてから 1e7 倍することで、f"{lat:.7f}" と同じ丸めが得られる。
        lat_i = round(round(lat, 7) * self.NODE_COORD_SCALE) - self.NODE_LAT_OFFSET
        lon_i = round(round(lon, 7) * self.NODE_COORD_SCALE) - self.NODE_LON_OFFSET

        if not (0 <= lat_i < self.NODE_LAT_STEPS and 0 <= lon_i < self.NODE_LON_STEPS):
            if on_out_of_range is not None:
                on_out_of_range()
            else:
                logger.warning(
                    f"⚠️ ノード座標が範囲外: ({lat}, {lon})。"
                    f"DB の行 id {db_node_id} に落とす (#51 の症状が残る)"
                )
            return -db_node_id

        return -(1 + lat_i * self.NODE_LON_STEPS + lon_i)

    def _emit_building_tags(self, parent_elem, building: Dict, is_part: bool):
        """way / relation 共通のタグを追加するヘルパー。

        is_part=True の場合は `building:part=<型>`、それ以外は `building=<型>`。
        型は DB の building 列から取る。取り込みは部材の行にも型を保存している。
        型が空の行 (2026-08-28 より前に取り込まれた部材) は yes に落とす。
        どちらでも height / ele / building:levels / name / addr / 等を出力。
        """
        def add_tag(key, value):
            if value is not None and str(value).strip():
                tag_elem = ET.SubElement(parent_elem, 'tag')
                tag_elem.set('k', key)
                tag_elem.set('v', str(value))

        if is_part:
            add_tag('building:part', building.get('building') or 'yes')
        else:
            building_type = building.get('building') or 'yes'
            add_tag('building', building_type)
            # iD は building=roof に layer が無いと警告を出す。無壁舎とカーポート、
            # 庇はここに入り、地表の地物の上に架かる構造なので layer=1 を添える。
            # 部材 (building:part) には付けない。建物そのものではないため。
            if building_type == 'roof':
                add_tag('layer', '1')

        if building.get('height'):
            add_tag('height', str(building['height']))
        if building.get('ele'):
            add_tag('ele', str(building['ele']))
        if building.get('building_levels'):
            add_tag('building:levels', str(building['building_levels']))
        if building.get('name'):
            add_tag('name', building['name'])
        if building.get('addr_housenumber'):
            add_tag('addr:housenumber', building['addr_housenumber'])
        if building.get('addr_street'):
            add_tag('addr:street', building['addr_street'])
        if _valid_start_date(building.get('start_date')):
            add_tag('start_date', building['start_date'])
        if building.get('building_material'):
            add_tag('building:material', building['building_material'])
        if building.get('roof_material'):
            add_tag('roof:material', building['roof_material'])
        if building.get('roof_shape'):
            add_tag('roof:shape', building['roof_shape'])
        if building.get('amenity'):
            add_tag('amenity', building['amenity'])
        if building.get('shop'):
            add_tag('shop', building['shop'])
        if building.get('tourism'):
            add_tag('tourism', building['tourism'])
        if building.get('leisure'):
            add_tag('leisure', building['leisure'])
        if building.get('landuse'):
            add_tag('landuse', building['landuse'])

        # Representative point (ST_PointOnSurface, lon,lat / 7 decimal places
        # ~1cm precision) for client-side point-in-polygon matching against
        # OSM buildings (PLATEAU height transfer). Omitted when unavailable
        # (NULL/empty geometry) — additive tag, safe for existing clients to
        # ignore. Applied to both <way> (outline/part) and duplicated onto
        # the outline's <relation>, since this method is shared by both.
        rp = building.get('representative_point')
        if rp is not None:
            add_tag('representative_point', f'{rp[0]:.7f},{rp[1]:.7f}')

        # 高さの警告です。
        # OSM のタグではないので、エディタが受け取った時点で取り除きます。
        # needle の警告の文に値を入れるため、底面積を添えます。
        warnings = building.get('height_warnings') or []
        if warnings:
            add_tag('plateau:height_warning', ';'.join(warnings))
            footprint = building.get('footprint_m2')
            if 'needle' in warnings and footprint is not None:
                add_tag('plateau:footprint_m2', f'{float(footprint):.4f}')

    def buildings_to_osm_xml(self, buildings: List[Dict]) -> str:
        """建物データを OSM XML 形式に変換 (Phase 2: relation 出力対応)

        - outline / simple building: <way building=*> を従来通り出力
        - part: <way building:part=yes> を出力 (PLATEAU LOD2 慣習)
        - outline が parts を持つ場合: <relation type=building> を生成し、
          outline のタグを duplicate (OSM Simple 3D Buildings 慣習・流派 A)
        - orphan part (parent 無し): <way> 単独で出力 (relation 無し)
        """
        osm = ET.Element('osm')
        osm.set('version', '0.6')
        osm.set('generator', 'osmfj-plateau-api')
        osm.set('copyright', 'Plateau Japan')
        osm.set('attribution', 'https://www.mlit.go.jp/plateau/')
        osm.set('license', 'https://www.mlit.go.jp/plateau/')

        timestamp = datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ')

        all_nodes = []
        all_ways = []
        all_relations = []
        # parent_db_id → list of (way_id of part) — 後で relation を組むのに使う
        parts_by_parent_db_id: Dict[int, List[int]] = {}
        # parent_db_id → outline の building dict (タグ duplicate のため)
        outline_by_db_id: Dict[int, Dict] = {}
        # 発行済みの (型, id) を記録する。同じ型で同じ id が二度出たら、
        # 採番式の単射性が壊れている。式の証明が将来の変更で崩れたときの網。
        emitted_element_ids = set()

        def _register_element_id(kind, element_id):
            key = (kind, element_id)
            if key in emitted_element_ids:
                logger.warning(
                    f"⚠️ 合成 id の衝突: {kind} id {element_id} が同じレスポンスに"
                    f"二度出た。採番式を確認すること"
                )
            emitted_element_ids.add(key)

        # ノードの id は座標から決まる (_node_id)。同じ座標には必ず同じ id が
        # 付くので、どの建物が先に来たかを覚える必要がない。応答をまたいでも
        # 同じ角が同じノードになる (#51)。
        # 同じ <node> を二度出さないために、出した id だけを記録する。
        emitted_node_ids: set = set()

        processed_buildings = 0
        total_nodes_created = 0

        # importer の way 番号衝突により、部分立体が別のメッシュの外形に
        # 紐づいている行がある。記録上の親と交差しないものは親子ではありえない
        # ので出力しない。本番では 43,280 件の親子の不整合のうち 16,175 件が
        # これで、重心距離は中央値 1,786m、最大 30,258m。#41 で importer は
        # 修正済みだが、既存データは再取り込みまで残る。
        #
        # 外形と重ならず建物ID が一意な部分立体は、get_buildings_in_bbox の
        # detached_parts で独立した建物に昇格しています。ここでは数えません。
        #
        # この除外は、兄弟と建物ID を共有する部分立体と、建物ID が Null の
        # 部分立体を外す役目に加えて、昇格した行と同じ id を持つ related_parts の
        # 行を外す役目も持っています。これだけを外すと、同じ建物が relation の
        # 部分と独立した way の二重に出ます。
        # 案 B (取り込み側で親子の紐づけを直す) が入ったら、撤去を考えます。
        # 撤去するときは detached_parts と同時に外してください。撤去条件の SQL が
        # 0 件になれば、detached_parts も行を返さなくなります。
        #
        # 撤去条件: 全都市の再取り込みが済み、本番で下記が 0 件になったとき。
        #   SELECT count(*) FROM plateau_buildings p
        #   JOIN plateau_buildings o ON p.parent_building_id = o.id
        #   WHERE p.building_part IS NOT NULL AND o.building_part IS NULL
        #     AND NOT ST_Intersects(ST_MakeValid(p.geom), ST_MakeValid(o.geom));
        # 除外件数をログに出しているのは、応答側でも発火しなくなったことを
        # 確認できないと撤去に踏み切れないため。
        #
        # intersects_parent は True/False/NULL の三値。落とすのは False だけで、
        # NULL は落とさない。NULL は ST_Intersects が入力ジオメトリの一方
        # (または両方) が NULL のときに返す値で、「交差していない」ではなく
        # 「判定できない」を意味する。geom 列が壊れていてもノード列が正常なら
        # 出力は正しく作れるため、判定できないことを理由に建物を捨てると正常な
        # データを失う (tests/test_representative_point.py が固定している契約)。
        # 外形行と孤立部分立体も設計上 NULL を持つ。
        dropped_far_parts = 0
        # 範囲外座標のため DB 行 id にフォールバックしたノードの件数。
        # _node_id はノード 1 件ごとに呼ばれるホットパスなので、そこで直接
        # logger.warning すると 960MB のホストで六桁行/応答になりうる (#51
        # レビュー finding 6)。ここで集計し、応答単位で 1 回だけログを出す。
        out_of_range_node_count = 0

        def _count_out_of_range_node():
            nonlocal out_of_range_node_count
            out_of_range_node_count += 1

        # 外形と重ならない部分立体は、related_parts と detached_parts の両方から
        # 返る。前者は親付きの部分立体、後者は独立した建物として昇格した行で、
        # 同じ id を持つ。昇格した方だけを残すので、前者を外した件数は
        # 「親と交差しない部分立体を除外」に数えない (二重に数えるため)。
        # promoted_part が無い行 (モックなど) は FALSE として扱う。
        promoted_ids = {b['id'] for b in buildings if b.get('promoted_part')}
        # 昇格した建物の件数は、way を実際に作った時点で数える。
        promoted_parts = 0

        kept_buildings = []
        for b in buildings:
            if b.get('intersects_parent') is False:
                if b['id'] not in promoted_ids:
                    dropped_far_parts += 1
                continue
            kept_buildings.append(b)
        buildings = kept_buildings

        def _valid_nodes_from_ring(ring_nodes: List[Dict]) -> List[Dict]:
            """1 環分の生ノード行を、座標検証・ポリゴン閉鎖除去した順序付きリストにする。"""
            valid = []
            for node in ring_nodes:
                if node and 'lat' in node and 'lon' in node and 'id' in node:
                    try:
                        lat = float(node['lat'])
                        lon = float(node['lon'])
                        node_db_id = int(node['id'])
                        if -90 <= lat <= 90 and -180 <= lon <= 180:
                            valid.append({'lat': lat, 'lon': lon, 'id': node_db_id})
                    except (ValueError, TypeError):
                        continue

            if len(valid) >= 2:
                first_node = valid[0]
                last_node = valid[-1]
                is_closed = (abs(first_node['lat'] - last_node['lat']) < 1e-7 and
                             abs(first_node['lon'] - last_node['lon']) < 1e-7)
                if is_closed:
                    valid = valid[:-1]
            return valid

        def _make_way_elem(way_id: int, valid_nodes: List[Dict]) -> ET.Element:
            """検証済みノード列から、response 全体で node を共有する <way> を組み立てる。"""
            nonlocal total_nodes_created

            way_elem = ET.Element('way')
            way_elem.set('id', str(way_id))
            way_elem.set('visible', 'true')
            way_elem.set('version', '1')
            way_elem.set('changeset', '1')
            way_elem.set('timestamp', timestamp)
            way_elem.set('user', 'osmfj-plateau')
            way_elem.set('uid', '1')

            first_node_id = None

            # 座標から id を決める。同じ角に触れる way は、同じ建物の部分立体
            # でも隣の建物でも同じ id を得るので、<node> は 1 つに集まる。
            for i, node_data in enumerate(valid_nodes):
                canonical_id = self._node_id(node_data['lat'], node_data['lon'],
                                             node_data['id'],
                                             on_out_of_range=_count_out_of_range_node)

                if canonical_id not in emitted_node_ids:
                    emitted_node_ids.add(canonical_id)
                    node_elem = ET.Element('node')
                    node_elem.set('id', str(canonical_id))
                    node_elem.set('visible', 'true')
                    node_elem.set('version', '1')
                    node_elem.set('changeset', '1')
                    node_elem.set('timestamp', timestamp)
                    node_elem.set('user', 'osmfj-plateau')
                    node_elem.set('uid', '1')
                    node_elem.set('lat', f"{node_data['lat']:.7f}")
                    node_elem.set('lon', f"{node_data['lon']:.7f}")
                    all_nodes.append(node_elem)
                    total_nodes_created += 1

                nd_elem = ET.SubElement(way_elem, 'nd')
                nd_elem.set('ref', str(canonical_id))

                if i == 0:
                    first_node_id = canonical_id

            # ポリゴンを閉じる
            nd_elem = ET.SubElement(way_elem, 'nd')
            nd_elem.set('ref', str(first_node_id))

            return way_elem

        for building in buildings:
            try:
                nodes = building.get('nodes', [])
                if not nodes or nodes == [None] or not any(nodes):
                    continue

                # 環ごとに分ける。ring_id が無い行は 0 とみなす (移行中のデータ)。
                rings: Dict[int, List[Dict]] = {}
                for node in nodes:
                    if not node:
                        continue
                    rings.setdefault(node.get('ring_id', 0) or 0, []).append(node)
                if not rings:
                    continue

                building_db_id = building.get('id')
                is_part = (building.get('building_part') == 'yes')
                parent_id = building.get('parent_building_id')

                if len(rings) <= 1:
                    # 穴の無い建物: 従来通り単一 way として出力する。
                    valid_nodes = _valid_nodes_from_ring(next(iter(rings.values())))
                    if len(valid_nodes) < 3:
                        continue

                    way_id = self._way_id(building_db_id)
                    way_elem = _make_way_elem(way_id, valid_nodes)

                    # タグ追加 (outline/simple vs part で異なる)
                    self._emit_building_tags(way_elem, building, is_part)

                    all_ways.append(way_elem)
                    _register_element_id('way', way_id)
                    if building.get('promoted_part'):
                        promoted_parts += 1
                    # relation 構築の準備
                    if is_part and parent_id is not None:
                        parts_by_parent_db_id.setdefault(parent_id, []).append(way_id)
                    elif not is_part:
                        outline_by_db_id[building_db_id] = building

                    processed_buildings += 1

                else:
                    # 穴のある建物: 環ごとにタグ無し way を作り、
                    # type=multipolygon の relation でまとめる。タグは relation にだけ付ける。
                    #
                    # 検証 (副作用なし) と生成 (_make_way_elem が all_nodes /
                    # total_nodes_created に副作用を持つ) を2パスに分離する。
                    # 1パスに混ぜていた頃は、ring 0 の way を作った直後に
                    # ring 1 の検証が失敗すると、ring 0 の <node> だけが
                    # response に残ってしまっていた (どの way からも参照され
                    # ない孤立点としてクライアントに描画される)。全 ring の
                    # 検証が通るまで _make_way_elem を一切呼ばないことで、
                    # 失敗時に途中まで作った要素が response に残る余地を無く
                    # す。
                    #
                    # ring 0 が rings に無い場合の outer_way_id 解決 (下記
                    # KeyError) はこの分離の対象外 (別途 whole-branch review
                    # で扱う)。ただしその KeyError 自体は way_id の算出
                    # (副作用なし) を _make_way_elem の呼び出しより前に
                    # 済ませてあるため、発生するなら _make_way_elem が1度も
                    # 呼ばれる前に起こる。よって下の broad except がこの
                    # ケースを拾っても、この building 分の <node> は1つも
                    # response に残らない。

                    # 環番号が乗数に達すると、この建物の環が次の建物の通常
                    # way id を奪う。奪われた側は編集画面から黙って消えるので、
                    # 出力しないほうを選ぶ。DB には保存されているので、
                    # 採番式を直せば次のリクエストから出る。
                    max_ring_no = max(rings)
                    if max_ring_no >= self.WAY_ID_RING_MULTIPLIER:
                        logger.warning(
                            f"⚠️ 建物をレスポンスから除外 {building_db_id}: "
                            f"内側リングが環番号 {max_ring_no} まであり、way id の"
                            f"採番範囲 ({self.WAY_ID_RING_MULTIPLIER}) を超える。"
                            f"DB には保存されている"
                        )
                        continue

                    ring_valid_nodes: Dict[int, List[Dict]] = {}
                    ring_failed = False
                    for ring_no in sorted(rings):
                        valid_nodes = _valid_nodes_from_ring(rings[ring_no])
                        if len(valid_nodes) < 3:
                            logger.info(
                                f"建物スキップ {building_db_id}: "
                                f"ring {ring_no} の有効ノードが不足 ({len(valid_nodes)}), "
                                f"building 全体を破棄"
                            )
                            ring_failed = True
                            break
                        ring_valid_nodes[ring_no] = valid_nodes

                    if ring_failed:
                        continue

                    # way_id の算出 (副作用なし) を先に済ませ、outer_way_id を
                    # _make_way_elem 呼び出しより前に確定させる。
                    ring_way_ids: Dict[int, int] = {
                        ring_no: self._way_id(building_db_id, ring_no)
                        for ring_no in rings
                    }
                    outer_way_id = ring_way_ids[0]

                    ring_way_elems = [
                        _make_way_elem(ring_way_ids[ring_no], ring_valid_nodes[ring_no])
                        for ring_no in sorted(rings)
                    ]
                    all_ways.extend(ring_way_elems)
                    for ring_no in sorted(rings):
                        _register_element_id('way', ring_way_ids[ring_no])
                    # relation 構築の準備 (outer way の id は単一 way の場合と同じ規則)
                    if is_part and parent_id is not None:
                        parts_by_parent_db_id.setdefault(parent_id, []).append(outer_way_id)
                    elif not is_part:
                        # 穴を持つ outline を outline_by_db_id にも登録する。
                        # 下の「parts を持つ outline」ループが、この building_db_id を
                        # parent_building_id に持つ building:part 行を同じバッチで見つけた
                        # 場合、type=building relation をもう1つ作ってしまい、この building
                        # について type=multipolygon と type=building の2つのタグ付き
                        # relation が出力される (テストでのみ再現、
                        # test_multipolygon_relation_id_does_not_collide_with_parts_relation
                        # 参照)。
                        #
                        # 実データではこの組み合わせは起こらない: parent_building_id は
                        # importer の親子マップからのみ埋まるが、このプラン Task 1 で新規
                        # import は親子リンクを作らなくなった (常に空)。ring_id > 0 は
                        # Task 3 の multipolygon 経路でのみ作られる。同じ import 実行・同じ
                        # ファイルに由来する以上、1行は「古い行 (親リンクを持ちうる。
                        # ring_id はカラムのデフォルト値で全て 0)」か「新しい行 (ring を
                        # 持ちうる。親リンクは常に無い)」のどちらかであり、両方は成立し
                        # 得ない。そのため、ここで two-relation を防ぐ分岐は入れていない
                        # (この前提が崩れたら要見直し)。
                        outline_by_db_id[building_db_id] = building

                    rel_elem = ET.Element('relation')
                    rel_elem.set('id', str(self._relation_id(
                        building_db_id, self.RELATION_KIND_MULTIPOLYGON)))
                    rel_elem.set('visible', 'true')
                    rel_elem.set('version', '1')
                    rel_elem.set('changeset', '1')
                    rel_elem.set('timestamp', timestamp)
                    rel_elem.set('user', 'osmfj-plateau')
                    rel_elem.set('uid', '1')
                    for ring_no in sorted(rings):
                        m = ET.SubElement(rel_elem, 'member')
                        m.set('type', 'way')
                        m.set('ref', str(ring_way_ids[ring_no]))
                        m.set('role', 'outer' if ring_no == 0 else 'inner')
                    type_tag = ET.SubElement(rel_elem, 'tag')
                    type_tag.set('k', 'type')
                    type_tag.set('v', 'multipolygon')
                    self._emit_building_tags(rel_elem, building, is_part)
                    _register_element_id(
                        'relation',
                        self._relation_id(building_db_id, self.RELATION_KIND_MULTIPOLYGON))
                    all_relations.append(rel_elem)
                    if building.get('promoted_part'):
                        promoted_parts += 1

                    processed_buildings += 1

            except Exception as e:
                logger.warning(f"建物処理エラー {building.get('id', 'unknown')}: {e}")
                continue

        # relation 生成: parts を持つ outline 1件 = 1 relation
        for parent_db_id, part_way_ids in parts_by_parent_db_id.items():
            outline = outline_by_db_id.get(parent_db_id)
            if outline is None:
                # outline が同じバッチに含まれていない (bbox 外などで除外された場合)
                # → relation を作らず、parts は単独 way として残す
                continue
            rel_elem = ET.Element('relation')
            rel_elem.set('id', str(self._relation_id(
                parent_db_id, self.RELATION_KIND_BUILDING)))
            rel_elem.set('visible', 'true')
            rel_elem.set('version', '1')
            rel_elem.set('changeset', '1')
            rel_elem.set('timestamp', timestamp)
            rel_elem.set('user', 'osmfj-plateau')
            rel_elem.set('uid', '1')
            # outline メンバー
            outline_way_id = self._way_id(parent_db_id)
            m = ET.SubElement(rel_elem, 'member')
            m.set('type', 'way')
            m.set('ref', str(outline_way_id))
            m.set('role', 'outline')
            # part メンバー
            for part_way_id in sorted(part_way_ids, reverse=True):  # 出力安定化のためソート
                m = ET.SubElement(rel_elem, 'member')
                m.set('type', 'way')
                m.set('ref', str(part_way_id))
                m.set('role', 'part')
            # タグ: type=building + outline のタグを duplicate
            type_tag = ET.SubElement(rel_elem, 'tag')
            type_tag.set('k', 'type')
            type_tag.set('v', 'building')
            self._emit_building_tags(rel_elem, outline, is_part=False)
            _register_element_id(
                'relation', self._relation_id(parent_db_id, self.RELATION_KIND_BUILDING))

            all_relations.append(rel_elem)

        # OSM 順序で要素追加: node → way → relation
        for node in all_nodes:
            osm.append(node)
        for way in all_ways:
            osm.append(way)
        for rel in all_relations:
            osm.append(rel)

        logger.info(
            f"XML生成完了: {processed_buildings}件 (way: {len(all_ways)}, "
            f"relation: {len(all_relations)}), {total_nodes_created}ノード"
        )
        # 0 件のときも出す。撤去してよいかは「発火しなくなったこと」で判断する
        # ので、0 が記録に残らないと不在を証明できない。
        logger.info(f"出口補正: 親と交差しない部分立体を除外 {dropped_far_parts}件")
        logger.info(f"出口補正: 部分立体を独立した建物として出力 {promoted_parts}件")
        # 0 件のときも出す。理由は dropped_far_parts と同じ (発火しなくなった
        # ことを不在の証拠として使うため)。
        logger.info(
            f"出口補正: 範囲外座標のため DB 行 id にフォールバックしたノード "
            f"{out_of_range_node_count}件"
        )

        try:
            xml_string = ET.tostring(osm, encoding='unicode', method='xml')
            xml_declaration = '<?xml version="1.0" encoding="UTF-8"?>'
            formatted_xml = xml_string.replace('><', '>\n<')
            return xml_declaration + '\n' + formatted_xml
        except Exception as e:
            logger.error(f"XML生成エラー: {e}")
            return '<?xml version="1.0" encoding="UTF-8"?>\n<osm version="0.6" generator="osmfj-plateau-api-fallback"></osm>'

    def get_statistics(self) -> Dict[str, Any]:
        """データベース統計情報取得"""
        conn = self.get_connection()
        cursor = conn.cursor()

        try:
            cursor.execute("""
                SELECT
                    COUNT(*) as building_count,
                    COUNT(CASE WHEN height IS NOT NULL THEN 1 END) as buildings_with_height,
                    AVG(height) as avg_height,
                    MAX(height) as max_height
                FROM plateau_buildings
                WHERE building_part IS NULL  -- outline/simple のみ集計
            """)
            building_stats = cursor.fetchone()

            cursor.execute("SELECT COUNT(*) as node_count FROM plateau_building_nodes")
            node_stats = cursor.fetchone()

            return {
                "buildings": {
                    "total": building_stats['building_count'],
                    "with_height": building_stats['buildings_with_height'],
                    "avg_height": float(building_stats['avg_height']) if building_stats['avg_height'] else None,
                    "max_height": float(building_stats['max_height']) if building_stats['max_height'] else None
                },
                "nodes": {
                    "total": node_stats['node_count']
                }
            }
        except Exception as e:
            logger.error(f"Statistics query error: {e}")
            return {"error": str(e)}
        finally:
            conn.close()


# FastAPIアプリケーション
app = FastAPI(
    title="OSMFJ Plateau API",
    description="日本のPlateau都市データをMapWithAI/RapiD形式で配信",
    version="3.0.0"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# --- Plateau 進捗ダッシュボード API (read-only /api/dashboard/*) を相乗りマウント ---
# 実体は rapid_plateau_dashboard の api/dashboard_api.py（同ディレクトリに配置してデプロイ）。
# 未配置でも本体APIは起動できるよう try/except。
try:
    from dashboard_api import router as dashboard_router
    app.include_router(dashboard_router)
    logging.info("mounted dashboard router at /api/dashboard")
except Exception as e:
    logging.warning(f"dashboard router not mounted: {e}")

# APIインスタンス
api = OSMFJPlateauAPI()


@app.get("/")
async def root():
    """API情報"""
    return {
        "name": "OSMFJ Plateau API",
        "version": "3.0.0",
        "description": "Plateau建物データをOSM XML形式で配信",
        "endpoints": {
            "buildings": "/api/mapwithai/buildings?bbox=min_lon,min_lat,max_lon,max_lat",
            "fude": "/api/mapwithai/fude?bbox=min_lon,min_lat,max_lon,max_lat",
            "statistics": "/api/stats"
        }
    }


@app.get("/health")
async def health_check():
    """ヘルスチェック"""
    return {"status": "healthy"}


@app.get("/api/stats")
async def get_statistics():
    """統計情報取得"""
    return api.get_statistics()


@app.options("/api/mapwithai/buildings")
async def options_buildings():
    """CORS preflight対応"""
    return Response(
        content="",
        status_code=200,
        headers={
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
            "Access-Control-Allow-Headers": "Content-Type, Authorization, X-Requested-With",
            "Access-Control-Max-Age": "86400",
        }
    )


@app.get("/api/mapwithai/coverage")
async def get_coverage():
    """
    Plateau対応エリアのGeoJSON FeatureCollection を返す

    マテリアライズドビュー plateau_coverage から
    都市単位の凸包ポリゴンを取得して返却。

    Returns:
        FeatureCollection (各Featureは1都市の凸包ポリゴン)
            properties: city_code, building_count

    キャッシュ:
        データはマテリアライズドビュー化済みのため高速。
        コンテンツは都市の追加・パージ時のみ変化する。
    """
    try:
        mgr = CoverageManager(api.database_url)
        geojson = mgr.get_coverage_geojson()
        return Response(
            content=__import__('json').dumps(geojson, ensure_ascii=False),
            media_type="application/json",
            headers={
                # クライアント側で長期キャッシュ（コンテンツ変化はまれ）
                "Cache-Control": "public, max-age=3600",
                "Access-Control-Allow-Origin": "*",
            },
        )
    except psycopg2.errors.UndefinedTable:
        raise HTTPException(
            status_code=503,
            detail="plateau_coverage view not initialized. Run: python plateau_coverage.py --init"
        )
    except Exception as e:
        logger.error(f"Coverage endpoint error: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/mapwithai/buildings")
async def get_buildings(
    bbox: str,
    limit: int = 1000,
    city: Optional[str] = None,
    use_intersects: bool = True
):
    """
    RapiD互換の建物データ取得（OSM XML形式）

    Parameters:
        bbox: "min_lon,min_lat,max_lon,max_lat"形式
        limit: 最大取得件数
        use_intersects: True=ST_Intersects, False=ST_Contains(centroid)
    """
    try:
        coords = [float(x.strip()) for x in bbox.split(',')]
        if len(coords) != 4:
            raise ValueError("bbox must have 4 coordinates")

        min_lon, min_lat, max_lon, max_lat = coords

        # バリデーション
        if not (-180 <= min_lon <= 180 and -180 <= max_lon <= 180):
            raise ValueError("Longitude must be between -180 and 180")
        if not (-90 <= min_lat <= 90 and -90 <= max_lat <= 90):
            raise ValueError("Latitude must be between -90 and 90")
        if min_lon >= max_lon or min_lat >= max_lat:
            raise ValueError("Invalid bbox: min values must be less than max values")

        buildings = api.get_buildings_in_bbox(
            min_lon, min_lat, max_lon, max_lat, limit, city,
            use_intersects=use_intersects
        )

        # 空データ
        if not buildings:
            empty_osm = '<?xml version="1.0" encoding="UTF-8"?>\n<osm version="0.6" generator="osmfj-plateau-api"></osm>'
            return Response(
                content=empty_osm,
                media_type="application/xml",
                headers={
                    "Content-Type": "application/xml; charset=utf-8",
                    "Access-Control-Allow-Origin": "*",
                    "Cache-Control": "public, max-age=300",
                }
            )

        osm_xml = api.buildings_to_osm_xml(buildings)

        # XML検証
        try:
            if osm_xml.startswith('\ufeff'):
                osm_xml = osm_xml[1:]
            osm_xml = re.sub(r'[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]', '', osm_xml)
            ET.fromstring(osm_xml)
        except ET.ParseError as e:
            logger.error(f"XML構文エラー: {e}")
            fallback_xml = '<?xml version="1.0" encoding="UTF-8"?>\n<osm version="0.6" generator="osmfj-plateau-api-fallback"></osm>'
            return Response(
                content=fallback_xml,
                media_type="application/xml",
                headers={
                    "Content-Type": "application/xml; charset=utf-8",
                    "Access-Control-Allow-Origin": "*",
                }
            )

        xml_bytes = osm_xml.encode('utf-8')
        etag = f'"{hashlib.md5(f"{bbox}-{limit}-{len(buildings)}".encode()).hexdigest()}"'

        return Response(
            content=xml_bytes,
            media_type="application/xml",
            headers={
                "Content-Type": "application/xml; charset=utf-8",
                "Access-Control-Allow-Origin": "*",
                "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
                "Cache-Control": "public, max-age=300",
                "ETag": etag,
                "Content-Length": str(len(xml_bytes)),
                "X-Buildings-Count": str(len(buildings)),
            }
        )

    except ValueError as e:
        raise HTTPException(status_code=400, detail=f"Invalid parameters: {str(e)}")
    except Exception as e:
        logger.error(f"API error: {e}")
        raise HTTPException(status_code=500, detail=f"Internal server error: {str(e)}")


@app.get("/api/mapwithai/fude")
async def get_fude(bbox: str, limit: int = fude_api.FUDE_DEFAULT_LIMIT):
    """
    範囲内の筆ポリゴン（OSM XML形式）

    Parameters:
        bbox: "min_lon,min_lat,max_lon,max_lat"形式。幅と高さは FUDE_MAX_BBOX_SPAN_DEG まで
        limit: 最大取得件数（1 から FUDE_MAX_LIMIT）
    """
    try:
        coords = [float(x.strip()) for x in bbox.split(',')]
        if len(coords) != 4:
            raise ValueError("bbox must have 4 coordinates")
        min_lon, min_lat, max_lon, max_lat = coords

        if not (-180 <= min_lon <= 180 and -180 <= max_lon <= 180):
            raise ValueError("Longitude must be between -180 and 180")
        if not (-90 <= min_lat <= 90 and -90 <= max_lat <= 90):
            raise ValueError("Latitude must be between -90 and 90")
        if min_lon >= max_lon or min_lat >= max_lat:
            raise ValueError("Invalid bbox: min values must be less than max values")
        span = fude_api.FUDE_MAX_BBOX_SPAN_DEG
        # 浮動小数点の誤差で、ちょうど上限の幅が弾かれないようにする
        if max_lon - min_lon > span + 1e-9 or max_lat - min_lat > span + 1e-9:
            raise ValueError(f"bbox width and height must be at most {span} degrees")
        if not (1 <= limit <= fude_api.FUDE_MAX_LIMIT):
            raise ValueError(f"limit must be between 1 and {fude_api.FUDE_MAX_LIMIT}")
    except ValueError as e:
        raise HTTPException(status_code=400, detail=f"Invalid parameters: {str(e)}")

    conn = None
    try:
        conn = api.get_connection()
        # 上限を超えたかを知るため、1 件多く読む
        rows = fude_api.get_fude_in_bbox(
            conn, min_lon, min_lat, max_lon, max_lat, limit + 1
        )
        truncated = len(rows) > limit
        rows = rows[:limit]

        xml_bytes = fude_api.fude_to_osm_xml(rows).encode('utf-8')
        return Response(
            content=xml_bytes,
            media_type="application/xml",
            headers={
                "Content-Type": "application/xml; charset=utf-8",
                "Access-Control-Allow-Origin": "*",
                "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
                "Cache-Control": "public, max-age=300",
                "Content-Length": str(len(xml_bytes)),
                "X-Fude-Count": str(len(rows)),
                "X-Fude-Truncated": "true" if truncated else "false",
            }
        )

    except HTTPException:
        raise
    except Exception as e:
        # DB のエラー文は公開側に出さず、ログにだけ残す
        logger.error(f"Fude API error: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Internal server error")
    finally:
        if conn is not None:
            conn.close()


if __name__ == "__main__":
    logger.info("OSMFJ Plateau API サーバー起動...")
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")

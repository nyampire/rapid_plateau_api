"""
農林水産省 筆ポリゴンの配布データ（GeoJSON）を 1 地物ずつ読む。

配布ファイルは 1 行に 1 地物の形をしている。
1 行目の先頭に `{"type":"FeatureCollection","features":[` が付き、
各行は `,` で、最終行は `]}` で終わる。全体を json.load せず、1 行ずつ解釈する。
"""

import argparse
import gzip
import json
import logging
import os
import re
import zlib
from typing import Iterator, NamedTuple, Optional

import psycopg2
from psycopg2.extras import execute_values

logger = logging.getLogger(__name__)

PREAMBLE = '{"type":"FeatureCollection","features":['
# 取り込む land_type（100: 田、200: 畑）
IMPORT_LAND_TYPES = (100, 200)
_FILENAME_RE = re.compile(r'^(\d{4})_(\d{5})\d\.json(\.gz)?$')


class FudeFormatError(ValueError):
    """配布データの行を解釈できないときの例外。"""


class YearMismatchError(RuntimeError):
    """同じ市町村に別の年度の行がすでにあるときの例外。"""


class ImportStats(NamedTuple):
    written: int
    skipped: int


class FudeRow(NamedTuple):
    polygon_uuid: str
    city_code: str
    land_type: int
    issue_year: int
    edit_year: Optional[int]
    geometry_json: str  # crs を除いた geometry の JSON 文字列


def parse_fude_filename(path: str) -> tuple[int, str]:
    """`2026_162043.json.gz` から (年度, 5 桁の市町村コード) を返す。"""
    m = _FILENAME_RE.match(os.path.basename(path))
    if not m:
        raise ValueError(f'筆ポリゴンのファイル名の形ではありません: {path}')
    return int(m.group(1)), m.group(2)


def iter_fude_features(path: str) -> Iterator[dict]:
    """GeoJSON の地物を 1 件ずつ返す。`.json.gz` と `.json` を受け付ける。

    行を解釈できない、ファイルが途中で切れている、gzip や文字コードが壊れている
    場合は FudeFormatError を送出する。
    """
    opener = gzip.open if path.endswith('.gz') else open
    n = 0
    saw_end = False
    try:
        with opener(path, 'rt', encoding='utf-8') as f:
            for n, raw in enumerate(f, start=1):
                line = raw.rstrip('\r\n')
                if n == 1:
                    if not line.startswith(PREAMBLE):
                        raise FudeFormatError(
                            f'{path} line 1: 1 行 1 地物の形ではありません')
                    line = line[len(PREAMBLE):]
                if line.endswith(']}'):
                    line = line[:-2]
                    saw_end = True
                elif line.endswith(','):
                    line = line[:-1]
                if line.strip():
                    try:
                        feature = json.loads(line)
                    except json.JSONDecodeError as e:
                        raise FudeFormatError(f'{path} line {n}: {e}') from e
                    if not isinstance(feature, dict):
                        raise FudeFormatError(
                            f'{path} line {n}: 地物が JSON オブジェクトではありません')
                    yield feature
                if saw_end:
                    break
    except (EOFError, gzip.BadGzipFile, zlib.error, UnicodeDecodeError) as e:
        raise FudeFormatError(
            f'{path} line {n + 1} 付近: ファイルが壊れています: {type(e).__name__}: {e}') from e
    if not saw_end:
        raise FudeFormatError(
            f'{path} line {n}: 終端の `]}}` がありません（ファイルが途中で切れています）')


def feature_to_row(feature: dict, city_code: str) -> Optional[FudeRow]:
    """取り込む地物だけ FudeRow にする。対象外は None。"""
    props = feature.get('properties') or {}
    geom = feature.get('geometry') or {}
    uuid = props.get('polygon_uuid')
    issue_year = props.get('issue_year')
    if not uuid or issue_year is None:
        return None
    if props.get('land_type') not in IMPORT_LAND_TYPES:
        return None
    if geom.get('type') != 'Polygon' or len(geom.get('coordinates') or []) != 1:
        return None
    geom = {k: v for k, v in geom.items() if k != 'crs'}
    return FudeRow(
        polygon_uuid=uuid,
        city_code=city_code,
        land_type=props['land_type'],
        issue_year=issue_year,
        edit_year=props.get('edit_year'),
        geometry_json=json.dumps(geom, separators=(',', ':')),
    )


# id は way の ID にする整数。polygon_uuid は文字列なので別に持つ。上書きしても id は変わらない
_CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS fude_polygons (
    id           BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
    polygon_uuid UUID PRIMARY KEY,
    city_code    TEXT NOT NULL,
    land_type    SMALLINT NOT NULL CHECK (land_type IN (100, 200)),
    issue_year   SMALLINT NOT NULL,
    edit_year    SMALLINT,
    geom         geometry(Polygon, 4326) NOT NULL
)
"""

_UPSERT_SQL = """
INSERT INTO fude_polygons
    (polygon_uuid, city_code, land_type, issue_year, edit_year, geom)
VALUES %s
ON CONFLICT (polygon_uuid) DO UPDATE SET
    city_code = EXCLUDED.city_code,
    land_type = EXCLUDED.land_type,
    issue_year = EXCLUDED.issue_year,
    edit_year = EXCLUDED.edit_year,
    geom = EXCLUDED.geom
"""
_UPSERT_TEMPLATE = '(%s, %s, %s, %s, %s, ST_SetSRID(ST_GeomFromGeoJSON(%s), 4326))'


_CITY_CODE_INDEX_SQL = ('CREATE INDEX IF NOT EXISTS fude_polygons_city_code_idx '
                        'ON fude_polygons (city_code)')


def ensure_schema(conn) -> None:
    """表が無ければ作る。

    市町村コードの索引は小さいので、年度の確認が速くなるよう最初から作る。
    空間索引は取り込みのあとに create_indexes で作る。
    """
    with conn.cursor() as cur:
        cur.execute(_CREATE_TABLE_SQL)
        cur.execute(_CITY_CODE_INDEX_SQL)
    conn.commit()


def create_indexes(conn) -> None:
    """空間索引を作り（市町村コードの索引は無ければ作る）、統計を更新する。"""
    with conn.cursor() as cur:
        cur.execute('CREATE INDEX IF NOT EXISTS fude_polygons_geom_gist '
                    'ON fude_polygons USING GIST (geom)')
        cur.execute(_CITY_CODE_INDEX_SQL)
        cur.execute('ANALYZE fude_polygons')
    conn.commit()


def _check_year(cur, city_code: str, file_year: int) -> None:
    cur.execute('SELECT DISTINCT issue_year FROM fude_polygons WHERE city_code = %s',
                (city_code,))
    db_years = sorted(r[0] for r in cur.fetchall())
    if any(y != file_year for y in db_years):
        raise YearMismatchError(
            f'市町村 {city_code} には {db_years} 年度の行がすでにあり、'
            f'ファイルは {file_year} 年度です。'
            '古い年度の行を消してから入れ直してください。')


def _flush(cur, batch: dict) -> None:
    # 同じ UUID が 1 回の書き込みに 2 つあると ON CONFLICT が失敗するので、後勝ちで 1 つにする
    execute_values(cur, _UPSERT_SQL, list(batch.values()), template=_UPSERT_TEMPLATE)
    batch.clear()


def import_file(conn, path: str, batch_size: int = 5000) -> ImportStats:
    """市町村 1 ファイルを 1 つのトランザクションで書く。

    途中切れは最後まで読まないと分からないため、例外が出たらすべて取り消す。
    """
    _, city_code = parse_fude_filename(path)
    written = skipped = 0
    batch: dict = {}
    checked = False
    try:
        with conn.cursor() as cur:
            for feature in iter_fude_features(path):
                row = feature_to_row(feature, city_code)
                if row is None:
                    skipped += 1
                    continue
                if not checked:
                    _check_year(cur, city_code, row.issue_year)
                    checked = True
                batch[row.polygon_uuid] = (
                    row.polygon_uuid, row.city_code, row.land_type,
                    row.issue_year, row.edit_year, row.geometry_json)
                written += 1
                if len(batch) >= batch_size:
                    _flush(cur, batch)
            if batch:
                _flush(cur, batch)
    except BaseException:
        conn.rollback()
        raise
    conn.commit()
    return ImportStats(written=written, skipped=skipped)


def main() -> None:
    parser = argparse.ArgumentParser(description='筆ポリゴンを fude_polygons 表に取り込む')
    parser.add_argument('--postgres-url', required=True)
    parser.add_argument('--create-indexes', action='store_true',
                        help='全ファイルのあとに空間索引を作る')
    parser.add_argument('files', nargs='+', metavar='FILE')
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')

    conn = psycopg2.connect(args.postgres_url)
    try:
        ensure_schema(conn)
        for path in args.files:
            _, city_code = parse_fude_filename(path)
            stats = import_file(conn, path)
            logger.info('市町村 %s: 書いた %d 件、飛ばした %d 件',
                        city_code, stats.written, stats.skipped)
        if args.create_indexes:
            create_indexes(conn)
            logger.info('索引を作りました')
    finally:
        conn.close()


if __name__ == '__main__':
    main()

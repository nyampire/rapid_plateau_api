"""
農林水産省 筆ポリゴンの配布データ（GeoJSON）を 1 地物ずつ読む。

配布ファイルは 1 行に 1 地物の形をしている。
1 行目の先頭に `{"type":"FeatureCollection","features":[` が付き、
各行は `,` で、最終行は `]}` で終わる。全体を json.load せず、1 行ずつ解釈する。
"""

import gzip
import json
import os
import re
import zlib
from typing import Iterator, NamedTuple, Optional

PREAMBLE = '{"type":"FeatureCollection","features":['
# 取り込む land_type（100: 田、200: 畑）
IMPORT_LAND_TYPES = (100, 200)
_FILENAME_RE = re.compile(r'^(\d{4})_(\d{5})\d\.json(\.gz)?$')


class FudeFormatError(ValueError):
    """配布データの行を解釈できないときの例外。"""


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

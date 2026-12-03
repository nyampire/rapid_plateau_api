"""
fude_import.py のテスト
"""

import gzip
import json

import pytest

from fude_import import (
    FudeFormatError,
    feature_to_row,
    iter_fude_features,
    parse_fude_filename,
)

RING = [[141.0, 43.0], [141.1, 43.0], [141.1, 43.1], [141.0, 43.0]]
HOLE = [[141.02, 43.02], [141.04, 43.02], [141.04, 43.04], [141.02, 43.02]]


def feat(uuid, land_type=100, edit_year=2020, issue_year=2026,
         geometry_type='Polygon', rings=1, polygon_uuid='__same__'):
    """実物と同じ属性と crs つきの geometry を持つ地物を作る。"""
    if polygon_uuid == '__same__':
        polygon_uuid = uuid
    return {
        'type': 'Feature',
        'geometry': {
            'type': geometry_type,
            'crs': {'type': 'name', 'properties': {'name': 'EPSG:6668'}},
            'coordinates': [RING, HOLE][:rings],
        },
        'properties': {
            'polygon_uuid': polygon_uuid,
            'land_type': land_type,
            'issue_year': issue_year,
            'edit_year': edit_year,
            'history': '{}',
            'local_government_cd': '162043',
        },
    }


def line_of(feature):
    return json.dumps(feature, separators=(',', ':'), ensure_ascii=False)


def _raw_lines(lines):
    """前置き、行末の `,`、最終行の `]}` を実物と同じ形で付ける（末尾改行なし）。"""
    out = []
    for i, line in enumerate(lines):
        prefix = '{"type":"FeatureCollection","features":[' if i == 0 else ''
        suffix = ']}' if i == len(lines) - 1 else ','
        out.append(prefix + line + suffix)
    return '\n'.join(out)


def write_fude_gz(tmp_path, name, features):
    return write_fude_raw(tmp_path, name, [line_of(f) for f in features])


def write_fude_raw(tmp_path, name, lines):
    """lines は装飾なしの各行。壊れた行もそのまま書く。"""
    path = tmp_path / name
    with gzip.open(path, 'wt', encoding='utf-8') as f:
        f.write(_raw_lines(lines))
    return str(path)


def test_parse_fude_filename():
    assert parse_fude_filename('/x/2026_162043.json.gz') == (2026, '16204')
    assert parse_fude_filename('2026_011011.json') == (2026, '01101')
    with pytest.raises(ValueError):
        parse_fude_filename('2026_16.zip')


def test_iter_reads_every_feature_in_line_format(tmp_path):
    path = write_fude_gz(tmp_path, '2026_162043.json.gz', [feat('a'), feat('b'), feat('c')])
    assert [f['properties']['polygon_uuid'] for f in iter_fude_features(path)] == ['a', 'b', 'c']


def test_iter_single_feature_file(tmp_path):
    # 1 行目が前置きと最終行の `]}` を兼ねる
    path = write_fude_gz(tmp_path, '2026_162043.json.gz', [feat('a')])
    assert len(list(iter_fude_features(path))) == 1


def test_iter_reports_line_number_on_broken_line(tmp_path):
    path = write_fude_raw(tmp_path, '2026_162043.json.gz', [line_of(feat('a')), '{"type":"Feat'])
    with pytest.raises(FudeFormatError, match='line 2'):
        list(iter_fude_features(path))


def test_iter_rejects_pretty_printed_geojson(tmp_path):
    path = tmp_path / '2026_162043.json'
    path.write_text(json.dumps({'type': 'FeatureCollection', 'features': [feat('a')]}, indent=2))
    with pytest.raises(FudeFormatError):
        list(iter_fude_features(str(path)))


def test_feature_to_row_paddy():
    row = feature_to_row(feat('a', land_type=100, edit_year=2020), '16204')
    assert row.polygon_uuid == 'a' and row.land_type == 100 and row.issue_year == 2026
    assert row.edit_year == 2020 and row.city_code == '16204'
    assert 'crs' not in json.loads(row.geometry_json)


@pytest.mark.parametrize('bad', [
    {'land_type': 300},                          # 田でも畑でもない
    {'geometry_type': 'MultiPolygon'},
    {'rings': 2},                                # 穴を持つ
    {'polygon_uuid': None},
])
def test_feature_to_row_skips_unexpected(bad):
    assert feature_to_row(feat('a', **bad), '16204') is None


def test_iter_detects_truncated_file(tmp_path):
    # 最終行が `,` で終わる（`]}` を見ずに終わる）
    body = '{"type":"FeatureCollection","features":[' + line_of(feat('a')) + ',\n' + line_of(feat('b')) + ','
    plain = tmp_path / '2026_162043.json'
    plain.write_text(body)
    with pytest.raises(FudeFormatError, match='途中で切れ'):
        list(iter_fude_features(str(plain)))
    gz = tmp_path / '2026_162044.json.gz'
    with gzip.open(gz, 'wt', encoding='utf-8') as f:
        f.write(body)
    with pytest.raises(FudeFormatError, match='途中で切れ'):
        list(iter_fude_features(str(gz)))


def test_iter_wraps_truncated_gzip(tmp_path):
    path = write_fude_gz(tmp_path, '2026_162043.json.gz', [feat(str(i)) for i in range(200)])
    data = open(path, 'rb').read()
    cut = tmp_path / '2026_162044.json.gz'
    cut.write_bytes(data[:len(data) // 2])
    with pytest.raises(FudeFormatError, match='2026_162044'):
        list(iter_fude_features(str(cut)))


def test_iter_wraps_corrupt_gzip(tmp_path):
    path = tmp_path / '2026_162043.json.gz'
    path.write_bytes(b'this is not gzip data at all')
    with pytest.raises(FudeFormatError):
        list(iter_fude_features(str(path)))


def test_iter_wraps_invalid_utf8(tmp_path):
    path = tmp_path / '2026_162043.json'
    good = '{"type":"FeatureCollection","features":[' + line_of(feat('a')) + ',\n'
    path.write_bytes(good.encode() + b'\xff\xfe broken,\n')
    with pytest.raises(FudeFormatError, match='UnicodeDecodeError'):
        list(iter_fude_features(str(path)))


def test_iter_rejects_non_object_line(tmp_path):
    path = write_fude_raw(tmp_path, '2026_162043.json.gz', ['[1,2]'])
    with pytest.raises(FudeFormatError, match='line 1'):
        list(iter_fude_features(path))

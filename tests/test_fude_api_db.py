"""
fude_api.get_fude_in_bbox の統合試験（PostGIS が要る。--run-integration で走らせる）
"""

import pytest
import psycopg2
from psycopg2.extras import RealDictCursor

from fude_api import get_fude_in_bbox
from fude_import import import_file
from tests.test_fude_import import feat, write_fude_gz

pytestmark = pytest.mark.integration

UA = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa'
UB = 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb'
UC = 'cccccccc-cccc-4ccc-8ccc-cccccccccccc'


def square(lon, lat, size=0.001):
    return [[lon, lat], [lon + size, lat], [lon + size, lat + size],
            [lon, lat + size], [lon, lat]]


def _feature(uuid, ring, land_type=100):
    f = feat(uuid, land_type=land_type)
    f['geometry']['coordinates'] = [ring]
    return f


@pytest.fixture
def three_fude(fresh_fude_schema, tmp_path):
    ring_a = [[141.1234567, 43.1234567], [141.1244567, 43.1234567],
              [141.1244567, 43.1244567], [141.1234567, 43.1234567]]
    path = write_fude_gz(tmp_path, '2026_162043.json.gz', [
        _feature(UA, ring_a, land_type=100),
        _feature(UB, square(141.2, 43.2), land_type=200),
        _feature(UC, square(150.0, 35.0)),   # 範囲外
    ])
    import_file(fresh_fude_schema, path)
    return fresh_fude_schema


def test_returns_only_fude_touching_bbox_in_id_order(three_fude):
    rows = get_fude_in_bbox(three_fude, 141.0, 43.0, 141.5, 43.5, 100)
    assert [r['polygon_uuid'] for r in rows] == [UA, UB]
    assert [r['id'] for r in rows] == sorted(r['id'] for r in rows)
    assert rows[0]['land_type'] == 100 and rows[1]['land_type'] == 200
    assert rows[0]['issue_year'] == 2026
    assert isinstance(rows[0]['polygon_uuid'], str)


def test_limit(three_fude):
    rows = get_fude_in_bbox(three_fude, 141.0, 43.0, 141.5, 43.5, 1)
    assert [r['polygon_uuid'] for r in rows] == [UA]


def test_bbox_touching_edge_counts(three_fude):
    rows = get_fude_in_bbox(three_fude, 141.1244567, 43.1234567, 141.3, 43.3, 100)
    assert UA in [r['polygon_uuid'] for r in rows]


def test_ring_coordinates_match_to_seven_digits(three_fude):
    rows = get_fude_in_bbox(three_fude, 141.12, 43.12, 141.13, 43.13, 100)
    assert len(rows) == 1
    assert rows[0]['ring'] == [(141.1234567, 43.1234567), (141.1244567, 43.1234567),
                               (141.1244567, 43.1244567), (141.1234567, 43.1234567)]


def test_works_with_real_dict_cursor_connection(three_fude, integration_db_url):
    conn = psycopg2.connect(integration_db_url, cursor_factory=RealDictCursor)
    try:
        rows = get_fude_in_bbox(conn, 141.0, 43.0, 141.5, 43.5, 100)
    finally:
        conn.close()
    assert [r['polygon_uuid'] for r in rows] == [UA, UB]
    assert rows[0]['ring'][0] == (141.1234567, 43.1234567)

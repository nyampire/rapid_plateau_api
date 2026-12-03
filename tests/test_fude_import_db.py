"""
fude_import.py の統合試験（PostGIS が要る。--run-integration で走らせる）
"""

import uuid

import pytest

from fude_import import (
    FudeFormatError,
    ImportStats,
    YearMismatchError,
    create_indexes,
    import_file,
)
from tests.test_fude_import import feat, line_of, write_fude_gz, write_fude_raw

pytestmark = pytest.mark.integration

U1 = '11111111-1111-4111-8111-111111111111'
U2 = '22222222-2222-4222-8222-222222222222'
# 1 回の書き込み（5000 件）を超える件数
UUIDS_7000 = [str(uuid.uuid4()) for _ in range(7000)]


def _one(conn, sql, params=None):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchone()[0]


def count_rows(conn, city_code=None):
    if city_code is None:
        return _one(conn, 'SELECT count(*) FROM fude_polygons')
    return _one(conn, 'SELECT count(*) FROM fude_polygons WHERE city_code = %s', (city_code,))


def srid_of_all(conn):
    with conn.cursor() as cur:
        cur.execute('SELECT DISTINCT ST_SRID(geom) FROM fude_polygons')
        return {r[0] for r in cur.fetchall()}


def id_of(conn, uuid_):
    return _one(conn, 'SELECT id FROM fude_polygons WHERE polygon_uuid = %s', (uuid_,))


def land_type_of(conn, uuid_):
    return _one(conn, 'SELECT land_type FROM fude_polygons WHERE polygon_uuid = %s', (uuid_,))


def index_names(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT indexname FROM pg_indexes WHERE tablename = 'fude_polygons'")
        return {r[0] for r in cur.fetchall()}


def test_import_writes_rows(fresh_fude_schema, tmp_path):
    path = write_fude_gz(tmp_path, '2026_162043.json.gz', [feat(U1, land_type=100), feat(U2, land_type=200)])
    stats = import_file(fresh_fude_schema, path)
    assert stats == ImportStats(written=2, skipped=0)
    assert count_rows(fresh_fude_schema, city_code='16204') == 2
    assert srid_of_all(fresh_fude_schema) == {4326}


def test_reimport_same_year_is_idempotent(fresh_fude_schema, tmp_path):
    path = write_fude_gz(tmp_path, '2026_162043.json.gz', [feat(U1)])
    import_file(fresh_fude_schema, path)
    id_before = id_of(fresh_fude_schema, U1)
    import_file(fresh_fude_schema, path)
    assert count_rows(fresh_fude_schema) == 1
    assert id_of(fresh_fude_schema, U1) == id_before


def test_duplicate_uuid_in_one_batch_keeps_last(fresh_fude_schema, tmp_path):
    path = write_fude_gz(tmp_path, '2026_162043.json.gz', [feat(U1, land_type=100), feat(U1, land_type=200)])
    import_file(fresh_fude_schema, path)
    assert land_type_of(fresh_fude_schema, U1) == 200


def test_other_year_for_same_city_is_refused(fresh_fude_schema, tmp_path):
    import_file(fresh_fude_schema, write_fude_gz(tmp_path, '2026_162043.json.gz', [feat(U1)]))
    newer = write_fude_gz(tmp_path, '2027_162043.json.gz', [feat(U2, issue_year=2027)])
    with pytest.raises(YearMismatchError, match='16204'):
        import_file(fresh_fude_schema, newer)
    assert count_rows(fresh_fude_schema) == 1


def test_broken_file_leaves_no_rows(fresh_fude_schema, tmp_path):
    lines = [line_of(feat(u)) for u in UUIDS_7000] + ['{"type":"Feat']
    path = write_fude_raw(tmp_path, '2026_162043.json.gz', lines)  # 1 回目の書き込み (5000 件) のあとで壊れる
    with pytest.raises(FudeFormatError):
        import_file(fresh_fude_schema, path)
    assert count_rows(fresh_fude_schema) == 0


def test_skipped_features_are_counted(fresh_fude_schema, tmp_path):
    path = write_fude_gz(tmp_path, '2026_162043.json.gz', [feat(U1), feat(U2, land_type=300)])
    assert import_file(fresh_fude_schema, path) == ImportStats(written=1, skipped=1)


def test_create_indexes_is_repeatable(fresh_fude_schema):
    create_indexes(fresh_fude_schema)
    create_indexes(fresh_fude_schema)
    assert {'fude_polygons_geom_gist', 'fude_polygons_city_code_idx'} <= index_names(fresh_fude_schema)


def test_city_code_index_exists_before_data_but_gist_does_not(fresh_fude_schema):
    names = index_names(fresh_fude_schema)
    assert 'fude_polygons_city_code_idx' in names
    assert 'fude_polygons_geom_gist' not in names

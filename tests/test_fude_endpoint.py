"""
GET /api/mapwithai/fude のテスト（DB なし）

osmfj_plateau_api は読み込み時に DB へつなぐので、
読み込み前に psycopg2.connect を差し替える。
"""

import sys
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient

import fude_api
from tests.test_fude_xml import row

BBOX = '137.20,36.69,137.21,36.70'


@pytest.fixture(scope='module', autouse=True)
def patch_psycopg2_before_import():
    cursor = MagicMock()
    cursor.fetchone.return_value = ('3.4 USE_GEOS=1',)
    cursor.fetchall.return_value = [('plateau_buildings',), ('plateau_building_nodes',)]
    cursor.__enter__ = MagicMock(return_value=cursor)
    cursor.__exit__ = MagicMock(return_value=None)
    conn = MagicMock()
    conn.cursor.return_value = cursor

    with patch('psycopg2.connect', return_value=conn):
        for mod in list(sys.modules.keys()):
            if mod.startswith('osmfj_plateau_api'):
                del sys.modules[mod]
        yield


@pytest.fixture
def client(patch_psycopg2_before_import):
    import osmfj_plateau_api
    return TestClient(osmfj_plateau_api.app)


@pytest.fixture
def fake_fude(monkeypatch):
    """get_fude_in_bbox を偽物に替える。calls に呼び出しの引数が残る。"""
    class Fake:
        def __init__(self):
            self.calls = []
            self.rows = []
            self.error = None

        def __call__(self, rows=None, error=None):
            self.rows = rows or []
            self.error = error
            return self

    fake = Fake()

    def _get(conn, min_lon, min_lat, max_lon, max_lat, limit):
        fake.calls.append({'bbox': (min_lon, min_lat, max_lon, max_lat), 'limit': limit})
        if fake.error:
            raise fake.error
        return fake.rows

    monkeypatch.setattr(fude_api, 'get_fude_in_bbox', _get)
    return fake


def test_returns_xml_with_count(client, fake_fude):
    fake_fude(rows=[row(id=1), row(id=2)])
    r = client.get(f'/api/mapwithai/fude?bbox={BBOX}')
    assert r.status_code == 200
    assert r.headers['content-type'].startswith('application/xml')
    assert r.headers['x-fude-count'] == '2' and r.headers['x-fude-truncated'] == 'false'
    assert r.headers['access-control-allow-origin'] == '*'
    assert fake_fude.calls[-1]['limit'] == fude_api.FUDE_DEFAULT_LIMIT + 1


def test_truncation_is_reported(client, fake_fude):
    fake_fude(rows=[row(id=i) for i in range(1, 4)])  # limit + 1 件が返った
    r = client.get(f'/api/mapwithai/fude?bbox={BBOX}&limit=2')
    assert r.headers['x-fude-count'] == '2' and r.headers['x-fude-truncated'] == 'true'
    assert r.text.count('<way ') == 2
    assert fake_fude.calls[-1]['limit'] == 3


def test_empty_area_returns_empty_osm(client, fake_fude):
    fake_fude(rows=[])
    r = client.get(f'/api/mapwithai/fude?bbox={BBOX}')
    assert r.status_code == 200 and '<osm' in r.text and r.headers['x-fude-count'] == '0'


@pytest.mark.parametrize('bbox', ['137.2,36.69,137.3,36.70',    # 幅 0.1 度
                                  '137.2,36.69,137.21,36.80',    # 高さ 0.11 度
                                  '137.21,36.69,137.20,36.70',   # min > max
                                  '137.2,36.69,137.21',          # 3 つ
                                  'a,b,c,d'])
def test_bad_bbox_is_400(client, fake_fude, bbox):
    assert client.get(f'/api/mapwithai/fude?bbox={bbox}').status_code == 400
    assert fake_fude.calls == []


@pytest.mark.parametrize('limit', [5001, 0, -1])
def test_limit_out_of_range_is_400(client, fake_fude, limit):
    assert client.get(f'/api/mapwithai/fude?bbox={BBOX}&limit={limit}').status_code == 400


def test_limit_at_max_is_ok(client, fake_fude):
    fake_fude(rows=[])
    r = client.get(f'/api/mapwithai/fude?bbox={BBOX}&limit=5000')
    assert r.status_code == 200
    assert fake_fude.calls[-1]['limit'] == 5001


def test_db_error_is_500_and_connection_closed(client, fake_fude, monkeypatch):
    import osmfj_plateau_api
    conn = MagicMock()
    monkeypatch.setattr(osmfj_plateau_api.api, 'get_connection', lambda: conn)
    fake_fude(error=RuntimeError('db down'))
    r = client.get(f'/api/mapwithai/fude?bbox={BBOX}')
    assert r.status_code == 500
    conn.close.assert_called_once()


def test_connection_closed_on_success(client, fake_fude, monkeypatch):
    import osmfj_plateau_api
    conn = MagicMock()
    monkeypatch.setattr(osmfj_plateau_api.api, 'get_connection', lambda: conn)
    fake_fude(rows=[row(id=1)])
    assert client.get(f'/api/mapwithai/fude?bbox={BBOX}').status_code == 200
    conn.close.assert_called_once()


def test_root_lists_fude(client):
    assert 'fude' in client.get('/').json()['endpoints']


def test_db_error_text_is_not_leaked(client, fake_fude, monkeypatch):
    import psycopg2
    import osmfj_plateau_api
    conn = MagicMock()
    monkeypatch.setattr(osmfj_plateau_api.api, 'get_connection', lambda: conn)
    fake_fude(error=psycopg2.OperationalError('secret table xyz'))
    r = client.get(f'/api/mapwithai/fude?bbox={BBOX}')
    assert r.status_code == 500
    assert 'secret' not in r.text and r.json()['detail'] == 'Internal server error'
    conn.close.assert_called_once()


def test_value_error_from_db_layer_is_500_not_400(client, fake_fude, monkeypatch):
    import osmfj_plateau_api
    conn = MagicMock()
    monkeypatch.setattr(osmfj_plateau_api.api, 'get_connection', lambda: conn)
    fake_fude(error=ValueError('boom'))
    r = client.get(f'/api/mapwithai/fude?bbox={BBOX}')
    assert r.status_code == 500 and 'boom' not in r.text
    conn.close.assert_called_once()


def test_connection_failure_detail_passes_through(client, fake_fude, monkeypatch):
    import osmfj_plateau_api
    from fastapi import HTTPException

    def _fail():
        raise HTTPException(status_code=500, detail='Database connection failed')

    monkeypatch.setattr(osmfj_plateau_api.api, 'get_connection', _fail)
    r = client.get(f'/api/mapwithai/fude?bbox={BBOX}')
    assert r.status_code == 500 and r.json()['detail'] == 'Database connection failed'


def test_bbox_span_exactly_at_limit_is_ok(client, fake_fude):
    fake_fude(rows=[])
    assert client.get('/api/mapwithai/fude?bbox=137.20,36.69,137.22,36.70').status_code == 200


def test_bbox_span_just_over_limit_is_400(client, fake_fude):
    assert client.get('/api/mapwithai/fude?bbox=137.20,36.69,137.2201,36.70').status_code == 400

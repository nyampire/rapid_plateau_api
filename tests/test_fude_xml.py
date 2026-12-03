"""
fude_api.fude_to_osm_xml のテスト（DB なし）
"""

import xml.etree.ElementTree as ET

from fude_api import (
    FUDE_MAX_RING_NODES,
    fude_node_id,
    fude_to_osm_xml,
    fude_way_id,
)

U1 = '11111111-1111-4111-8111-111111111111'
SQUARE = [(141.0, 43.0), (141.1, 43.0), (141.1, 43.1), (141.0, 43.1), (141.0, 43.0)]


def ring_of(n):
    """異なる n 点に、始点と同じ終点を足した環を返す。"""
    pts = [(141.0 + i * 1e-6, 43.0 + (i % 7) * 1e-6) for i in range(n)]
    return pts + [pts[0]]


def row(id, land_type=100, ring=SQUARE, polygon_uuid=U1, issue_year=2026):
    return {'id': id, 'polygon_uuid': polygon_uuid, 'land_type': land_type,
            'issue_year': issue_year, 'ring': ring}


def _way(xml, way_id):
    root = ET.fromstring(xml)
    for w in root.findall('way'):
        if w.get('id') == str(way_id):
            return w
    raise AssertionError(f'way {way_id} not found')


def tags_of_way(xml, way_id):
    return {t.get('k'): t.get('v') for t in _way(xml, way_id).findall('tag')}


def node_refs_of_way(xml, way_id):
    return [int(n.get('ref')) for n in _way(xml, way_id).findall('nd')]


def way_ids(xml):
    return {int(w.get('id')) for w in ET.fromstring(xml).findall('way')}


def test_paddy_tags():
    xml = fude_to_osm_xml([row(id=1, land_type=100)])
    assert tags_of_way(xml, fude_way_id(1)) == {
        'landuse': 'farmland', 'farmland': 'paddy', 'crop': 'rice',
        'fude:polygon_uuid': U1, 'fude:issue_year': '2026'}


def test_field_tags():
    xml = fude_to_osm_xml([row(id=2, land_type=200)])
    assert tags_of_way(xml, fude_way_id(2)) == {
        'landuse': 'farmland', 'fude:polygon_uuid': U1, 'fude:issue_year': '2026'}


def test_way_is_closed_on_its_first_node():
    xml = fude_to_osm_xml([row(id=3, ring=SQUARE)])
    refs = node_refs_of_way(xml, fude_way_id(3))
    assert len(refs) == 5 and refs[0] == refs[-1] and len(set(refs)) == 4


def test_neighbouring_fude_do_not_share_nodes():
    xml = fude_to_osm_xml([row(id=4, ring=SQUARE), row(id=5, ring=SQUARE)])
    assert not set(node_refs_of_way(xml, fude_way_id(4))) & set(node_refs_of_way(xml, fude_way_id(5)))


def test_node_coordinates_have_seven_digits():
    xml = fude_to_osm_xml([row(id=1, ring=[(141.0, 43.5), (141.1, 43.5), (141.1, 43.6), (141.0, 43.5)])])
    node = ET.fromstring(xml).find('node')
    assert node.get('lat') == '43.5000000' and node.get('lon') == '141.0000000'


def test_ids_stay_outside_plateau_ranges():
    max_plateau_way = 2_147_483_647 * 1000 + 999
    max_plateau_node = 83_200_000_580_000_001
    assert -fude_way_id(1) > max_plateau_way
    assert -fude_way_id(10**9) < 9_007_199_254_740_991     # JavaScript の安全整数
    assert -fude_node_id(1, 0) > max_plateau_node
    assert -fude_node_id(10**9, FUDE_MAX_RING_NODES - 1) < 2**63


def test_ring_too_long_is_left_out(caplog):
    xml = fude_to_osm_xml([row(id=6, ring=ring_of(FUDE_MAX_RING_NODES + 1)), row(id=7)])
    assert way_ids(xml) == {fude_way_id(7)}
    assert 'fude' in caplog.text


def test_ring_at_the_limit_is_left_out_and_logged_once(caplog):
    rows = [row(id=8, ring=ring_of(FUDE_MAX_RING_NODES)),
            row(id=9, ring=ring_of(FUDE_MAX_RING_NODES))]
    xml = fude_to_osm_xml(rows)
    assert way_ids(xml) == set()
    assert len([r for r in caplog.records if r.levelname == 'WARNING']) == 1


def test_ring_just_under_the_limit_is_kept():
    xml = fude_to_osm_xml([row(id=10, ring=ring_of(FUDE_MAX_RING_NODES - 1))])
    assert way_ids(xml) == {fude_way_id(10)}


def test_root_carries_maff_attribution():
    root = ET.fromstring(fude_to_osm_xml([row(id=1)]))
    assert root.get('attribution') == 'https://opendata.fude.maff.go.jp/'
    assert root.get('license') == 'https://opendata.fude.maff.go.jp/'
    assert root.get('copyright') == 'MAFF Japan'
    assert root.get('generator') == 'osmfj-plateau-api'


def test_consecutive_equal_points_after_rounding_are_dropped():
    ring = [(141.0, 43.0), (141.00000001, 43.0), (141.1, 43.0), (141.1, 43.1), (141.0, 43.0)]
    xml = fude_to_osm_xml([row(id=11, ring=ring)])
    refs = node_refs_of_way(xml, fude_way_id(11))
    assert len(refs) == 4 and refs[0] == refs[-1] and len(set(refs)) == 3


def test_last_point_equal_to_first_after_rounding_is_dropped():
    ring = [(141.0, 43.0), (141.1, 43.0), (141.1, 43.1), (141.00000001, 43.0), (141.0, 43.0)]
    xml = fude_to_osm_xml([row(id=12, ring=ring)])
    refs = node_refs_of_way(xml, fude_way_id(12))
    assert len(set(refs)) == 3


def test_fude_with_fewer_than_three_distinct_points_is_left_out(caplog):
    ring = [(141.0, 43.0), (141.00000001, 43.0), (141.1, 43.0), (141.1000000001, 43.0), (141.0, 43.0)]
    xml = fude_to_osm_xml([row(id=13, ring=ring), row(id=14)])
    assert way_ids(xml) == {fude_way_id(14)}
    assert len([r for r in caplog.records if r.levelname == 'WARNING']) == 1

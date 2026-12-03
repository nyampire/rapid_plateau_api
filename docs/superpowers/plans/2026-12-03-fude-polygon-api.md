# 筆ポリゴンの取り込みと配信 実装計画（API のリポジトリ）

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 農林水産省の筆ポリゴンを PostGIS の新しい表に取り込み、範囲を指定して OSM XML で返す窓口を足します。

**Architecture:** 取り込みは新しいファイル `fude_import.py` に置き、市町村ごとの配布データ（`.json.gz`）を 1 行ずつ読んで `fude_polygons` 表へ書きます。配信は新しいファイル `fude_api.py` に読み出しと XML の生成を置き、`osmfj_plateau_api.py` には窓口の関数を 1 つ足すだけにします。PLATEAU の建物の表と処理には手を入れません。

**Tech Stack:** Python 3.12、psycopg2（`execute_values`）、PostgreSQL 16 + PostGIS 3.4、FastAPI、pytest。

**Spec:** `docs/superpowers/specs/2026-12-03-fude-polygon-design.md`

この計画は設計文書のうち、API のリポジトリの部分（取り込みと API）だけを扱います。
Rapid とダッシュボードは、この計画の窓口と表を前提に、別の計画にします。
2019 年の特別許可が 2026 年度の配布データに及ぶことは、2026-12-03 に利用者がメールで確かめました。

## Global Constraints

- 表は `fude_polygons`。PLATEAU の `plateau_buildings` とは分け、建物の表と処理を変えない。
- `history` は DB に持たない。
- 取り込みは 1 回に 1 ファイルを読み、ファイル全体をメモリに載せない。本番の RAM は 1.9 GB。
- 空間索引は全件を入れたあとにまとめて作る。
- 同じ年度のファイルを入れ直しても結果が変わらない（`polygon_uuid` で上書き）。
- 座標系は配布データの EPSG:6668 を EPSG:4326 として持つ（`ST_SetSRID`）。日本の範囲で両者の差は数 cm 以下で、PostGIS の変換も恒等になるため、変換はしない。
- タグは、田が `landuse=farmland`、`farmland=paddy`、`crop=rice`、畑が `landuse=farmland`。`land_type` は 100 が田、200 が畑。
- 窓口は建物と同じく OSM XML を返す。
- OSM の件数や位置を調べるときは Overpass API を呼ばず、手元の PBF を使う。
- 配布データ（`fude/`）は `.gitignore` で除外してある。`git add -A` を使わず、ファイルを名指しで足す。
- コミットメッセージに `Co-Authored-By` の行を付けない。サブエージェントのコミットも同じ。

## 配布データの形（計画のために実測）

設計文書の実測に加えて、次を確かめました。

- ファイル名は `2026_162043.json.gz` の形です。`2026` が年度、`162043` が検査数字つきの 6 桁の市町村コードで、先頭 5 桁（`16204`）が市町村コードです。
- 1 行に 1 地物が入っています。1 行目は `{"type":"FeatureCollection","features":[` で始まり、各行は `,` で終わり、最後の行は `]}` で終わって改行がありません。札幌市中央区（12 地物、11 改行）で確かめました。
- 地物の `geometry` には `crs`（EPSG:6668）が入っています。
- 最大のファイルは `2026_032093.json.gz`（gz で 62 MB）です。

## Review Focus

どのタスクの試験も扱わないと利用者がつまずきやすい入力と、期待する動きです。
それぞれの試験は、受け持つタスクに足してあります。

1. 同じ市町村に別の年度のファイルを入れる。`polygon_uuid` は年度ごとに変わるので、上書きにならず同じ区画が二重に入ります。取り込みを始める前に止め、何も書かない（タスク 2）。
2. 範囲内の筆が件数の上限を超える。黙って切ると、Rapid には筆の無い場所に見えます。応答に切ったことを示すヘッダを付ける（タスク 4）。
3. ファイルが途中で壊れている、または 1 行 1 地物でない（整形し直した GeoJSON など）。途中まで書いて止まると市町村の一部だけが入ります。そのファイルの分は 1 行も残さず、行番号を示して失敗する（タスク 1、タスク 2）。
4. 同じ `polygon_uuid` が 1 回の書き込みの中に 2 度出る。`ON CONFLICT DO UPDATE` は同じ行を 2 度更新できずに失敗します。後に出た方で上書きして続ける（タスク 2）。
5. 筆の way とノードの ID が、PLATEAU の建物の ID と重なる。Rapid は取り込んだ要素の ID をそのまま編集のグラフに入れるので、両方を取り込むと要素が上書きされます。ID の範囲を分ける（タスク 3）。

---

### Task 1: 配布データを 1 地物ずつ読む

**Files:**
- Create: `fude_import.py`
- Test: `tests/test_fude_import.py`

**Interfaces:**
- Produces:
  - `parse_fude_filename(path: str) -> tuple[int, str]`：`(年度, 5 桁の市町村コード)`。形が合わなければ `ValueError`。
  - `iter_fude_features(path: str) -> Iterator[dict]`：GeoJSON の地物を 1 件ずつ返す。`.json.gz` と `.json` を受け付ける。行を解釈できなければ `FudeFormatError`（`ValueError` の派生）を、行番号を含めて送出する。
  - `feature_to_row(feature: dict, city_code: str) -> FudeRow | None`：取り込まない地物は `None`。
  - `FudeRow`（`NamedTuple`）：`polygon_uuid: str`、`city_code: str`、`land_type: int`、`issue_year: int`、`edit_year: int | None`、`geometry_json: str`（`crs` を除いた `geometry` の JSON 文字列）。

- [ ] **Step 1: 失敗する試験を書く**

試験用の配布データは、`tmp_path` に実物と同じ行の形（1 行目に前置き、各行末に `,`、最終行末に `]}`）で `gzip` を使って作ります。

```python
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
```

`feat()`、`line_of()`、`write_fude_gz()`、`write_fude_raw()` は試験ファイルの中の補助関数です。`feat()` は実物と同じ属性（`polygon_uuid`、`land_type`、`issue_year=2026`、`edit_year`、`history`、`local_government_cd`）と `crs` つきの `geometry` を持つ地物を返します。

- [ ] **Step 2: 試験を走らせ、失敗することを確かめる**

Run: `pytest tests/test_fude_import.py -v`
Expected: `ModuleNotFoundError: No module named 'fude_import'` で失敗する。

- [ ] **Step 3: `fude_import.py` に上の 3 つの関数と `FudeRow`、`FudeFormatError` を書く**

`iter_fude_features` は `gzip.open(path, 'rt', encoding='utf-8')` か `open` で 1 行ずつ読み、1 行目の前置き `{"type":"FeatureCollection","features":[` と、行末の `,` または `]}` を外してから `json.loads` します。前置きが無い 1 行目は `FudeFormatError` にします。`json.JSONDecodeError` は `FudeFormatError(f'{path} line {n}: ...')` に包みます。
`feature_to_row` は、`geometry.type` が `Polygon` で環が 1 つ、`land_type` が 100 か 200、`polygon_uuid` と `issue_year` があるものだけを行にします。

- [ ] **Step 4: 試験を走らせ、通ることを確かめる**

Run: `pytest tests/test_fude_import.py -v`
Expected: すべて PASS。

- [ ] **Step 5: コミットする**

```bash
git add fude_import.py tests/test_fude_import.py
git commit -m "feat: 筆ポリゴンの配布データを 1 地物ずつ読む"
```

---

### Task 2: 筆の表を作り、市町村のファイルを書き込む

**Files:**
- Modify: `fude_import.py`
- Modify: `tests/conftest.py`（フィクスチャ `fresh_fude_schema` を足す）
- Test: `tests/test_fude_import_db.py`
- Modify: `README.md`（「データの取り込み」と「データベース」の節に筆の項を足す）

**Interfaces:**
- Consumes: Task 1 の `parse_fude_filename`、`iter_fude_features`、`feature_to_row`、`FudeRow`。
- Produces:
  - 表 `fude_polygons`（下の定義）。Task 3 が読む。
  - `ensure_schema(conn) -> None`：表が無ければ作る。索引は作らない。
  - `create_indexes(conn) -> None`：`fude_polygons_geom_gist`（`GIST (geom)`）と `fude_polygons_city_code_idx`（`(city_code)`）を `IF NOT EXISTS` で作り、`ANALYZE fude_polygons` する。
  - `import_file(conn, path: str, batch_size: int = 5000) -> ImportStats`：1 ファイルを 1 つのトランザクションで書く。
  - `ImportStats`（`NamedTuple`）：`written: int`、`skipped: int`。
  - `YearMismatchError`（`RuntimeError` の派生）。
  - CLI：`python fude_import.py --postgres-url URL [--create-indexes] FILE...`

表の定義です。設計文書の列に、way の ID を作るための整数の `id` を足しました。`polygon_uuid` は文字列なので、そのままでは OSM の負の整数の ID にできないためです。上書きのときに `id` は変わりません。

```sql
CREATE TABLE IF NOT EXISTS fude_polygons (
    id           BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
    polygon_uuid UUID PRIMARY KEY,
    city_code    TEXT NOT NULL,
    land_type    SMALLINT NOT NULL CHECK (land_type IN (100, 200)),
    issue_year   SMALLINT NOT NULL,
    edit_year    SMALLINT,
    geom         geometry(Polygon, 4326) NOT NULL
)
```

- [ ] **Step 1: 統合試験のフィクスチャと、失敗する試験を書く**

`fresh_fude_schema(integration_db_url)` は `CREATE EXTENSION IF NOT EXISTS postgis`、`DROP TABLE IF EXISTS fude_polygons`、`ensure_schema(conn)` を行い、autocommit でない接続を返します。試験にはすべて `@pytest.mark.integration` を付けます。

```python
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
```

補助関数（`write_fude_gz` など）は Task 1 の試験ファイルから import します。

- [ ] **Step 2: 試験を走らせ、失敗することを確かめる**

Run: `PLATEAU_TEST_DATABASE_URL=postgresql:///plateau_api_test pytest tests/test_fude_import_db.py --run-integration -v`
Expected: `ImportError`（`ensure_schema` などが無い）で失敗する。

- [ ] **Step 3: `ensure_schema`、`create_indexes`、`import_file`、CLI を書く**

`import_file` は最初の行を書く前に、`SELECT DISTINCT issue_year FROM fude_polygons WHERE city_code = %s` が最初の地物の年度以外を返したら `YearMismatchError` を送出します。メッセージには市町村コード、DB にある年度、ファイルの年度を入れ、「古い年度の行を消してから入れ直す」ことを書きます。
書き込みは `execute_values` で、テンプレートは `(%s, %s, %s, %s, %s, ST_SetSRID(ST_GeomFromGeoJSON(%s), 4326))`、衝突時は `ON CONFLICT (polygon_uuid) DO UPDATE SET city_code, land_type, issue_year, edit_year, geom` を `EXCLUDED` の値で上書きします。1 回の書き込みの前に、行を `polygon_uuid` をキーにした辞書に入れて後勝ちで重複を除きます。
例外が出たら `conn.rollback()` してから送出し直し、最後まで読めたら `conn.commit()` します。
CLI は最初に `ensure_schema` を呼び、ファイルごとに市町村コード、書いた件数、飛ばした件数をログに出し、`--create-indexes` があれば全ファイルのあとで `create_indexes` を呼びます。

- [ ] **Step 4: 試験を走らせ、通ることを確かめる**

Run: `PLATEAU_TEST_DATABASE_URL=postgresql:///plateau_api_test pytest tests/test_fude_import.py tests/test_fude_import_db.py --run-integration -v`
Expected: すべて PASS。続けて `pytest`（統合試験なし）が、これまでの試験も含めてすべて PASS する。

- [ ] **Step 5: README に取り込みの手順と表の説明を書き、コミットする**

README の「データの取り込み」に `fude_import.py` の使い方（市町村のファイルを並べて渡し、最後に `--create-indexes` を付ける）を、「データベース」に `fude_polygons` の列の表を足します。本番のパスやホスト名は書きません。

```bash
git add fude_import.py tests/conftest.py tests/test_fude_import_db.py README.md
git commit -m "feat: 筆ポリゴンを fude_polygons 表に取り込む"
```

---

### Task 3: 範囲内の筆を読み、OSM XML にする

**Files:**
- Create: `fude_api.py`
- Test: `tests/test_fude_xml.py`（DB なし）、`tests/test_fude_api_db.py`（統合試験）

**Interfaces:**
- Consumes: Task 2 の表 `fude_polygons`、フィクスチャ `fresh_fude_schema`。
- Produces:
  - `FUDE_WAY_ID_OFFSET = 10**13`、`FUDE_NODE_ID_OFFSET = 10**17`、`FUDE_MAX_RING_NODES = 10_000`
  - `fude_way_id(fude_id: int) -> int`：`-(FUDE_WAY_ID_OFFSET + fude_id)`
  - `fude_node_id(fude_id: int, index: int) -> int`：`-(FUDE_NODE_ID_OFFSET + fude_id * FUDE_MAX_RING_NODES + index)`
  - `get_fude_in_bbox(conn, min_lon: float, min_lat: float, max_lon: float, max_lat: float, limit: int) -> list[dict]`：各要素は `id`、`polygon_uuid`（文字列）、`land_type`、`issue_year`、`ring`（`[(lon, lat), ...]`、始点と終点が同じ）。`id` の昇順で、最大 `limit` 件。
  - `fude_to_osm_xml(rows: list[dict]) -> str`

ID の範囲は次の理由で決めました。
PLATEAU の way の ID は `-(建物の id × 1000 + 環の番号)` で、絶対値は最大で約 2.15 × 10^12 です。筆の way は 10^13 から始めるので重なりません。値は JavaScript の安全整数（約 9 × 10^15）に収まります。
PLATEAU のノードの ID は座標から作り、1 から約 8.32 × 10^16 までを隙間なく使うので、筆のノードはその上の 10^17 から始めます。ノードの ID は Rapid では文字列のまま扱われ、OSM の API は int64 で受けるので、この桁で問題ありません（`osmfj_plateau_api.py` の `_node_id` の説明を参照）。
筆のノードは筆ごとに別に振り、隣の筆と同じ座標でも共有しません。設計文書の「隣の筆と点を共有させる処理は作らない」に合わせるためです。

- [ ] **Step 1: 失敗する試験を書く**

```python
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
    xml = fude_to_osm_xml([row(id=3, ring=SQUARE)])  # 始点と終点が同じ 5 点
    refs = node_refs_of_way(xml, fude_way_id(3))
    assert len(refs) == 5 and refs[0] == refs[-1] and len(set(refs)) == 4

def test_neighbouring_fude_do_not_share_nodes():
    xml = fude_to_osm_xml([row(id=4, ring=SQUARE), row(id=5, ring=SQUARE)])
    assert not set(node_refs_of_way(xml, fude_way_id(4))) & set(node_refs_of_way(xml, fude_way_id(5)))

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

def test_root_carries_maff_attribution():
    root = ET.fromstring(fude_to_osm_xml([row(id=1)]))
    assert root.get('attribution') == 'https://opendata.fude.maff.go.jp/'
```

`row()` は `id`、`polygon_uuid`、`land_type`、`issue_year=2026`、`ring` を持つ辞書を返す補助関数、`ring_of(n)` は異なる n 点に終点を足した環を返す補助関数です。Task 4 の試験もこれを import します。

統合試験（`@pytest.mark.integration`）は Task 2 の `import_file` で 3 筆を入れ、`get_fude_in_bbox` が範囲に触れる筆だけを `id` の昇順で返すこと、`limit=1` で 1 件になること、`ring` の座標が 7 桁で元の値と一致することを確かめます。

- [ ] **Step 2: 試験を走らせ、失敗することを確かめる**

Run: `pytest tests/test_fude_xml.py -v`
Expected: `ModuleNotFoundError: No module named 'fude_api'` で失敗する。

- [ ] **Step 3: `fude_api.py` を書く**

`get_fude_in_bbox` の条件は `geom && ST_MakeEnvelope(%s, %s, %s, %s, 4326) AND ST_Intersects(geom, ST_MakeEnvelope(...))`、形は `ST_AsGeoJSON(geom, 7)` で受けて外環の座標を取り出します。
`fude_to_osm_xml` は建物の `buildings_to_osm_xml` と同じ形の `<osm>` を作り、属性は `generator="osmfj-plateau-api"`、`copyright="MAFF Japan"`、`attribution` と `license` は `https://opendata.fude.maff.go.jp/` にします。ノードの座標は `f"{lat:.7f}"` で書きます。環の点の数（終点を除く）が `FUDE_MAX_RING_NODES` 以上の筆は出さず、件数を応答ごとに 1 回だけ `logger.warning` に出します。
`fude:polygon_uuid` と `fude:issue_year` は Rapid が筆を見分け、changeset に年度を入れるための内部のタグです。OSM に送るかどうかは議論で決めるので、Rapid の側で外せるよう `fude:` を頭に付けます。

- [ ] **Step 4: 試験を走らせ、通ることを確かめる**

Run: `pytest tests/test_fude_xml.py -v`、続けて `PLATEAU_TEST_DATABASE_URL=postgresql:///plateau_api_test pytest tests/test_fude_api_db.py --run-integration -v`
Expected: すべて PASS。

- [ ] **Step 5: コミットする**

```bash
git add fude_api.py tests/test_fude_xml.py tests/test_fude_api_db.py
git commit -m "feat: 範囲内の筆ポリゴンを OSM XML にする"
```

---

### Task 4: 筆の窓口を足す

**Files:**
- Modify: `osmfj_plateau_api.py`（窓口の関数を 1 つ足し、`/` の `endpoints` に 1 行足す）
- Modify: `fude_api.py`（上限の定数）
- Test: `tests/test_fude_endpoint.py`
- Modify: `README.md`（「API」の表に 1 行と、パラメータの説明）

**Interfaces:**
- Consumes: Task 3 の `get_fude_in_bbox`、`fude_to_osm_xml`。DB の接続は `api.get_connection()` を使う。
- Produces:
  - `GET /api/mapwithai/fude?bbox=min_lon,min_lat,max_lon,max_lat&limit=N`
  - `FUDE_MAX_BBOX_SPAN_DEG = 0.02`、`FUDE_DEFAULT_LIMIT = 2000`、`FUDE_MAX_LIMIT = 5000`（`fude_api.py`）
  - 応答のヘッダ `X-Fude-Count`（返した筆の数）と `X-Fude-Truncated`（`true` か `false`）

上限の値は仮の値です。設計文書は「試行の地域で測ってから決める」としているので、Task 5 で富山市の筆の密度を測って見直します。
仮の値は、Rapid が建物を読むズーム 16 のタイル（約 500 m 四方、約 25 ha）に、田の多い地域で 1 ha あたり 30 筆前後が入るという見込み（約 750 筆）から置きました。
上限を超えたかは、`limit + 1` 件を読んで判定します。

- [ ] **Step 1: 失敗する試験を書く**

試験は `tests/test_osmfj_plateau_api.py` と同じく、モジュールの読み込み前に `psycopg2.connect` を差し替え、`fude_api.get_fude_in_bbox` を `monkeypatch` で偽の関数に替えます。

```python
def test_returns_xml_with_count(client, fake_fude):
    fake_fude(rows=[row(id=1), row(id=2)])
    r = client.get('/api/mapwithai/fude?bbox=137.20,36.69,137.21,36.70')
    assert r.status_code == 200
    assert r.headers['content-type'].startswith('application/xml')
    assert r.headers['x-fude-count'] == '2' and r.headers['x-fude-truncated'] == 'false'

def test_truncation_is_reported(client, fake_fude):
    fake_fude(rows=[row(id=i) for i in range(1, 4)])          # limit + 1 件が返った
    r = client.get('/api/mapwithai/fude?bbox=137.20,36.69,137.21,36.70&limit=2')
    assert r.headers['x-fude-count'] == '2' and r.headers['x-fude-truncated'] == 'true'
    assert fake_fude.calls[-1]['limit'] == 3

def test_empty_area_returns_empty_osm(client, fake_fude):
    fake_fude(rows=[])
    r = client.get('/api/mapwithai/fude?bbox=137.20,36.69,137.21,36.70')
    assert r.status_code == 200 and '<osm' in r.text and r.headers['x-fude-count'] == '0'

@pytest.mark.parametrize('bbox', ['137.2,36.69,137.3,36.70',   # 幅 0.1 度
                                  '137.21,36.69,137.20,36.70',  # min > max
                                  '137.2,36.69,137.21'])        # 3 つ
def test_bad_bbox_is_400(client, fake_fude, bbox):
    assert client.get(f'/api/mapwithai/fude?bbox={bbox}').status_code == 400

def test_limit_above_max_is_400(client, fake_fude):
    assert client.get('/api/mapwithai/fude?bbox=137.20,36.69,137.21,36.70&limit=5001').status_code == 400

def test_root_lists_fude(client):
    assert 'fude' in client.get('/').json()['endpoints']
```

- [ ] **Step 2: 試験を走らせ、失敗することを確かめる**

Run: `pytest tests/test_fude_endpoint.py -v`
Expected: 404 による失敗。

- [ ] **Step 3: `osmfj_plateau_api.py` に `get_fude(bbox: str, limit: int = FUDE_DEFAULT_LIMIT)` を書く**

bbox の解釈と範囲の検査は建物の窓口と同じ規則にし、幅か高さが `FUDE_MAX_BBOX_SPAN_DEG` を超えるとき、`limit` が 1 未満か `FUDE_MAX_LIMIT` を超えるときも 400 にします。
ヘッダは建物と同じく `Access-Control-Allow-Origin: *`、`Cache-Control: public, max-age=300` を付けます。
建物の窓口の関数と、`OSMFJPlateauAPI` のクラスは変えません。

- [ ] **Step 4: 試験を走らせ、通ることを確かめる**

Run: `pytest -v`
Expected: 新しい試験も含めてすべて PASS。

- [ ] **Step 5: README を直し、コミットする**

README の「API」の表に `GET /api/mapwithai/fude?bbox=...` の行と、`limit`、範囲の上限、`X-Fude-Truncated` の説明、返すタグの表を足します。

```bash
git add osmfj_plateau_api.py fude_api.py tests/test_fude_endpoint.py README.md
git commit -m "feat: 範囲内の筆ポリゴンを返す窓口を足す"
```

---

### Task 5: 富山市の配布データで通して確かめ、上限の値を見直す

このタスクは手元の DB だけで行い、本番には何も送りません。

**Files:**
- Modify: `fude_api.py`（測った結果で上限の値を変える場合だけ）
- Modify: `README.md`（測った値を書く）

- [ ] **Step 1: 最大のファイルで取り込みのメモリを測る**

Run: `/usr/bin/time -l python fude_import.py --postgres-url postgresql:///plateau_api_test path/to/fude/2026_032093.json.gz`
Expected: 正常に終わり、`maximum resident set size` が 300 MB 未満。本番の RAM 1.9 GB で PostgreSQL と API と並んで動かすための目安です。超えたら `batch_size` を下げて測り直します。

- [ ] **Step 2: 富山市を取り込み、索引を作る**

Run: `python fude_import.py --postgres-url postgresql:///plateau_api_test --create-indexes path/to/fude/2026_162019.json.gz`
Expected: 書いた件数が田 78,337 と畑 14,637 の合計 92,974 と一致し、飛ばした件数が 0。

- [ ] **Step 3: 筆の密度を測り、上限の値を見直す**

富山市の範囲をズーム 16 のタイルに分け、タイルごとの筆の数の最大と 99 パーセンタイルを SQL で数えます。
99 パーセンタイルが `FUDE_DEFAULT_LIMIT` を超えたら、既定の件数を上げるか、範囲の上限を狭めます。どちらにしたかと測った値を README に書きます。

- [ ] **Step 4: 窓口を手元で動かして確かめる**

Run: `DATABASE_URL=postgresql:///plateau_api_test uvicorn osmfj_plateau_api:app --port 8000` を別の端末で動かし、`curl -sD - 'http://localhost:8000/api/mapwithai/fude?bbox=<Step 3 で筆が最も多かったタイル>' -o /tmp/fude.osm`
Expected: 200、`X-Fude-Truncated: false`、`/tmp/fude.osm` を JOSM で開くと田に `farmland=paddy` が付き、航空写真の区画と位置が合う。

- [ ] **Step 5: コミットする**

```bash
git add fude_api.py README.md
git commit -m "docs: 富山市で測った筆の密度と窓口の上限を書く"
```

---

## この計画に入れないこと

- 本番の DB への取り込みと窓口の公開。設計文書の段取りでは、合意の前は試行する市町村の筆だけを入れます。試行する市町村は、既存の農地の少ない市町村を手元の PBF で選んでから決めるので、この計画のあとに利用者と決めます。
- Rapid の筆のサービスと、ダッシュボードの市町村ごとの率。別の計画にします。
- 毎年の更新の反映。

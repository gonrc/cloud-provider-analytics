"""Contrato del modelo query-first (D-14), contra cql/schema.cql y no contra Cassandra.

Si alguien agrega una consulta que obliga a filtrar, agrupar u ordenar en el cliente, o
una tabla que ninguna consulta usa, estos tests fallan antes de llegar a la demo.
"""
import re

import pytest

from cpa import queries, serving


def _tables() -> dict:
    """{tabla: (clave de partición, clustering, columnas)} desde cql/schema.cql."""
    out = {}
    for stmt in serving.schema_statements():
        m = re.match(r"CREATE TABLE IF NOT EXISTS \w+\.(\w+)", stmt)
        if not m:
            continue
        body = stmt[stmt.index("(") + 1: stmt.rindex(") WITH")]
        pk = re.search(r"PRIMARY KEY \(\((.*?)\)(?:,\s*(.*?))?\)", body)
        partition = [c.strip() for c in pk.group(1).split(",")]
        clustering = [c.strip() for c in (pk.group(2) or "").split(",") if c.strip()]
        columns = {line.split()[0] for line in body.splitlines()
                   if line.strip() and not line.strip().startswith("PRIMARY")}
        out[m.group(1)] = (partition, clustering, columns)
    return out


TABLES = _tables()


def _where(cql: str) -> list[tuple[str, str]]:
    where = re.search(r"WHERE (.*?)(?:\nLIMIT|$)", cql, re.S).group(1)
    preds = []
    for p in re.split(r"\s+AND\s+", where.strip()):
        col, op = re.match(r"(\w+)\s*(=|>=|<=|>|<)", p.strip()).groups()
        preds.append((col, op))
    return preds


@pytest.mark.parametrize("q", queries.QUERIES, ids=lambda q: q.name)
def test_la_consulta_no_obliga_a_trabajar_en_el_cliente(q):
    text = q.cql.upper()
    for forbidden in ("ALLOW FILTERING", " IN ", "IN (", "GROUP BY", "ORDER BY", "TOKEN(", "SUM(", "COUNT("):
        assert forbidden not in text, f"{q.name} usa {forbidden.strip()}"


@pytest.mark.parametrize("q", queries.QUERIES, ids=lambda q: q.name)
def test_la_consulta_lee_una_sola_particion(q):
    partition, clustering, columns = TABLES[q.table]
    preds = _where(q.cql)
    eq = {c for c, op in preds if op == "="}
    assert set(partition) <= eq, f"{q.name} no fija toda la clave de partición {partition}"
    # Lo que no es partición tiene que ser un prefijo del clustering: igualdades primero y,
    # como mucho, un rango sobre la columna siguiente.
    rest = [(c, op) for c, op in preds if c not in partition]
    restricted = []
    for c, op in rest:
        if c not in restricted:
            restricted.append(c)
    assert restricted == clustering[:len(restricted)], f"{q.name} restringe {restricted} fuera de orden"
    ranged = [c for c, op in rest if op != "="]
    assert not ranged or set(ranged) == {restricted[-1]}, f"{q.name} tiene un rango que no es la última columna"


@pytest.mark.parametrize("q", queries.QUERIES, ids=lambda q: q.name)
def test_las_columnas_existen(q):
    _, _, columns = TABLES[q.table]
    selected = re.search(r"SELECT (.*?)\nFROM", q.cql, re.S).group(1)
    for c in (x.strip() for x in selected.split(",")):
        assert c in columns, f"{q.name}: {c} no existe en {q.table}"


def test_cada_tabla_tiene_su_consulta_y_su_carga():
    used = {q.table for q in queries.QUERIES}
    assert set(TABLES) == used, f"tablas sin consulta: {set(TABLES) - used}"
    assert {t.name for t in serving.TABLES} == set(TABLES)


@pytest.mark.parametrize("t", serving.TABLES, ids=lambda t: t.name)
def test_la_carga_coincide_con_la_tabla(t):
    partition, clustering, columns = TABLES[t.name]
    assert set(t.columns) | {"loaded_at"} == columns, f"{t.name}: columnas de la carga distintas de las de la tabla"
    assert list(t.key) == partition
    if t.replace_by:
        assert list(t.replace_by) == (partition + clustering)[:len(t.replace_by)], "replace_by tiene que ser un prefijo de la clave"


@pytest.mark.parametrize("t", serving.TABLES, ids=lambda t: t.name)
def test_clustering_calculado_se_reemplaza(t):
    # Si el clustering es un valor calculado, una recarga con otro valor dejaría la fila
    # vieja al lado de la nueva: esas tablas se reemplazan por partición lógica (D-18).
    _, clustering, _ = TABLES[t.name]
    if set(clustering) & {"cost_rank", "anomaly_score"}:
        assert t.replace_by, f"{t.name} tiene clustering calculado y se carga solo con upsert"


def test_queries_cql_esta_al_dia():
    from cpa.config import ROOT
    assert (ROOT / "cql" / "queries.cql").read_text(encoding="utf-8") == queries.render_file(), \
        "cql/queries.cql no coincide con src/cpa/queries.py: correr `python -m cpa.queries`"


def test_parametros_de_la_demo_cubren_cada_consulta():
    for q in queries.QUERIES:
        names = set(re.findall(r":(\w+)", q.cql))
        assert names == set(queries.params(q)), f"{q.name}: faltan parámetros {names - set(queries.params(q))}"

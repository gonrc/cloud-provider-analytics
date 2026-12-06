"""El escritor que corre en los executors, con una sesión falsa en lugar de Cassandra."""
from cpa import serving


class FakeCluster:
    def __init__(self):
        self.closed = False

    def shutdown(self):
        self.closed = True


class FakeSession:
    def prepare(self, cql):
        return cql


def _writer(cql="INSERT ...", extra=(), chunk=2, fail_on=()):
    calls, clusters = [], []

    def connect(conn):
        clusters.append(FakeCluster())
        return clusters[-1], FakeSession()

    def execute(session, stmt, params, concurrency):
        calls.append((stmt, params))
        return [(p[0] not in fail_on, f"error en {p[0]}") for p in params]

    w = serving.make_writer({"host": "x", "port": 1}, cql, extra=extra, chunk=chunk, connect_fn=connect, execute_fn=execute)
    return w, calls, clusters


def test_escribe_en_tandas_y_agrega_loaded_at():
    w, calls, clusters = _writer(extra=("T",))
    assert list(w(iter([(1, "a"), (2, "b"), (3, "c")]))) == [(3, 0, None)]
    assert [len(p) for _, p in calls] == [2, 1]
    assert calls[0][1][0] == (1, "a", "T")
    # Una sesión por tarea, y se cierra al terminar.
    assert len(clusters) == 1 and clusters[0].closed


def test_una_tarea_sin_filas_no_abre_sesion():
    w, calls, clusters = _writer()
    assert list(w(iter([]))) == [(0, 0, None)]
    assert calls == [] and clusters == []


def test_cuenta_errores_y_guarda_el_primero():
    w, _, clusters = _writer(fail_on=(2, 3))
    n, errors, first = next(w(iter([(1,), (2,), (3,)])))
    assert (n, errors) == (3, 2)
    assert "2" in first
    assert clusters[0].closed


def test_el_borrado_va_antes_que_la_carga():
    t = serving.BY_NAME["org_top_services_14d"]
    delete = serving.delete_cql("ks", t, 100)
    insert = serving.insert_cql("ks", t, 101)
    assert delete == "DELETE FROM ks.org_top_services_14d USING TIMESTAMP 100 WHERE org_id = ? AND as_of_date = ?"
    assert insert.endswith("USING TIMESTAMP 101")
    assert insert.count("?") == len(t.columns) + 1  # + loaded_at


def test_upsert_sin_timestamp_fijo():
    t = serving.BY_NAME["org_daily_usage_by_service"]
    assert "USING TIMESTAMP" not in serving.insert_cql("ks", t)


def test_formato_de_salida_como_cqlsh():
    text = serving.format_rows(["service", "cost"], [("compute", 12.34567), ("genai", None)])
    lines = text.splitlines()
    assert lines[0].split("|")[0].strip() == "service"
    assert "12.3457" in lines[2] and "null" in lines[3]

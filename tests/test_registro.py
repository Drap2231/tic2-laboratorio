import pytest

from pipeline import pipeline_prestamos


@pytest.fixture
def salidas(tmp_path, monkeypatch):
    monkeypatch.setenv("SALIDAS_DIR", str(tmp_path))
    return tmp_path


def test_error_de_estructura_se_guarda_sin_cargar(salidas):
    config = {"archivo": "prestamos_sin_estado.csv"}
    run = pipeline_prestamos.execute_in_process(
        run_config={"ops": {"leer": {"config": config}}}, raise_on_error=False
    )
    assert not run.success
    texto = (salidas / "logs" / f"{run.run_id}.txt").read_text(encoding="utf-8")
    assert "[validar] [ERROR]" in texto
    assert "estado" in texto and "Corrige el CSV" in texto
    assert "[cargar]" not in texto


def test_reintento_y_resumen_en_el_mismo_txt(salidas, monkeypatch):
    def carga_de_prueba(registros, lote):
        return {"insertados": len(registros), "duplicados_db": 0}

    monkeypatch.setattr("validar_prestamos.cargar_datos", carga_de_prueba)
    config = {"simular_fallo_temporal": True}
    run = pipeline_prestamos.execute_in_process(run_config={"ops": {"leer": {"config": config}}})
    texto = (salidas / "logs" / f"{run.run_id}.txt").read_text(encoding="utf-8")
    assert texto.index("[REINTENTO]") < texto.index("Intento 2") < texto.index("[leer] [OK]")
    assert "Válidos: 23. Rechazados: 7." in texto
    assert "causa_rechazo" in texto and "Insertados: 23." in texto
    assert "[ERROR]" not in texto

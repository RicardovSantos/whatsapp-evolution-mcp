import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
os.environ.setdefault("MCP_PATH_SECRETO", "x" * 40)
import server as s


def _banco_limpo(tmp_path, monkeypatch):
    monkeypatch.setattr(s, "DATA_DIR", tmp_path)
    monkeypatch.setattr(s, "DB_LOCAL", tmp_path / "teste.db")
    s.init_sqlite()


def _arquivar(instancia, pessoa, quando):
    with s._sqlite() as c:
        c.execute(
            "INSERT INTO arquivadas (instancia, pessoa, arquivado_em, ultima_ts) VALUES (?, ?, ?, ?)",
            (instancia, pessoa, quando, int(quando)),
        )


def _lote(instancia, resumo, ok, erro=None):
    with s._sqlite() as c:
        c.execute(
            "INSERT INTO envios (enviado_em, codigo, instancia, numero, tipo, resumo, ok, erro) "
            "VALUES (?, 'ABC', ?, 'x', 'arquivamento', ?, ?, ?)",
            (time.time(), instancia, resumo, ok, erro),
        )


def test_sem_arquivadas(tmp_path, monkeypatch):
    _banco_limpo(tmp_path, monkeypatch)
    assert "Nenhuma conversa arquivada" in s.contar_arquivadas()


def test_conta_por_instancia_e_total(tmp_path, monkeypatch):
    _banco_limpo(tmp_path, monkeypatch)
    agora = time.time()
    _arquivar("loja-a", "tel:5500111111111", agora)
    _arquivar("loja-a", "tel:5500222222222", agora - 3 * 86400)
    _arquivar("loja-b", "tel:5500333333333", agora)
    texto = s.contar_arquivadas()
    assert "loja-a: 2 conversa(s)" in texto
    assert "loja-b: 1 conversa(s)" in texto
    assert "Total geral: 3" in texto
    # só uma das duas da principal foi arquivada nas últimas 24h
    assert "últimas 24h: 1" in texto


def test_filtra_por_instancia_sem_diferenciar_maiusculas(tmp_path, monkeypatch):
    _banco_limpo(tmp_path, monkeypatch)
    _arquivar("loja-a", "tel:5500111111111", time.time())
    _arquivar("loja-b", "tel:5500333333333", time.time())
    texto = s.contar_arquivadas("LOJA-B")
    assert "loja-b: 1 conversa(s)" in texto
    assert "loja-a" not in texto


def test_mostra_resultado_dos_ultimos_lotes(tmp_path, monkeypatch):
    _banco_limpo(tmp_path, monkeypatch)
    _arquivar("loja-a", "tel:5500111111111", time.time())
    _lote("loja-a", "arquivou 18 de 18 conversa(s) pela instância loja-a", 1)
    _lote("loja-a", "arquivou 32 de 50 conversa(s) pela instância loja-a", 0, "x: erro 500")
    texto = s.contar_arquivadas("loja-a")
    assert "✅ arquivou 18 de 18" in texto
    assert "⚠️ arquivou 32 de 50" in texto

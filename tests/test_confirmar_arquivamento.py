import asyncio
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
os.environ.setdefault("MCP_PATH_SECRETO", "x" * 40)
import server as s

ERRO_500 = 'Evolution respondeu 500: {"error":"Internal Server Error","message":"An error occurred while archiving the chat"}'


def _preparar(tmp_path, monkeypatch, n, instancia="loja-a"):
    monkeypatch.setattr(s, "DATA_DIR", tmp_path)
    monkeypatch.setattr(s, "DB_LOCAL", tmp_path / "teste.db")
    monkeypatch.setattr(s, "INSTANCIAS_ENVIO", [instancia])
    s.init_sqlite()
    itens = [
        {"rotulo": f"Pessoa {i}", "pessoa": f"tel:55{i}", "chat": f"{i}@s.whatsapp.net", "ts": i,
         "key": {"id": f"M{i}", "fromMe": True, "remoteJid": f"{i}@s.whatsapp.net"},
         "alternativas": [{"chat": f"{i}@lid", "ts": i, "key": {"id": f"L{i}", "fromMe": True, "remoteJid": f"{i}@lid"}}]}
        for i in range(n)
    ]
    with s._sqlite() as c:
        c.execute(
            "INSERT INTO pendentes (codigo, criado_em, instancia, numero, tipo, endpoint, payload, resumo) "
            "VALUES ('COD123', ?, ?, 'x', 'arquivamento', 'archiveChat', ?, 'r')",
            (time.time(), instancia, json.dumps(itens)),
        )
    esperas = []

    async def sem_espera(seg):
        esperas.append(seg)

    monkeypatch.setattr(s.asyncio, "sleep", sem_espera)
    return esperas


def test_tudo_ok(tmp_path, monkeypatch):
    _preparar(tmp_path, monkeypatch, 3)

    async def ok(instancia, t):
        return None

    monkeypatch.setattr(s, "_arquivar_um", ok)
    texto = asyncio.run(s.confirmar_arquivamento("COD123"))
    assert "arquivar 3 de 3" in texto
    assert "📨" in texto
    assert "BUG CONHECIDO" not in texto


def test_500_recupera_na_nova_tentativa(tmp_path, monkeypatch):
    esperas = _preparar(tmp_path, monkeypatch, 1)
    chamadas = []

    async def falha_duas_vezes(instancia, t):
        chamadas.append(t["chat"])
        if len(chamadas) < 3:
            raise RuntimeError(ERRO_500)

    monkeypatch.setattr(s, "_arquivar_um", falha_duas_vezes)
    texto = asyncio.run(s.confirmar_arquivamento("COD123"))
    assert "arquivar 1 de 1" in texto
    assert "1 só na nova tentativa" in texto
    assert [e for e in esperas if e >= 5] == [5, 10]  # espera crescente


def test_erro_que_nao_e_o_bug_nao_insiste(tmp_path, monkeypatch):
    _preparar(tmp_path, monkeypatch, 1)
    chamadas = []

    async def erro_outro(instancia, t):
        chamadas.append(t["chat"])
        raise RuntimeError("Evolution respondeu 404: chat inexistente")

    monkeypatch.setattr(s, "_arquivar_um", erro_outro)
    texto = asyncio.run(s.confirmar_arquivamento("COD123"))
    assert "arquivar 0 de 1" in texto
    # sem retries inúteis: uma tentativa no jid principal e uma no alternativo
    assert chamadas == ["0@s.whatsapp.net", "0@lid"]


def test_lote_interrompe_depois_de_falhas_seguidas(tmp_path, monkeypatch):
    _preparar(tmp_path, monkeypatch, 10)

    async def sempre_500(instancia, t):
        raise RuntimeError(ERRO_500)

    monkeypatch.setattr(s, "_arquivar_um", sempre_500)
    texto = asyncio.run(s.confirmar_arquivamento("COD123"))
    assert "arquivar 0 de 10" in texto
    assert "NÃO TENTADAS" in texto
    assert "6 NÃO TENTADAS" in texto  # 4 falharam, 6 não foram tentadas
    assert "BUG CONHECIDO" in texto
    assert "Não reconfirme" in texto
    with s._sqlite() as c:
        n = c.execute("SELECT count(*) FROM arquivadas").fetchone()[0]
        ok = c.execute("SELECT ok FROM envios WHERE tipo='arquivamento'").fetchone()[0]
    assert n == 0 and ok == 0


def test_codigo_usado_nao_repete(tmp_path, monkeypatch):
    _preparar(tmp_path, monkeypatch, 1)

    async def ok(instancia, t):
        return None

    monkeypatch.setattr(s, "_arquivar_um", ok)
    asyncio.run(s.confirmar_arquivamento("COD123"))
    assert "já foi usado" in asyncio.run(s.confirmar_arquivamento("COD123"))


def test_espera_total_tem_teto(tmp_path, monkeypatch):
    esperas = _preparar(tmp_path, monkeypatch, 3)
    monkeypatch.setattr(s, "FALHAS_SEGUIDAS_PARA_PARAR", 99)

    async def sempre_500(instancia, t):
        raise RuntimeError(ERRO_500)

    monkeypatch.setattr(s, "_arquivar_um", sempre_500)
    asyncio.run(s.confirmar_arquivamento("COD123"))
    assert sum(e for e in esperas if e >= 5) <= s.TETO_ESPERA_LOTE


def test_texto_nunca_afirma_que_arquivou(tmp_path, monkeypatch):
    _preparar(tmp_path, monkeypatch, 2)

    async def ok(instancia, t):
        return None

    monkeypatch.setattr(s, "_arquivar_um", ok)
    texto = asyncio.run(s.confirmar_arquivamento("COD123"))
    assert "NÃO verificado no WhatsApp" in texto
    assert "Confira no WhatsApp" in texto
    assert "Total arquivado" not in texto


def test_limpar_marcacoes_so_da_instancia(tmp_path, monkeypatch):
    _preparar(tmp_path, monkeypatch, 1)
    with s._sqlite() as c:
        for inst, pessoa in (("loja-a", "a"), ("loja-a", "b"), ("pessoal", "c")):
            c.execute(
                "INSERT INTO arquivadas (instancia, pessoa, arquivado_em, ultima_ts) VALUES (?, ?, ?, ?)",
                (inst, pessoa, time.time(), 1),
            )
    assert "Informe a instância" in s.limpar_marcacoes_arquivadas("")
    assert "Apaguei 2 registro" in s.limpar_marcacoes_arquivadas("LOJA-A")
    with s._sqlite() as c:
        restante = [r["instancia"] for r in c.execute("SELECT instancia FROM arquivadas")]
    assert restante == ["pessoal"]

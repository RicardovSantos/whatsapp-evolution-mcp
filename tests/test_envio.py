import asyncio
import base64
import json
import os
import subprocess
import sys
import time

import httpx
import pytest

os.environ.setdefault("MCP_PATH_SECRETO", "x" * 40)
import server as s

PNG = b"\x89PNG\r\n\x1a\n" + b"0" * 40
PDF = b"%PDF-1.4\n" + b"0" * 40
RAIZ = os.path.dirname(os.path.dirname(__file__))


def run(c):
    return asyncio.run(c)


@pytest.fixture
def envio(tmp_path, monkeypatch):
    monkeypatch.setattr(s, "DATA_DIR", tmp_path)
    monkeypatch.setattr(s, "DB_LOCAL", tmp_path / "t.db")
    monkeypatch.setattr(s, "INSTANCIAS_ENVIO", ["loja-a"])
    monkeypatch.setattr(s, "PERMITIR_GRUPOS", False)
    monkeypatch.setattr(s, "LIMITE_ENVIOS_HORA", 30)
    s.init_sqlite()
    chamadas = []

    async def post(caminho, corpo, timeout=60):
        chamadas.append((caminho, corpo))
        return {"key": {"id": "MSG1"}}

    async def sem_nome(instancia, numero):
        return "Fulana"

    monkeypatch.setattr(s, "_evolution_post", post)
    monkeypatch.setattr(s, "_nome_destino", sem_nome)
    return chamadas


def codigo(prev):
    return prev.split("Código: ")[1].split()[0]


def publico(monkeypatch, ip="93.184.216.34"):
    monkeypatch.setattr(s.socket, "getaddrinfo", lambda host, port, **k: [(2, 1, 6, "", (ip, port))])


# ------------------------------------------------------------- envio em duas etapas

def test_enviar_texto_so_prepara(envio):
    prev = run(s.enviar_texto("loja-a", "5500900000001", "olá"))
    assert "NADA FOI ENVIADO" in prev and envio == []
    r = run(s.confirmar_envio(codigo(prev)))
    assert r.startswith("✅ Enviado") and len(envio) == 1
    caminho, corpo = envio[0]
    assert caminho == "/message/sendText/loja-a" and corpo["text"] == "olá" and corpo["number"] == "5500900000001"


def test_codigo_vale_uma_vez(envio):
    cod = codigo(run(s.enviar_texto("loja-a", "5500900000001", "olá")))
    run(s.confirmar_envio(cod))
    assert "já foi usado" in run(s.confirmar_envio(cod))
    assert len(envio) == 1


def test_cancelar_impede_envio(envio):
    cod = codigo(run(s.enviar_texto("loja-a", "5500900000001", "olá")))
    assert "cancelado" in s.cancelar_envio(cod)
    assert "já foi usado" in run(s.confirmar_envio(cod))
    assert envio == []
    with s._sqlite() as c:
        assert c.execute("SELECT payload FROM pendentes WHERE codigo=?", (cod,)).fetchone()[0] == ""


def test_codigo_expira(envio):
    cod = codigo(run(s.enviar_texto("loja-a", "5500900000001", "olá")))
    with s._sqlite() as c:
        c.execute("UPDATE pendentes SET criado_em = ? WHERE codigo = ?", (time.time() - 3600, cod))
    assert "expirou" in run(s.confirmar_envio(cod))
    assert envio == []


def test_codigo_desconhecido_e_de_arquivamento(envio):
    assert "não encontrado" in run(s.confirmar_envio("ZZZZZZ"))
    with s._sqlite() as c:
        c.execute("INSERT INTO pendentes (codigo, criado_em, instancia, numero, tipo, endpoint, payload, resumo) "
                  "VALUES ('ARQ001', ?, 'loja-a', 'x', 'arquivamento', 'archiveChat', '[]', 'r')", (time.time(),))
    assert "não encontrado" in run(s.confirmar_envio("ARQ001"))
    assert envio == []


def test_instancia_nao_liberada(envio):
    assert "não está liberada" in run(s.enviar_texto("outra", "5500900000001", "oi"))
    assert "Não preparado" in run(s.enviar_texto("outra", "5500900000001", "oi"))


def test_envio_desligado_sem_instancias(envio, monkeypatch):
    monkeypatch.setattr(s, "INSTANCIAS_ENVIO", [])
    assert "Envio desligado" in run(s.enviar_texto("loja-a", "5500900000001", "oi"))


def test_grupo_bloqueado_por_padrao(envio):
    assert "grupos está desligado" in run(s.enviar_texto("loja-a", "120363000000000000@g.us", "oi"))


def test_limite_por_hora_na_preparacao_e_na_confirmacao(envio, monkeypatch):
    cod = codigo(run(s.enviar_texto("loja-a", "5500900000001", "oi")))
    monkeypatch.setattr(s, "LIMITE_ENVIOS_HORA", 0)
    assert "Limite" in run(s.enviar_texto("loja-a", "5500900000001", "oi"))
    assert "Limite" in run(s.confirmar_envio(cod))
    assert envio == []


def test_falha_da_evolution_e_registrada(envio, monkeypatch):
    async def quebra(caminho, corpo, timeout=60):
        raise RuntimeError("Evolution respondeu 500")

    monkeypatch.setattr(s, "_evolution_post", quebra)
    cod = codigo(run(s.enviar_texto("loja-a", "5500900000001", "oi")))
    assert run(s.confirmar_envio(cod)).startswith("❌")
    assert "❌" in s.historico_envios()


def test_texto_vazio_e_longo(envio):
    assert run(s.enviar_texto("loja-a", "5500900000001", "  ")) == "Texto vazio."
    assert "longo demais" in run(s.enviar_texto("loja-a", "5500900000001", "x" * 5000))


# ------------------------------------------------------------------- mídia por base64

def test_imagem_base64_so_prepara_e_envia_na_confirmacao(envio):
    prev = run(s.enviar_imagem("loja-a", "5500900000001", imagem_base64=base64.b64encode(PNG).decode(), legenda="oi"))
    assert "NADA FOI ENVIADO" in prev and envio == []
    run(s.confirmar_envio(codigo(prev)))
    corpo = envio[0][1]
    assert envio[0][0] == "/message/sendMedia/loja-a" and corpo["mimetype"] == "image/png"
    assert base64.b64decode(corpo["media"]) == PNG


def test_base64_invalido_e_tipo_errado(envio):
    assert "Base64 inválido" in run(s.enviar_imagem("loja-a", "5500900000001", imagem_base64="@@@ nao"))
    assert "não aceito" in run(s.enviar_imagem("loja-a", "5500900000001",
                                                imagem_base64=base64.b64encode(b"texto qualquer").decode()))
    assert "não aceito" in run(s.enviar_documento("loja-a", "5500900000001",
                                                   documento_base64=base64.b64encode(PNG).decode()))


def test_base64_grande_demais(envio, monkeypatch):
    monkeypatch.setattr(s, "LIMITE_MIDIA_BYTES", 100)
    assert "limite" in run(s.enviar_imagem("loja-a", "5500900000001",
                                            imagem_base64=base64.b64encode(PNG + b"0" * 500).decode()))


# ------------------------------------------------------------------------- SSRF

@pytest.mark.parametrize("url", [
    "http://exemplo.com/a.png", "ftp://exemplo.com/a.png", "file:///etc/passwd",
    "https://u:p@exemplo.com/a.png", "https:///a.png",
])
def test_url_esquema_invalido(url, envio, monkeypatch):
    publico(monkeypatch)
    with pytest.raises(ValueError):
        run(s._baixar_url_publica(url, "imagem"))


@pytest.mark.parametrize("ip", [
    "127.0.0.1", "10.0.0.5", "172.16.3.4", "192.168.1.10", "169.254.169.254",
    "100.64.0.1", "::1", "fe80::1", "fc00::1", "::ffff:127.0.0.1",
])
def test_ip_nao_publico_bloqueado(ip, envio, monkeypatch):
    publico(monkeypatch, ip)
    with pytest.raises(ValueError, match="não é público"):
        run(s._baixar_url_publica("https://interno.exemplo/a.png", "imagem"))


def com_servidor_falso(monkeypatch, handler):
    real = httpx.AsyncClient

    def fabrica(*a, **k):
        k["transport"] = httpx.MockTransport(handler)
        return real(*a, **k)

    monkeypatch.setattr(s.httpx, "AsyncClient", fabrica)


def test_url_publica_e_baixada_e_enviada_como_base64(envio, monkeypatch):
    publico(monkeypatch)
    com_servidor_falso(monkeypatch, lambda req: httpx.Response(200, content=PDF, headers={"content-type": "application/pdf"}))
    prev = run(s.enviar_documento("loja-a", "5500900000001", documento_url="https://exemplo.com/a.pdf", nome_arquivo="Proposta"))
    assert envio == []
    run(s.confirmar_envio(codigo(prev)))
    corpo = envio[0][1]
    assert corpo["fileName"] == "Proposta.pdf" and base64.b64decode(corpo["media"]) == PDF  # a Evolution não busca a URL


def test_redirect_para_rede_interna_e_bloqueado(envio, monkeypatch):
    visitados = []

    def resolve(host, port, **k):
        ip = "169.254.169.254" if host == "interno.exemplo" else "93.184.216.34"
        return [(2, 1, 6, "", (ip, port))]

    monkeypatch.setattr(s.socket, "getaddrinfo", resolve)

    def handler(req):
        visitados.append(req.url.host)
        return httpx.Response(302, headers={"location": "https://interno.exemplo/segredo"})

    com_servidor_falso(monkeypatch, handler)
    with pytest.raises(ValueError, match="não é público"):
        run(s._baixar_url_publica("https://exemplo.com/a.png", "imagem"))
    assert visitados == ["exemplo.com"]


def test_redirect_publico_e_seguido(envio, monkeypatch):
    publico(monkeypatch)

    def handler(req):
        if req.url.path == "/a":
            return httpx.Response(302, headers={"location": "https://cdn.exemplo.com/b.png"})
        return httpx.Response(200, content=PNG, headers={"content-type": "image/png"})

    com_servidor_falso(monkeypatch, handler)
    dados, mime = run(s._baixar_url_publica("https://exemplo.com/a", "imagem"))
    assert dados == PNG and mime == "image/png"


def test_redirects_demais(envio, monkeypatch):
    publico(monkeypatch)
    com_servidor_falso(monkeypatch, lambda req: httpx.Response(302, headers={"location": "https://exemplo.com/outra"}))
    with pytest.raises(ValueError, match="demais"):
        run(s._baixar_url_publica("https://exemplo.com/a", "imagem"))


def test_download_grande_demais(envio, monkeypatch):
    publico(monkeypatch)
    monkeypatch.setattr(s, "LIMITE_MIDIA_BYTES", 1000)
    com_servidor_falso(monkeypatch, lambda req: httpx.Response(200, content=PNG + b"0" * 5000))
    with pytest.raises(ValueError, match="limite"):
        run(s._baixar_url_publica("https://exemplo.com/a.png", "imagem"))


def test_pagina_html_e_recusada(envio, monkeypatch):
    publico(monkeypatch)
    com_servidor_falso(monkeypatch, lambda req: httpx.Response(200, content=b"<html>oi</html>", headers={"content-type": "text/html"}))
    with pytest.raises(ValueError, match="HTML"):
        run(s._baixar_url_publica("https://exemplo.com/a.png", "imagem"))


def test_url_interna_nao_gera_envio_pendente(envio, monkeypatch):
    publico(monkeypatch, "10.0.0.8")
    assert "Não preparado" in run(s.enviar_imagem("loja-a", "5500900000001", imagem_url="https://interno.exemplo/a.png"))
    with s._sqlite() as c:
        assert c.execute("SELECT count(*) FROM pendentes").fetchone()[0] == 0


# --------------------------------------------------------------- configuração

def test_sem_segredo_nao_sobe():
    env = {k: v for k, v in os.environ.items() if k != "MCP_PATH_SECRETO"}
    r = subprocess.run([sys.executable, "-c", "import server"], env=env, capture_output=True, text=True, cwd=RAIZ)
    assert r.returncode != 0 and "MCP_PATH_SECRETO" in (r.stderr + r.stdout)


def test_rotas_http():
    async def tudo():
        async with s.app.router.lifespan_context(s.app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=s.app), base_url="http://x") as c:
                async def req(m, p):
                    return (await c.request(m, p, json={})).status_code
                return (await req("POST", "/mcp"), await req("POST", f"/{'x' * 40}/mcp"), await req("GET", "/health"))

    sem, com, saude = run(tudo())
    assert sem == 404 and com != 404 and saude == 200


def test_base64_com_caracteres_invalidos_e_recusado(envio):
    b64 = base64.b64encode(PNG).decode()
    sujo = b64[:10] + "!!" + b64[10:]
    assert "Base64 inválido" in run(s.enviar_imagem("loja-a", "5500900000001", imagem_base64=sujo))


def test_limite_vale_mesmo_sem_content_length(envio, monkeypatch):
    publico(monkeypatch)
    monkeypatch.setattr(s, "LIMITE_MIDIA_BYTES", 1000)

    async def pedacos():
        yield PNG
        for _ in range(10):
            yield b"0" * 500

    com_servidor_falso(monkeypatch, lambda req: httpx.Response(200, content=pedacos()))
    with pytest.raises(ValueError, match="limite"):
        run(s._baixar_url_publica("https://exemplo.com/a.png", "imagem"))

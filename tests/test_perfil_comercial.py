import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
os.environ.setdefault("MCP_PATH_SECRETO", "x" * 40)
import server as s


def test_site_proprio_em_lista_e_reconhecido():
    p = s._extrair_perfil({"isBusiness": True, "website": ["https://escritorio-exemplo.com.br"],
                           "description": "Somos um escritório de Contabilidade", "category": "Finanças"})
    assert p["site_proprio"] == "https://escritorio-exemplo.com.br"
    assert p["comercial"] is True
    assert p["categoria"] == "Finanças"


def test_rede_social_nao_conta_como_site():
    p = s._extrair_perfil({"website": ["https://instagram.com/salao", "https://linktr.ee/salao"]})
    assert p["site_proprio"] == ""
    assert len(p["redes_ou_links"]) == 2


def test_site_como_texto_e_como_objeto():
    assert s._extrair_perfil({"website": "https://loja.com.br"})["site_proprio"] == "https://loja.com.br"
    assert s._extrair_perfil({"website": [{"url": "https://loja.com.br"}]})["site_proprio"] == "https://loja.com.br"


def test_conta_comum_volta_sem_dados():
    p = s._extrair_perfil({"wuid": "5500999991111@s.whatsapp.net"})
    assert p["comercial"] is False
    assert p["site_proprio"] == ""


def test_perfil_dentro_de_chave_profile():
    p = s._extrair_perfil({"profile": {"website": ["https://x.com.br"], "email": "a@x.com.br"}})
    assert p["site_proprio"] == "https://x.com.br"
    assert p["emails"] == ["a@x.com.br"]


def test_numero_sem_whatsapp():
    assert s._extrair_perfil({"numberExists": False})["numero_existe"] is False

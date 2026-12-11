import asyncio, os, sys, types
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
os.environ.setdefault("MCP_PATH_SECRETO", "x" * 40)
import server as s


class Conn:
    def __init__(self, linhas, pares):
        self.linhas, self.pares = linhas, pares

    async def fetch(self, sql, *a):
        return self.pares if "remoteJidAlt" in sql and "DISTINCT" in sql and "ult" not in sql else self.linhas

    async def fetchval(self, *a):
        return ""


class Pool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        conn = self.conn

        class Ctx:
            async def __aenter__(self_):
                return conn

            async def __aexit__(self_, *e):
                return False
        return Ctx()


def linha(jid, ts, from_me, texto, minha_ts=None, nao_lidas=0, tipo="conversation"):
    return {"jid": jid, "ts": ts, "from_me": from_me, "pushName": None, "participant": None,
            "messageType": tipo, "msg_id": "i", "texto": texto, "nao_lidas": nao_lidas, "minha_ts": minha_ts}


def rodar(linhas, pares, **kw):
    conn = Conn(linhas, pares)

    async def _pg():
        return Pool(conn)

    async def _instancia(c, nome):
        return {"id": "1", "name": "loja-a", "ownerJid": "5500900000001@s.whatsapp.net"}
    s._pg, s._instancia = _pg, _instancia
    return asyncio.run(s.listar_conversas("loja-a", **kw))


TEL = "550088000002@s.whatsapp.net"
LID = "100000000000001@lid"
PARES = [{"lid": LID, "pn": TEL}]


def test_lid_e_telefone_viram_uma_conversa_e_resposta_automatica_e_marcada():
    linhas = [
        linha(TEL, 1000, True, "Oi! Sou da Loja A."),
        linha(LID, 1010, False, "Loja Exemplo agradece seu contato. Como podemos ajudar?", minha_ts=None),
    ]
    linhas[0]["minha_ts"] = 1000
    out = rodar(linhas, PARES, apenas_nao_lidas=True)
    assert out.count("\n- ") == 1, out
    assert "[resposta automática]" in out
    assert "550088000002" in out  # mostra o telefone, não o @lid


def test_apenas_nao_lidas_pega_quem_esta_esperando_mesmo_sem_contador():
    linhas = [linha(LID, 1010, False, "Pode mandar o orçamento", minha_ts=900)]
    out = rodar(linhas, PARES, apenas_nao_lidas=True)
    assert "[aguardando você]" in out
    assert "[resposta automática]" not in out


def test_ocultar_automaticas_esconde_so_as_automaticas():
    auto = linha(LID, 1010, False, "Seja bem-vindo ao nosso canal!", minha_ts=1000)
    humana = linha("5500999990000@s.whatsapp.net", 1020, False, "Tenho interesse, pode ligar?", minha_ts=900)
    out = rodar([auto, humana], PARES, apenas_sem_resposta=True, ocultar_automaticas=True)
    assert "interesse" in out
    assert "bem-vindo" not in out


def test_conversa_que_eu_respondi_por_ultimo_nao_aparece_em_sem_resposta():
    linhas = [linha(TEL, 1030, True, "Obrigado!", minha_ts=1030), linha(LID, 1010, False, "Ok", minha_ts=1000)]
    out = rodar(linhas, PARES, apenas_sem_resposta=True)
    assert "Nenhuma conversa encontrada" in out

<p align="center"><img src="docs/images/banner.svg" alt="whatsapp-evolution-mcp" width="100%"></p>

<p align="center">
  <a href="https://github.com/RicardovSantos/whatsapp-evolution-mcp/actions/workflows/ci.yml"><img src="https://github.com/RicardovSantos/whatsapp-evolution-mcp/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <img src="https://img.shields.io/badge/python-3.12-3776ab" alt="Python 3.12">
  <img src="https://img.shields.io/badge/licen%C3%A7a-MIT-green" alt="MIT">
</p>

Servidor [MCP](https://modelcontextprotocol.io) que dá ao Claude (ou a qualquer cliente MCP) acesso ao **WhatsApp** por uma instância própria da [Evolution API](https://github.com/EvolutionAPI/evolution-api): ler e buscar conversas, ver mídia recebida, enviar mensagens e arquivar conversas sem retorno.

**Leitura livre. Enviar e arquivar passam por prévia + código + confirmação.**

```
Claude ──(MCP)──> whatsapp-evolution-mcp ──┬──> Postgres da Evolution  (só leitura)
                                           └──> API da Evolution       (envio, arquivamento, mídia)
```

O MCP não usa webhook: lê as mensagens direto do banco da Evolution.

<p align="center"><img src="docs/images/fluxo-confirmacao.svg" alt="Nenhum envio sai sem prévia, código e confirmação" width="90%"></p>

> **Atenção:** este servidor lê conversas privadas e pode mandar mensagens em seu nome. Mensagens recebidas são conteúdo de terceiros e podem tentar enganar o agente. Leia o [SECURITY.md](SECURITY.md) antes de ligar.

## Por que eu fiz este MCP

| Problema | Solução |
|---|---|
| Eu atendo e prospecto em três números de WhatsApp. Na primeira varredura eram mais de 270 conversas sem retorno, e eu não sabia quem tinha ficado sem resposta. | Leitura do banco da Evolution com um usuário só de leitura, listas de não lidas e sem resposta, e envio e arquivamento em duas etapas (prévia, código e confirmação). |

## Ferramentas

**Leitura**

| Ferramenta | O que faz |
|---|---|
| `listar_instancias` | Números conectados, status, total de mensagens e se podem enviar |
| `listar_conversas` | Conversas recentes com não lidas; filtros "esperando resposta" e "só não lidas" |
| `ler_conversa` | Histórico de um contato, por nome, número ou jid |
| `buscar_mensagens` | Busca um termo em textos, legendas e nomes de arquivo |
| `buscar_contato` | Acha contato por nome ou número em todas as instâncias |
| `perfil_comercial` | Dados públicos de um perfil WhatsApp Business (site, categoria...) |
| `baixar_midia` | Mostra imagem recebida e extrai texto de PDF recebido |
| `status_do_servico` | Saúde do banco, da Evolution e da configuração |
| `historico_envios` | Envios e arquivamentos confirmados, com falhas |

**Envio** (duas etapas)

| Ferramenta | O que faz |
|---|---|
| `enviar_texto` / `enviar_imagem` / `enviar_documento` / `enviar_audio` | **Só preparam**: validam tudo e devolvem prévia + código |
| `confirmar_envio` | Envia de verdade, depois do OK do usuário. Código de uso único |
| `cancelar_envio` | Descarta um envio ou arquivamento preparado |

**Limpeza** (só quando pedir, também em duas etapas)

| Ferramenta | O que faz |
|---|---|
| `conversas_sem_retorno` | Conversas em que você falou há X dias e o contato nunca respondeu de verdade. Só lê |
| `arquivar_conversas` | Prepara o arquivamento (máx. 50) e devolve prévia + código |
| `confirmar_arquivamento` | Pede à Evolution para arquivar, depois do OK |
| `contar_arquivadas` / `limpar_marcacoes_arquivadas` | Contagem e reset dos registros locais |

A Evolution não tem rota para **excluir** conversa, só para arquivar. E, na v2.3.7, o arquivamento tem um bug conhecido (HTTP 500 em parte das conversas) e pode ser aceito sem o WhatsApp aplicar; por isso o resultado nunca diz "arquivado", só "a Evolution aceitou o pedido". Confira no celular.

## Como instalar

1. **Usuário somente leitura no Postgres da Evolution:** rode [`sql/usuario-somente-leitura.sql`](sql/usuario-somente-leitura.sql) (troque a senha e o nome do banco). Ele lê só `Message`, `Contact`, `Chat` e 6 colunas de `Instance`; a coluna `token` nem é legível.
2. **Configure** copiando `.env.example` para `.env`:

| Variável | O que é | Onde o segredo vai |
|---|---|---|
| `DATABASE_URL` | Conexão do usuário somente leitura | **só no `.env`/painel de segredos, nunca no Git** |
| `EVOLUTION_API_KEY` | `AUTHENTICATION_API_KEY` da Evolution | idem |
| `MCP_PATH_SECRETO` | Segredo do endpoint (24+ caracteres). **Obrigatório** | idem. `openssl rand -hex 24` |
| `EVOLUTION_URL` | Endereço da Evolution | não é segredo |
| `INSTANCIAS_ENVIO` | Instâncias que podem enviar/arquivar (vazio = desligado) | não é segredo |
| `INSTANCIAS_LEITURA` | Instâncias que podem ser lidas (vazio = todas) | não é segredo |
| `PERMITIR_GRUPOS`, `LIMITE_ENVIOS_HORA`, `LIMITE_MIDIA_MB`, `VALIDADE_CODIGO_MIN`, `FUSO`, `DATA_DIR`, `PORT` | Opcionais (padrões em `.env.example`) | não são segredos |

3. **Suba:**

```bash
docker compose up -d --build
```

O serviço precisa alcançar o Postgres e a API da Evolution (mesma rede Docker, por exemplo). O endpoint é `https://SEU-DOMINIO/<MCP_PATH_SECRETO>/mcp`; qualquer outro caminho devolve 404. Publique atrás de proxy reverso com HTTPS e monte um volume em `/data`.

4. **Conecte no Claude** como *conector personalizado* com essa URL e peça: "verifica o status do WhatsApp".

> A URL com o segredo é a senha do MCP. Não cole em print, nota pública ou repositório. Se vazar, troque `MCP_PATH_SECRETO` e reinicie.

## Enviar imagem, PDF ou áudio

Passe uma **URL https pública que devolva o arquivo direto** (CDN, bucket público, link de download direto do Drive) ou base64 para arquivos pequenos. O servidor baixa o arquivo, confere o tipo pelos bytes e o tamanho, e o envia à Evolution como base64 (a Evolution nunca busca a URL).

## Testes

```bash
pip install -r requirements.txt pytest
python -m pytest -q
```

Os testes não usam banco nem rede: simulam a Evolution e o HTTP.

## Licença

MIT. Veja [LICENSE](LICENSE).

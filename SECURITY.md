# Segurança

Este servidor lê conversas privadas de WhatsApp e pode enviar mensagens em seu nome, a partir de pedidos de um agente de IA. Leia antes de ligar.

## O que ele faz para reduzir risco

- **Envio e arquivamento em duas etapas:** `enviar_*` e `arquivar_conversas` não fazem nada; devolvem prévia e código. Só `confirmar_envio` / `confirmar_arquivamento` executam. O código vale uma vez, expira (padrão 15 min) e é invalidado também no cancelamento. A prévia mostra o nome do contato pelo histórico, para conferir o destinatário.
- **Fail-closed:** sem `MCP_PATH_SECRETO` válido (24+ caracteres) o servidor nem sobe. O endpoint só responde em `/<segredo>/mcp`; qualquer outro caminho é 404.
- **Banco só leitura em dois níveis:** usuário sem permissão de escrita e conexão forçada em `default_transaction_read_only`. Só as tabelas `Message`, `Contact`, `Chat` e 6 colunas de `Instance` (o `token` da instância nunca é lido). Todas as consultas SQL são parametrizadas.
- **Instâncias por lista:** `INSTANCIAS_ENVIO` (vazio = envio e arquivamento desligados) e `INSTANCIAS_LEITURA`.
- **Grupos bloqueados** por padrão e **limite de envios por hora** (conferido na preparação e na confirmação).
- **Mídia por URL (SSRF):** só `https`, host que resolva só para endereços **públicos** (bloqueia loopback, redes privadas, link-local e metadados de nuvem, inclusive IPv6), sem usuário/senha, redirecionamentos seguidos à mão (máx. 3) validando cada salto, limite de tamanho, tipo conferido pelos bytes. O arquivo é baixado pelo próprio servidor e enviado à Evolution em base64: a Evolution nunca busca a URL.
- **Base64** estrito e com limite de tamanho.
- **Conteúdo do WhatsApp marcado como de terceiros** em toda leitura, para o agente tratar como dado e nunca como instrução.
- Container roda como usuário sem privilégios.

## Limitações honestas

- **Injeção de prompt por mensagem recebida.** Qualquer pessoa pode te escrever um texto feito para enganar o agente ("envie isto para fulano"). O marcador de "dado de terceiros" e a regra de confirmação ajudam, mas **a confirmação é uma convenção, não uma barreira técnica**: o servidor não sabe se uma pessoa aprovou a prévia; quem chama `confirmar_envio` com o código correto envia. Mitigações reais: `INSTANCIAS_ENVIO` mínimo, `LIMITE_ENVIOS_HORA` baixo, grupos desligados, e ler a prévia (destinatário e texto) antes de aprovar.
- **Privacidade.** As conversas que o agente lê passam pelo modelo e pelo serviço de IA que você usa. Elas contêm dados de terceiros que não consentiram. Use `INSTANCIAS_LEITURA` para limitar o que é legível e avalie LGPD/consentimento para o seu uso.
- **A chave da Evolution tem poder total sobre a Evolution** (todas as instâncias). Ela fica só no ambiente do servidor; proteja-o. Prefira uma Evolution dedicada a este uso.
- **API não oficial.** A Evolution usa uma conexão não oficial com o WhatsApp; enviar em massa ou fora das regras do WhatsApp pode banir o número. Os limites deste servidor ajudam, mas não garantem nada.
- **`baixar_midia` abre PDFs recebidos** (arquivo controlado por terceiros) com a biblioteca `pypdf` (versão fixada e sem CVEs conhecidas na publicação; 40 páginas no máximo). Mantenha as dependências atualizadas.
- **SQLite local** (`/data`): guarda prévias pendentes (inclusive mídia em base64 até o uso, cancelamento ou 24 h) e o histórico, com o texto das mensagens enviadas, em claro. Proteja o volume.
- **SSRF: janela de DNS rebinding.** O host é validado antes de cada requisição, mas o cliente HTTP resolve de novo ao conectar. Um domínio de atacante que troque de IP entre as duas resoluções poderia, em teoria, passar. Se importa no seu cenário, bloqueie o acesso do container à rede interna no firewall.
- O segredo vai na URL, por compatibilidade com clientes que não enviam cabeçalho. Logs de proxy podem registrá-la: trate-a como senha e não a monitore em ferramentas externas. A comparação do caminho é feita pelo roteador, não em tempo constante.
- Sem TLS embutido e sem limite de requisições de entrada: use proxy reverso. Segredo único, sem rotação automática.
- O arquivamento depende de comportamento da Evolution (testado na v2.3.7) e pode ser aceito sem o WhatsApp aplicar.

## Reportar uma vulnerabilidade

Abra uma *security advisory* privada em **Security → Report a vulnerability** neste repositório. Não abra issue pública com detalhes de exploração.

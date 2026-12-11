-- Usuário SOMENTE LEITURA para este MCP no Postgres da Evolution.
-- Rode conectado ao banco da Evolution como superusuário (psql ou DbGate).
-- Troque TROQUE_ESTA_SENHA e o nome do banco ("evolution") pelo seu. Nunca comite a senha real.

-- 1. Conferir o schema (deve listar Instance, Message, Contact, Chat...)
SELECT table_name FROM information_schema.tables
 WHERE table_schema = 'public' ORDER BY table_name;

-- 2. Criar o usuário
CREATE ROLE mcp_leitura LOGIN PASSWORD 'TROQUE_ESTA_SENHA';
GRANT CONNECT ON DATABASE "evolution" TO mcp_leitura;
GRANT USAGE ON SCHEMA public TO mcp_leitura;

-- 3. Leitura das conversas
GRANT SELECT ON "Message", "Contact", "Chat" TO mcp_leitura;

-- 4. Da tabela Instance só as colunas necessárias. A coluna "token" fica de fora.
GRANT SELECT (id, name, "connectionStatus", "ownerJid", "profileName", number)
  ON "Instance" TO mcp_leitura;

-- 5. Conferir os privilégios
SELECT has_table_privilege('mcp_leitura', '"Message"', 'SELECT')            AS le_message,       -- true
       has_column_privilege('mcp_leitura', '"Instance"', 'token', 'SELECT') AS le_token,         -- false
       has_table_privilege('mcp_leitura', '"Message"', 'INSERT')            AS escreve_message;  -- false

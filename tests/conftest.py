import os
import tempfile

# Os testes não podem depender de /data nem de segredos reais: tudo aponta para temporários.
os.environ.setdefault("MCP_PATH_SECRETO", "x" * 40)
os.environ["DATA_DIR"] = tempfile.mkdtemp(prefix="wa-mcp-testes-")

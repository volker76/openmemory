FROM python:3.12-slim

LABEL org.opencontainers.image.name="mem0/openmemory-mcp"

WORKDIR /usr/src/openmemory

COPY requirements.txt .
RUN pip install -r requirements.txt

# Patch: increase OpenAI TLS connect timeout from 5s to 30s
# Default of 5s causes intermittent APITimeoutError on slow TLS handshakes
RUN python3 -c "import pathlib, re; f = next(pathlib.Path('/usr/local/lib').glob('python3.*/site-packages/mem0/llms/openai.py')); code = f.read_text(); patched = code.replace(    'self.client = OpenAI(api_key=api_key, base_url=base_url)',     'import httpx; self.client = OpenAI(api_key=api_key, base_url=base_url, timeout=httpx.Timeout(600.0, connect=30.0))'); f.write_text(patched); print('Patched:', f)"

COPY config.json .
COPY . .

# Persist only the database in a dedicated subdirectory
RUN mkdir -p /usr/src/openmemory/db
ENV DATABASE_URL=sqlite:///./db/openmemory.db

EXPOSE 8765
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8765"]

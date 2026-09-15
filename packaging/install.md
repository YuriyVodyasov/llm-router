# Installing llm-router (prebuilt archive)

This archive contains a single binary and this guide. The node runs both the
ingress role (HTTP :11434) and the egress role (QUIC +mTLS); disable a role
with `-no-ingress` / `-no-egress`.

## 1. mTLS certs

Generate a dev key-pair once with **any** build of the node, then copy the
whole `certs/` directory to every machine in the cluster (both sides must
share the CA):

```
llm-router -gen-certs     # writes certs/ (CA + server + client)
```

For production, replace the dev CA/certs with real PKI.

## 2. Make room on :11434

If the GPU host already runs Ollama on :11434, remap it so the node owns
:11434:

```
OLLAMA_HOST=127.0.0.1:11435 ollama serve
```

## 3. Run the node

### macOS / Linux (native binary in the archive)

```
chmod +x llm-router
./llm-router \
    -listen 0.0.0.0:4433 -ollama http://127.0.0.1:11435 \
    -server-cert certs/server.crt -server-key certs/server.key -ca certs/ca.crt \
    -client-cert certs/client.crt -client-key certs/client.key \
    -server-name egress
```

### Client / ingress machine (dial the GPU host)

```
./llm-router -no-egress -http :11434 -egress <gpu-host>:4433 \
    -client-cert certs/client.crt -client-key certs/client.key \
    -ca certs/ca.crt -server-name egress
```

Then use it like a local Ollama:

```
curl http://127.0.0.1:11434/api/tags
curl http://127.0.0.1:11434/api/generate -d '{"model":"llama3.2","prompt":"hi"}'
```

### Windows (llm-router.exe in the archive)

Run from `cmd.exe` or `PowerShell`:

```
llm-router.exe ^
  -listen 0.0.0.0:4433 -ollama http://127.0.0.1:11435 ^
  -server-cert certs\server.crt -server-key certs\server.key -ca certs\ca.crt ^
  -client-cert certs\client.crt -client-key certs\client.key ^
  -server-name egress
```

The Windows Firewall blocks inbound UDP by default (QUIC 4433, discovery
44330); allow the node through your private network before clustering.

## Notes

- Secrets (console password, gateway API key) come from `*_FILE` / env
  (`CONSOLE_PASSWORD`, `GATEWAY_API_KEY`) — never hardcode them.
- A one-time `failed to sufficiently increase receive buffer size …` log at
  startup is a benign kernel notice, not an error.

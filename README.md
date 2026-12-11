# hermes-ycloud-plugin

Plugin de plataforma para conectar um perfil do Hermes Agent ao WhatsApp oficial por meio da API da YCloud.

## Estado

Versao inicial funcional, com:

- webhook HTTP assinado por `YCloud-Signature`;
- fila SQLite persistida para nao perder eventos depois de reiniciar o Hermes;
- deduplicacao por identificador do evento;
- allowlist de remetentes;
- mensagens de texto, imagem, video, audio e documento recebidas;
- upload e envio de respostas de texto e midia pela API YCloud;
- suporte ao envio avulso do Hermes;
- agrupamento de mensagens de texto consecutivas antes do atendimento;
- isolamento opcional por perfil Hermes.

Nao existe credencial, payload real ou segredo de webhook neste repositorio.

## Requisitos

- Hermes Agent com suporte a plugins de plataforma;
- Python 3.10 ou superior;
- `aiohttp` e `httpx`;
- endpoint publico HTTPS apontando para a porta do webhook;
- um endpoint de webhook YCloud inscrito em `whatsapp.inbound_message.received`,
  `whatsapp.message.updated`, `whatsapp.smb.history`,
  `whatsapp.smb.message.echoes` e `whatsapp.smb.app.state.sync`;
- uma chave da API YCloud e o segredo devolvido ao criar o webhook.

## Variaveis do perfil

Obrigatorias no `.env` do perfil:

```env
YCLOUD_API_KEY=chave_mantida_apenas_no_ambiente
YCLOUD_BUSINESS_PHONE=+5511999999999
YCLOUD_WEBHOOK_SECRET=segredo_mantido_apenas_no_ambiente
```

Configuracao recomendada para producao:

```env
YCLOUD_WEBHOOK_HOST=0.0.0.0
YCLOUD_WEBHOOK_PORT=8090
YCLOUD_WEBHOOK_PATH=/ycloud/webhook
YCLOUD_ALLOWED_NUMBERS=+5511888888888
YCLOUD_HOME_NUMBER=+5511888888888
YCLOUD_HERMES_PROFILE=atendenteagilcontabil-ycloud
YCLOUD_STATE_PATH=/opt/data/profiles/atendenteagilcontabil-ycloud/runtime/ycloud_eventos.sqlite3
YCLOUD_MEDIA_PATH=/opt/data/profiles/atendenteagilcontabil-ycloud/runtime/ycloud-media
YCLOUD_TEXT_BATCH_DELAY_SECONDS=10
YCLOUD_TEXT_BATCH_SPLIT_DELAY_SECONDS=15
YCLOUD_TEXT_BATCH_LONG_THRESHOLD=1024
```

O numero empresarial deve ser o numero conectado na conta YCloud, em formato E.164 com o sinal `+` e sem espacos. Os valores acima sao exemplos de configuracao; confirme o numero empresarial e o segredo antes de ativar.

## Instalacao em um perfil

O plugin pode ser instalado por pacote ou copiado no diretorio persistente do perfil:

```bash
mkdir -p /root/.hermes/profiles/<perfil>/plugins/ycloud
cp plugin.yaml /root/.hermes/profiles/<perfil>/plugins/ycloud/
cp -R src/hermes_ycloud_plugin/. /root/.hermes/profiles/<perfil>/plugins/ycloud/
```

Depois habilite a plataforma no `config.yaml` do perfil:

```yaml
plugins:
  enabled:
    - ycloud
platforms:
  ycloud:
    enabled: true
    extra:
      webhook_host: 0.0.0.0
      webhook_port: 8090
      webhook_path: /ycloud/webhook
```

O `.env` deve ficar fora do Git. O Caddy precisa encaminhar um dominio HTTPS para `hermes-aplicacao:8090` e o caminho configurado. Nao exponha a porta diretamente na internet sem TLS.

## Eventos tratados

O agente reage somente a `whatsapp.inbound_message.received`. Eventos
`whatsapp.message.updated`, `whatsapp.smb.history`,
`whatsapp.smb.message.echoes` e `whatsapp.smb.app.state.sync` sao persistidos e
finalizados sem iniciar uma nova conversa, evitando loops de resposta durante a
coexistencia.

Mensagens importadas do historico e mensagens enviadas manualmente pelo
WhatsApp Business ficam estruturadas na tabela `mensagens_coexistencia`, com
deduplicacao por `wamid`. Contatos sincronizados pelo aplicativo ficam em
`contatos_coexistencia`, incluindo remocoes. Esses dados servem para auditoria
e integracoes futuras; eles nao sao injetados automaticamente no contexto do
agente e nao ativam uma pausa de atendimento.

O webhook responde rapidamente depois de persistir o evento. O trabalhador local processa a fila, baixa midias com `X-API-Key` e entrega o evento ao gateway Hermes. Falhas temporarias sao reprogramadas; falhas persistentes ficam marcadas como `falho` no SQLite para investigacao.

Na entrada de cada novo evento, o plugin remove do SQLite somente registros
terminais (`processado` ou `falho`) com mais de 90 dias. Eventos pendentes ou em
processamento nao sao removidos, evitando perda de mensagens ainda nao tratadas.

Mensagens de texto consecutivas da mesma conversa aguardam dez segundos depois da
ultima mensagem antes de serem entregues juntas ao Hermes. Textos com pelo menos
1.024 caracteres usam quinze segundos. Imagens, audios, videos e documentos nao
entram nessa espera e seguem imediatamente. Os valores podem ser alterados no
`extra` da plataforma com `text_batch_delay_seconds`,
`text_batch_split_delay_seconds` e `text_batch_long_threshold`, ou pelas variaveis
`YCLOUD_TEXT_BATCH_DELAY_SECONDS`, `YCLOUD_TEXT_BATCH_SPLIT_DELAY_SECONDS` e
`YCLOUD_TEXT_BATCH_LONG_THRESHOLD`.

No envio, o plugin usa os tipos nativos `text`, `image`, `video`, `audio` e
`document` da YCloud. Imagens fora de JPEG/PNG, videos fora de MP4/3GPP e
audios fora de AAC/AMR/MP4/MP3/OGG sao convertidos temporariamente com
`ffmpeg`; o arquivo original do perfil nao e alterado. Isso evita que um
arquivo produzido por uma ferramenta do Hermes seja enviado com um formato
que a API aceite como upload, mas recuse como mensagem WhatsApp.

## Testes

No Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[teste]"
.\.venv\Scripts\python.exe -m pytest
```

## Referencias oficiais

- Hermes: guia para adicionar adaptadores de plataforma;
- YCloud: autenticacao por `X-API-Key`;
- YCloud: guia de webhooks e assinatura HMAC;
- YCloud: eventos de entrada e envio de mensagens WhatsApp.

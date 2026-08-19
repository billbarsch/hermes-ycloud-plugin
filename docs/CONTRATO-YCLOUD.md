# Contrato YCloud usado pelo plugin

## Entrada

O endpoint recebe `POST /ycloud/webhook` com JSON e o cabecalho:

```text
YCloud-Signature: t=timestamp,s=assinatura_sha256
```

A assinatura e calculada sobre `timestamp + "." + corpo_bruto` usando HMAC-SHA256 com o segredo do endpoint. O plugin rejeita assinaturas ausentes, invalidas ou com mais de cinco minutos.

O evento de entrada esperado e:

```json
{
  "id": "identificador-do-evento",
  "type": "whatsapp.inbound_message.received",
  "whatsappInboundMessage": {
    "id": "identificador-da-mensagem",
    "wamid": "wamid.original",
    "from": "+5511999999999",
    "to": "+556334124546",
    "type": "text",
    "text": {"body": "Ola"}
  }
}
```

Mensagens de midia usam o objeto do tipo correspondente (`image`, `video`, `audio`, `document` ou `sticker`) com `link` e `mime_type`. O plugin baixa o arquivo para o cache do perfil antes de entregar o evento ao Hermes.

## Saida

Texto usa:

```http
POST https://api.ycloud.com/v2/whatsapp/messages/sendDirectly
X-API-Key: ...
```

```json
{
  "from": "+556334124546",
  "to": "+5511999999999",
  "type": "text",
  "text": {"body": "Resposta"},
  "context": {"message_id": "wamid.original"}
}
```

Arquivos sao enviados primeiro para `/v2/whatsapp/media/{phoneNumber}/upload` e depois referenciados por `id` em `sendDirectly`.

Mensagens livres dependem da janela de atendimento de 24 horas do WhatsApp. Fora dela, o agente precisa enviar um template aprovado; o adaptador inicial ainda nao cria nem escolhe templates automaticamente.

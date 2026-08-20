import asyncio
import hashlib
import hmac
import json
import time

from hermes_ycloud_plugin.adaptador import (
    PlatformConfig,
    _texto_mensagem,
    _tipo_mensagem,
    AdaptadorYCloud,
    MessageEvent,
    MessageType,
    verificar_assinatura,
)


def test_verifica_assinatura_ycloud_com_janela_de_tempo():
    segredo = "segredo-de-teste"
    instante = 1_750_000_000
    corpo = b'{"id":"evento"}'
    assinatura = hmac.new(segredo.encode(), f"{instante}.".encode() + corpo, hashlib.sha256).hexdigest()

    assert verificar_assinatura(segredo, corpo, f"t={instante},s={assinatura}", agora=instante)
    assert not verificar_assinatura(segredo, corpo, f"t={instante},s={assinatura}", agora=instante + 301)
    assert not verificar_assinatura("outro", corpo, f"t={instante},s={assinatura}", agora=instante)


def test_monta_texto_de_eventos_ycloud():
    assert _texto_mensagem({"type": "text", "text": {"body": "Oi"}}) == "Oi"
    assert _texto_mensagem({"type": "button", "button": {"text": "Mais detalhes"}}) == "Mais detalhes"
    assert _texto_mensagem({"type": "image", "image": {"caption": "Veja"}}) == "Veja"


def test_mapeia_tipo_de_midia():
    assert getattr(_tipo_mensagem("text"), "value", "text") == "text"
    assert getattr(_tipo_mensagem("audio"), "value", "audio") in {"voice", "audio"}


def test_payload_de_texto_contem_numero_e_resposta():
    configuracao = PlatformConfig(extra={
        "api_key": "teste",
        "business_phone": "+556334124546",
        "webhook_secret": "teste",
        "state_path": ":memory:",
    })
    adaptador = AdaptadorYCloud(configuracao)
    payload = adaptador._payload_texto("5511999999999", "Ola", "wamid.original")

    assert payload["from"] == "+556334124546"
    assert payload["to"] == "+5511999999999"
    assert payload["context"]["message_id"] == "wamid.original"


def test_evento_de_status_nao_e_entrada_de_usuario(tmp_path):
    configuracao = PlatformConfig(extra={
        "api_key": "teste",
        "business_phone": "+556334124546",
        "webhook_secret": "teste",
        "state_path": str(tmp_path / "eventos.sqlite3"),
    })
    adaptador = AdaptadorYCloud(configuracao)
    assert adaptador._enfileirar_evento("status-1", {"id": "status-1", "type": "whatsapp.message.updated"})
    assert adaptador._proximo_evento()[0] == "status-1"


def test_agrupa_textos_e_reinicia_janela_antes_de_entregar(tmp_path):
    async def executar():
        configuracao = PlatformConfig(extra={
            "api_key": "teste",
            "business_phone": "+556334124546",
            "webhook_secret": "teste",
            "state_path": str(tmp_path / "eventos.sqlite3"),
            "text_batch_delay_seconds": 0.04,
            "text_batch_split_delay_seconds": 0.08,
        })
        adaptador = AdaptadorYCloud(configuracao)
        eventos = []

        async def capturar(evento):
            eventos.append(evento)

        adaptador.handle_message = capturar
        origem = adaptador.build_source(chat_id="5511999999999", user_id="5511999999999")
        primeiro = MessageEvent(text="Oi", message_type=MessageType.TEXT, source=origem)
        segundo = MessageEvent(text="Bom dia", message_type=MessageType.TEXT, source=origem)

        adaptador._enfileirar_evento("evento-1", {"id": "evento-1", "type": "whatsapp.inbound_message.received"})
        adaptador._enfileirar_evento("evento-2", {"id": "evento-2", "type": "whatsapp.inbound_message.received"})
        adaptador._enfileirar_evento_texto("evento-1", 0, primeiro)
        await asyncio.sleep(0.02)
        adaptador._enfileirar_evento_texto("evento-2", 0, segundo)
        await asyncio.sleep(0.03)
        assert eventos == []
        await asyncio.sleep(0.03)

        assert len(eventos) == 1
        assert eventos[0].text == "Oi\nBom dia"
        assert adaptador._proximo_evento() is None
        await adaptador.desconectar()

    asyncio.run(executar())


def test_midia_nao_entra_no_agrupamento(tmp_path):
    async def executar():
        configuracao = PlatformConfig(extra={
            "api_key": "teste",
            "business_phone": "+556334124546",
            "webhook_secret": "teste",
            "state_path": str(tmp_path / "eventos.sqlite3"),
            "text_batch_delay_seconds": 10,
        })
        adaptador = AdaptadorYCloud(configuracao)
        eventos = []

        async def capturar(evento):
            eventos.append(evento)

        adaptador.handle_message = capturar
        origem = adaptador.build_source(chat_id="5511999999999", user_id="5511999999999")
        evento = MessageEvent(
            text="Veja a imagem",
            message_type=MessageType.IMAGE,
            source=origem,
            media_urls=["/tmp/imagem.png"],
        )

        assert not adaptador._evento_deve_ser_agrupado(evento)
        await adaptador.handle_message(evento)
        assert eventos == [evento]
        await adaptador.desconectar()

    asyncio.run(executar())


def test_eventos_agrupando_voltam_para_fila_apos_reinicio(tmp_path):
    configuracao = PlatformConfig(extra={
        "api_key": "teste",
        "business_phone": "+556334124546",
        "webhook_secret": "teste",
        "state_path": str(tmp_path / "eventos.sqlite3"),
    })
    primeiro = AdaptadorYCloud(configuracao)
    primeiro._enfileirar_evento("evento-1", {"id": "evento-1", "type": "whatsapp.inbound_message.received"})
    primeiro._marcar_evento_agrupando("evento-1")

    segundo = AdaptadorYCloud(configuracao)
    assert segundo._proximo_evento()[0] == "evento-1"

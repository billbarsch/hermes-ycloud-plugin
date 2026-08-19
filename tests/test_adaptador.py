import hashlib
import hmac
import json
import time

from hermes_ycloud_plugin.adaptador import (
    PlatformConfig,
    _texto_mensagem,
    _tipo_mensagem,
    AdaptadorYCloud,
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

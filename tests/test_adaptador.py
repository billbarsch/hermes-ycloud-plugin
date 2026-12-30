import asyncio
import hashlib
import hmac
import json
import logging
import sqlite3
import tempfile
import time
from pathlib import Path

import hermes_ycloud_plugin.adaptador as modulo_adaptador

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


def test_payload_de_texto_converte_quebras_de_linha_literais():
    configuracao = PlatformConfig(extra={
        "api_key": "teste",
        "business_phone": "+556334124546",
        "webhook_secret": "teste",
        "state_path": ":memory:",
    })
    adaptador = AdaptadorYCloud(configuracao)
    payload = adaptador._payload_texto("5511999999999", "Bom dia\\n\\nLinha 2\\n- item", None)

    assert payload["text"]["body"] == "Bom dia\n\nLinha 2\n- item"
    assert "\\n" not in payload["text"]["body"]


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


def test_evento_echo_do_aplicativo_e_persistido_sem_acionar_agente(tmp_path):
    async def executar():
        configuracao = PlatformConfig(extra={
            "api_key": "teste",
            "business_phone": "+556334124546",
            "webhook_secret": "teste",
            "state_path": str(tmp_path / "eventos.sqlite3"),
        })
        adaptador = AdaptadorYCloud(configuracao)
        eventos = []

        async def capturar(evento):
            eventos.append(evento)

        adaptador.handle_message = capturar
        carga = {
            "id": "eco-1",
            "type": "whatsapp.smb.message.echoes",
            "createTime": "2026-08-29T12:00:00Z",
            "whatsappMessage": {
                "id": "mensagem-1",
                "wamid": "wamid.1",
                "from": "+556334124546",
                "to": "+5511999999999",
                "type": "text",
                "text": {"body": "Resposta humana"},
                "sendTime": "2026-08-29T12:00:00Z",
            },
        }

        assert await adaptador._processar_evento("eco-1", carga, 0)
        historico = {
            **carga,
            "id": "historico-eco-1",
            "type": "whatsapp.smb.history",
        }
        assert await adaptador._processar_evento("historico-eco-1", historico, 0)
        assert eventos == []

        with sqlite3.connect(tmp_path / "eventos.sqlite3") as banco:
            linha = banco.execute(
                "SELECT tipo_evento,direcao,wamid,texto FROM mensagens_coexistencia"
            ).fetchone()
            quantidade = banco.execute("SELECT COUNT(*) FROM mensagens_coexistencia").fetchone()[0]

        assert linha == (
            "whatsapp.smb.history",
            "saida_aplicativo",
            "wamid.1",
            "Resposta humana",
        )
        assert quantidade == 1

    asyncio.run(executar())


def test_historico_coexistencia_deduplica_mensagem_por_wamid(tmp_path):
    async def executar():
        configuracao = PlatformConfig(extra={
            "api_key": "teste",
            "business_phone": "+556334124546",
            "webhook_secret": "teste",
            "state_path": str(tmp_path / "eventos.sqlite3"),
        })
        adaptador = AdaptadorYCloud(configuracao)
        mensagem = {
            "id": "mensagem-1",
            "wamid": "wamid.duplicado",
            "from": "+5511999999999",
            "to": "+556334124546",
            "type": "text",
            "text": {"body": "Mensagem historica"},
            "sendTime": "2026-08-29T12:00:00Z",
        }
        primeira = {
            "id": "historico-1",
            "type": "whatsapp.smb.history",
            "whatsappInboundMessage": mensagem,
        }
        segunda = {
            "id": "historico-2",
            "type": "whatsapp.smb.history",
            "whatsappInboundMessage": mensagem,
        }

        assert await adaptador._processar_evento("historico-1", primeira, 0)
        assert await adaptador._processar_evento("historico-2", segunda, 0)

        with sqlite3.connect(tmp_path / "eventos.sqlite3") as banco:
            quantidade = banco.execute("SELECT COUNT(*) FROM mensagens_coexistencia").fetchone()[0]
            evento_id = banco.execute("SELECT evento_id FROM mensagens_coexistencia").fetchone()[0]

        assert quantidade == 1
        assert evento_id == "historico-2"

    asyncio.run(executar())


def test_sincronizacao_de_contato_atualiza_e_remove_sem_acionar_agente(tmp_path):
    async def executar():
        configuracao = PlatformConfig(extra={
            "api_key": "teste",
            "business_phone": "+556334124546",
            "webhook_secret": "teste",
            "state_path": str(tmp_path / "eventos.sqlite3"),
        })
        adaptador = AdaptadorYCloud(configuracao)
        eventos = []

        async def capturar(evento):
            eventos.append(evento)

        adaptador.handle_message = capturar
        adicionar = {
            "id": "contato-1",
            "type": "whatsapp.smb.app.state.sync",
            "whatsappSmbAppStateSync": {
                "stateSync": [{
                    "contact": {
                        "fullName": "Cliente Teste",
                        "firstName": "Cliente",
                        "phoneNumber": "+5511999999999",
                        "userId": "BR.123",
                    },
                    "action": "add",
                    "timestamp": 1_788_000_000_000,
                }],
            },
        }
        remover = {
            "id": "contato-2",
            "type": "whatsapp.smb.app.state.sync",
            "whatsappSmbAppStateSync": {
                "stateSync": [{
                    "contact": {"userId": "BR.123"},
                    "action": "remove",
                    "timestamp": 1_788_000_001_000,
                }],
            },
        }

        assert await adaptador._processar_evento("contato-1", adicionar, 0)
        assert await adaptador._processar_evento("contato-2", remover, 0)
        assert eventos == []

        with sqlite3.connect(tmp_path / "eventos.sqlite3") as banco:
            linha = banco.execute(
                "SELECT numero,nome_completo,ativo,acao FROM contatos_coexistencia WHERE chave=?",
                ("BR.123",),
            ).fetchone()

        assert linha == ("+5511999999999", "Cliente Teste", 0, "remove")

    asyncio.run(executar())


def test_webhook_registra_id_e_tipo_do_evento(caplog, monkeypatch, tmp_path):
    class RequisicaoWebhookFalsa:
        headers = {"YCloud-Signature": "assinatura-valida"}

        async def read(self):
            return json.dumps({
                "id": "evento-ycloud-1",
                "type": "whatsapp.inbound_message.received",
            }).encode("utf-8")

    async def executar():
        configuracao = PlatformConfig(extra={
            "api_key": "teste",
            "business_phone": "+556334124546",
            "webhook_secret": "teste",
            "state_path": str(tmp_path / "eventos.sqlite3"),
        })
        adaptador = AdaptadorYCloud(configuracao)
        monkeypatch.setattr(modulo_adaptador, "verificar_assinatura", lambda *args, **kwargs: True)

        resposta = await adaptador._rota_webhook(RequisicaoWebhookFalsa())

        assert resposta.status == 200
        assert adaptador._proximo_evento()[0] == "evento-ycloud-1"
        await adaptador.desconectar()

    caplog.set_level(logging.INFO, logger=modulo_adaptador.logger.name)
    asyncio.run(executar())

    assert "evento-ycloud-1" in caplog.text
    assert "whatsapp.inbound_message.received" in caplog.text
    assert "duplicado=False" in caplog.text


def test_limpa_eventos_finais_com_mais_de_noventa_dias_ao_receber_novo(tmp_path):
    configuracao = PlatformConfig(extra={
        "api_key": "teste",
        "business_phone": "+556334124546",
        "webhook_secret": "teste",
        "state_path": str(tmp_path / "eventos.sqlite3"),
    })
    adaptador = AdaptadorYCloud(configuracao)
    data_antiga = time.time() - ((modulo_adaptador.PRAZO_RETENCAO_EVENTOS_DIAS + 1) * 24 * 60 * 60)

    with sqlite3.connect(tmp_path / "eventos.sqlite3") as banco:
        banco.executemany(
            "INSERT INTO eventos_webhook(id,carga,estado,criado_em) VALUES(?,?,?,?)",
            [
                ("processado-antigo", '{"id":"processado-antigo"}', "processado", data_antiga),
                ("falho-antigo", '{"id":"falho-antigo"}', "falho", data_antiga),
                ("pendente-antigo", '{"id":"pendente-antigo"}', "pendente", data_antiga),
            ],
        )
        banco.commit()

    adaptador._enfileirar_evento("evento-novo", {"id": "evento-novo"})

    with sqlite3.connect(tmp_path / "eventos.sqlite3") as banco:
        ids = {linha[0] for linha in banco.execute("SELECT id FROM eventos_webhook")}

    assert ids == {"pendente-antigo", "evento-novo"}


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


def test_reconexao_reaproveita_webhook_ja_aberto(tmp_path, monkeypatch):
    async def executar():
        configuracao = PlatformConfig(extra={
            "api_key": "teste",
            "business_phone": "+556334124546",
            "webhook_secret": "teste",
            "state_path": str(tmp_path / "eventos.sqlite3"),
        })
        adaptador = AdaptadorYCloud(configuracao)
        adaptador._servidor = object()
        adaptador._site = object()
        conectado = []
        adaptador._mark_connected = lambda: conectado.append(True)
        monkeypatch.setattr(modulo_adaptador, "_perfil_permitido", lambda: True)

        assert await adaptador.conectar(is_reconnect=True) is True
        assert conectado == [True]

    asyncio.run(executar())


def test_usa_vinte_e_cinco_e_trinta_e_cinco_segundos_por_padrao(monkeypatch, tmp_path):
    for nome in (
        "YCLOUD_TEXT_BATCH_DELAY_SECONDS",
        "YCLOUD_TEXT_BATCH_SPLIT_DELAY_SECONDS",
        "YCLOUD_TEXT_BATCH_LONG_THRESHOLD",
    ):
        monkeypatch.delenv(nome, raising=False)
    configuracao = PlatformConfig(extra={
        "api_key": "teste",
        "business_phone": "+556334124546",
        "webhook_secret": "teste",
        "state_path": str(tmp_path / "eventos.sqlite3"),
    })
    adaptador = AdaptadorYCloud(configuracao)
    assert adaptador._atraso_agrupamento_texto_segundos == 25.0
    assert adaptador._atraso_agrupamento_texto_longo_segundos == 35.0
    assert adaptador._limite_texto_longo_agrupamento == 1024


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


class _RespostaHttpFalsa:
    def __init__(self, dados, status_code=200):
        self._dados = dados
        self.status_code = status_code
        self.content = json.dumps(dados).encode("utf-8")
        self.text = json.dumps(dados)

    def json(self):
        return self._dados


class _ClienteHttpFalso:
    def __init__(self):
        self.requisicoes = []

    async def post(self, url, *, files=None, json=None, headers=None):
        self.requisicoes.append({"url": url, "files": files, "json": json, "headers": headers})
        if files:
            return _RespostaHttpFalsa({"id": "media-1"})
        return _RespostaHttpFalsa({"messageId": "mensagem-1"})

    async def aclose(self):
        return None


def test_envia_texto_e_tipos_de_midia_nativos_ycloud(tmp_path):
    async def executar():
        configuracao = PlatformConfig(extra={
            "api_key": "teste",
            "business_phone": "+556334124546",
            "webhook_secret": "teste",
            "state_path": str(tmp_path / "eventos.sqlite3"),
        })
        adaptador = AdaptadorYCloud(configuracao)
        cliente = _ClienteHttpFalso()
        adaptador._http = cliente
        (tmp_path / "boleto.pdf").write_bytes(b"%PDF")
        (tmp_path / "imagem.png").write_bytes(b"PNG")
        (tmp_path / "video.mp4").write_bytes(b"MP4")
        (tmp_path / "audio.ogg").write_bytes(b"OGG")

        assert (await adaptador.enviar_texto("5511999999999", "Pre-API compression diagnostic")).success
        assert (await adaptador.send_document("5511999999999", str(tmp_path / "boleto.pdf"))).success
        assert (await adaptador.send_image_file("5511999999999", str(tmp_path / "imagem.png"))).success
        assert (await adaptador.send_video("5511999999999", str(tmp_path / "video.mp4"))).success
        assert (await adaptador.send_voice("5511999999999", str(tmp_path / "audio.ogg"))).success

        envios = [requisicao["json"] for requisicao in cliente.requisicoes if requisicao["json"]]
        assert [envio["type"] for envio in envios] == ["text", "document", "image", "video", "audio"]
        assert len([requisicao for requisicao in cliente.requisicoes if requisicao["files"]]) == 4
        await adaptador.desconectar()

    asyncio.run(executar())


def test_registra_id_dos_envios_do_agente_no_banco(tmp_path):
    async def executar():
        configuracao = PlatformConfig(extra={
            "api_key": "teste",
            "business_phone": "+556334124546",
            "webhook_secret": "teste",
            "state_path": str(tmp_path / "eventos.sqlite3"),
        })
        adaptador = AdaptadorYCloud(configuracao)
        adaptador._http = _ClienteHttpFalso()

        assert (await adaptador.enviar_texto("5511999999999", "Resposta do agente")).success

        con = sqlite3.connect(tmp_path / "eventos.sqlite3")
        ids = [linha[0] for linha in con.execute("SELECT id_mensagem FROM envios_agente")]
        con.close()
        assert ids == ["mensagem-1"]
        await adaptador.desconectar()

    asyncio.run(executar())


def test_suprime_aviso_interno_de_mensagem_ja_admitida(tmp_path):
    async def executar():
        configuracao = PlatformConfig(extra={
            "api_key": "teste",
            "business_phone": "+556334124546",
            "webhook_secret": "teste",
            "state_path": str(tmp_path / "eventos.sqlite3"),
        })
        adaptador = AdaptadorYCloud(configuracao)
        cliente = _ClienteHttpFalso()
        adaptador._http = cliente

        resultado = await adaptador.send(
            "5511999999999",
            "⚠️ Hermes already received a different message under this message id, so this version was not saved. Send it again as a new message to continue.",
        )
        assert resultado.success is True
        assert resultado.message_id == "suppressed-runtime-status"
        assert cliente.requisicoes == []

        resultado_reinicio = await adaptador.send(
            "5511999999999",
            "⏳ Hermes is restarting — your message is saved and will be answered when it is back.",
        )
        assert resultado_reinicio.success is True
        assert resultado_reinicio.message_id == "suppressed-runtime-status"
        assert cliente.requisicoes == []

        resultado_plugins = await adaptador.send(
            "5511999999999",
            "✓ Plugins updated automatically: google (1b6b4148 → 74185f30), qqbot (e20fbfce → ca1a339b), "
            "weixin (e20fbfce → 4a7abc77). Turn this off with `hermes plugins auto-update off`.",
        )
        assert resultado_plugins.success is True
        assert resultado_plugins.message_id == "suppressed-runtime-status"
        assert cliente.requisicoes == []

        resultado_revisao = await adaptador.send(
            "5511999999999",
            "Plugin update for hermes-mobile-app-connector needs your review; nothing was changed. "
            "Run `hermes plugins update hermes-mobile-app-connector` in a terminal. (Updating adds hooks)",
        )
        assert resultado_revisao.success is True
        assert resultado_revisao.message_id == "suppressed-runtime-status"
        assert cliente.requisicoes == []

        resultado_normal = await adaptador.send("5511999999999", "Resposta normal ao cliente")
        assert resultado_normal.success is True
        assert len(cliente.requisicoes) == 1
        await adaptador.desconectar()

    asyncio.run(executar())


def test_converte_audio_incompativel_para_formato_ycloud(monkeypatch, tmp_path):
    arquivo = tmp_path / "gravacao.webm"
    arquivo.write_bytes(b"WEBM")

    monkeypatch.setattr(modulo_adaptador.shutil, "which", lambda nome: "/usr/bin/ffmpeg" if nome == "ffmpeg" else None)

    def executar_ffmpeg(comando, **kwargs):
        del kwargs
        Path(comando[-1]).write_bytes(b"OGG")

    monkeypatch.setattr(modulo_adaptador.subprocess, "run", executar_ffmpeg)

    with tempfile.TemporaryDirectory() as diretorio:
        caminho, nome, mime = modulo_adaptador._preparar_midia_ycloud(
            arquivo,
            arquivo.name,
            "audio",
            diretorio,
        )

        assert caminho.is_file()
        assert nome.endswith(".ogg")
        assert mime == "audio/ogg"

import sys
from types import ModuleType

import pytest

from hermes_ycloud_plugin import adaptador


@pytest.fixture
def configuracao_hermes(monkeypatch):
    pacote = ModuleType('hermes_cli')
    pacote.__path__ = []
    configuracao = ModuleType('hermes_cli.config')
    configuracao.get_env_value = lambda nome: None
    pacote.config = configuracao
    monkeypatch.setitem(sys.modules, 'hermes_cli', pacote)
    monkeypatch.setitem(sys.modules, 'hermes_cli.config', configuracao)
    return configuracao


def test_nao_herdar_chave_do_processo_se_escopo_nao_possui_chave(monkeypatch, configuracao_hermes):
    monkeypatch.setenv('YCLOUD_API_KEY', 'chave-do-perfil-principal')
    assert adaptador._ambiente('YCLOUD_API_KEY') == ''
    assert adaptador._ambiente('YCLOUD_API_KEY', 'padrao') == 'padrao'


def test_estado_e_midia_usam_diretorio_do_perfil(monkeypatch, tmp_path):
    constantes = ModuleType('hermes_constants')
    diretorio_perfil = tmp_path / 'profiles' / 'agentewhatsapp'
    constantes.get_hermes_home = lambda: diretorio_perfil
    monkeypatch.setitem(sys.modules, 'hermes_constants', constantes)
    monkeypatch.setenv('HERMES_HOME', str(tmp_path))
    assert adaptador._ambiente('HERMES_HOME') == str(diretorio_perfil)
    assert adaptador._caminho_estado() == diretorio_perfil / 'runtime' / 'ycloud_eventos.sqlite3'
    assert adaptador._caminho_midia() == diretorio_perfil / 'runtime' / 'ycloud-media'


def test_nao_ocultar_falha_de_configuracao_com_chave_do_processo(monkeypatch, configuracao_hermes):
    def falhar(nome):
        raise RuntimeError('Escopo indisponivel')

    configuracao_hermes.get_env_value = falhar
    monkeypatch.setenv('YCLOUD_API_KEY', 'chave-do-perfil-principal')
    with pytest.raises(RuntimeError, match='Escopo indisponivel'):
        adaptador._ambiente('YCLOUD_API_KEY')

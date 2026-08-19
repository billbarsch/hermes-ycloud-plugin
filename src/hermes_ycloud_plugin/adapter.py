"""Ponto de entrada compatível com o carregador de plugins do Hermes."""

try:
    from .adaptador import *
except ImportError:
    # O carregador local do Hermes executa este arquivo como modulo avulso.
    from adaptador import *

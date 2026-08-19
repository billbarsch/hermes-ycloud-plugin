"""Adaptador de plataforma YCloud para o Hermes Agent."""

from .adaptador import AdaptadorYCloud, register, registrar, verificar_assinatura

__all__ = ["AdaptadorYCloud", "verificar_assinatura", "registrar", "register"]

"""
╔══════════════════════════════════════════════════════════════════════════╗
║                                                                          ║
║    M.A.R.T.E — Sistema de Inteligencia Artificial Modular               ║
║    Módulo Autónomo de Razonamiento, Tareas y Ejecución                  ║
║                                                                          ║
║    Archivo : main.py                                                     ║
║    Versión : 2.0.0  ← EDICIÓN AVANZADA                                  ║
║    Arquitectura: Modular / Escalable / Profesional / Extensible         ║
║                                                                          ║
║    NUEVOS MÓDULOS v2.0:                                                  ║
║    ├── EventBus          Sistema de eventos pub/sub                      ║
║    ├── PluginManager     Carga de plugins dinámicos                      ║
║    ├── DialogEngine      Contexto conversacional multi-turno             ║
║    ├── LearningEngine    Aprendizaje de patrones del usuario             ║
║    ├── CommandPipeline   Encadenamiento de comandos                      ║
║    ├── AliasManager      Atajos personalizables                          ║
║    ├── NetworkModule     Herramientas de red éticas                      ║
║    ├── TelemetryEngine   Métricas y estadísticas de uso                  ║
║    ├── BackupManager     Snapshots automáticos                           ║
║    ├── Scheduler         Tareas programadas                              ║
║    ├── WatchdogMonitor   Salud del sistema en tiempo real                ║
║    ├── NotificationBus   Sistema de alertas internas                     ║
║    ├── HistoryExporter   Exportar conversaciones                         ║
║    └── KnowledgeBase++   Base de conocimiento extendida                  ║
║                                                                          ║
╚══════════════════════════════════════════════════════════════════════════╝
"""

# ──────────────────────────────────────────────────────────
# IMPORTACIONES ESTÁNDAR
# ──────────────────────────────────────────────────────────
import os
import re
import sys
import gc
import ast
import cmd
import csv
import json
import math
import time
import uuid
import gzip
import queue
import shutil
import signal
import socket
import hashlib
import inspect
import logging
import fnmatch
import textwrap
import datetime
import platform
import importlib
import importlib.util
import statistics
import subprocess
import threading
import traceback
import urllib.request
import urllib.parse
import urllib.error
from abc import ABC, abstractmethod
from collections import defaultdict, deque, Counter
from contextlib import contextmanager
from enum import Enum, auto
from functools import wraps, lru_cache
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple, Union, Generator
from dataclasses import dataclass, field, asdict

# ──────────────────────────────────────────────────────────
# CONFIGURACIÓN DE LOGGING AVANZADO (archivo + consola)
# ──────────────────────────────────────────────────────────
MARTE_ROOT  = Path(__file__).parent
LOG_PATH    = MARTE_ROOT / "brain" / "marte.log"
CONFIG_PATH = MARTE_ROOT / "config.json"

MARTE_DIRS = [
    "brain", "memory", "skills", "vision", "security",
    "tasks", "personality", "output", "plugins", "backups",
    "exports", "logs", "telemetry"
]

# Crear directorios antes del logger para que el archivo de log exista
for _d in MARTE_DIRS:
    (MARTE_ROOT / _d).mkdir(parents=True, exist_ok=True)

_log_formatter = logging.Formatter(
    "[%(asctime)s] [MARTE/%(name)s] %(levelname)s: %(message)s",
    datefmt="%H:%M:%S"
)
_console_handler = logging.StreamHandler(sys.stdout)
_console_handler.setFormatter(_log_formatter)
_console_handler.setLevel(logging.WARNING)   # Solo warnings+ en consola

_file_handler = logging.FileHandler(LOG_PATH, encoding="utf-8")
_file_handler.setFormatter(_log_formatter)
_file_handler.setLevel(logging.DEBUG)        # Todo en archivo

logging.basicConfig(level=logging.DEBUG, handlers=[_console_handler, _file_handler])
logger = logging.getLogger("CORE")

VERSION = "2.0.0"
NOMBRE  = "MARTE"
TITULO  = "Módulo Autónomo de Razonamiento, Tareas y Ejecución"


# ══════════════════════════════════════════════════════════
# SECCIÓN 1 — ENUMS Y CONSTANTES
# ══════════════════════════════════════════════════════════

class Mood(Enum):
    NEUTRO    = "neutro"
    FRUSTRADO = "frustrado"
    CURIOSO   = "curioso"
    URGENTE   = "urgente"
    AMIGABLE  = "amigable"
    TECNICO   = "tecnico"
    TRISTE    = "triste"
    ENOJADO   = "enojado"
    ENTUSIASTA = "entusiasta"

class ResponseStyle(Enum):
    FORMAL     = "formal"
    SARCASTICO = "sarcastico"
    DIDACTICO  = "didactico"
    DIRECTO    = "directo"
    HUMOR      = "humor"
    EMPATICO   = "empatico"
    CONCISO    = "conciso"
    EXPANSIVO  = "expansivo"

class TaskStatus(Enum):
    PENDIENTE   = "pendiente"
    EN_PROGRESO = "en_progreso"
    COMPLETADA  = "completada"
    FALLIDA     = "fallida"
    CANCELADA   = "cancelada"
    PROGRAMADA  = "programada"
    PAUSADA     = "pausada"

class TaskPriority(Enum):
    BAJA   = 1
    MEDIA  = 2
    ALTA   = 3
    CRITICA = 4

class KnowledgeDomain(Enum):
    GEOGRAFIA    = "geografia"
    HISTORIA     = "historia"
    MATEMATICAS  = "matematicas"
    PROGRAMACION = "programacion"
    PSICOLOGIA   = "psicologia"
    FINANZAS     = "finanzas"
    CONTABILIDAD = "contabilidad"
    ESTRATEGIA   = "estrategia"
    AUTODIDACTA  = "autodidacta"
    ESTADISTICA  = "estadistica"
    RED          = "red"
    SISTEMA      = "sistema"
    GENERAL      = "general"

class EventType(Enum):
    MENSAJE_RECIBIDO   = "mensaje_recibido"
    RESPUESTA_GENERADA = "respuesta_generada"
    TAREA_CREADA       = "tarea_creada"
    TAREA_COMPLETADA   = "tarea_completada"
    TAREA_FALLIDA      = "tarea_fallida"
    MEMORIA_GUARDADA   = "memoria_guardada"
    ARCHIVO_CREADO     = "archivo_creado"
    PLUGIN_CARGADO     = "plugin_cargado"
    ALERTA_SEGURIDAD   = "alerta_seguridad"
    BACKUP_CREADO      = "backup_creado"
    PATRON_APRENDIDO   = "patron_aprendido"
    ERROR_SISTEMA      = "error_sistema"
    SISTEMA_INICIADO   = "sistema_iniciado"
    SISTEMA_APAGADO    = "sistema_apagado"

class NotificationType(Enum):
    INFO     = "ℹ️"
    EXITO    = "✅"
    AVISO    = "⚠️"
    ERROR    = "❌"
    ALERTA   = "🔔"
    BLOQUEADO = "⛔"


# ══════════════════════════════════════════════════════════
# SECCIÓN 2 — DATACLASSES
# ══════════════════════════════════════════════════════════

@dataclass
class Thought:
    paso: int
    descripcion: str
    resultado: str = ""
    confianza: float = 1.0
    duracion_ms: float = 0.0

@dataclass
class DialogTurn:
    """Un turno de conversación (usuario o MARTE)."""
    rol: str          # "usuario" | "marte"
    contenido: str
    timestamp: str = field(default_factory=lambda: datetime.datetime.now().isoformat())
    dominio: str = "general"
    humor: str = "neutro"
    metadata: dict = field(default_factory=dict)

@dataclass
class Task:
    id: str
    titulo: str
    descripcion: str
    pasos: List[str] = field(default_factory=list)
    status: TaskStatus = TaskStatus.PENDIENTE
    prioridad: TaskPriority = TaskPriority.MEDIA
    creada_en: str = field(default_factory=lambda: datetime.datetime.now().isoformat())
    completada_en: str = ""
    resultado: str = ""
    dominio: KnowledgeDomain = KnowledgeDomain.GENERAL
    etiquetas: List[str] = field(default_factory=list)
    programada_para: str = ""
    tiempo_ejecucion_ms: float = 0.0
    intentos: int = 0
    max_intentos: int = 3

    def to_dict(self) -> dict:
        d = asdict(self)
        d["status"]    = self.status.value
        d["dominio"]   = self.dominio.value
        d["prioridad"] = self.prioridad.value
        return d

@dataclass
class Memory:
    clave: str
    valor: Any
    tipo: str = "general"
    importancia: int = 1
    timestamp: str = field(default_factory=lambda: datetime.datetime.now().isoformat())
    accesos: int = 0
    etiquetas: List[str] = field(default_factory=list)
    expira_en: str = ""       # ISO timestamp o "" = nunca expira

    def ha_expirado(self) -> bool:
        if not self.expira_en:
            return False
        return datetime.datetime.now().isoformat() > self.expira_en

@dataclass
class UserProfile:
    nombre: str = "Usuario"
    estado_animo: Mood = Mood.NEUTRO
    nivel_tecnico: int = 5
    idioma: str = "es"
    preferencias: dict = field(default_factory=dict)
    historial_sesion: List[str] = field(default_factory=list)
    total_interacciones: int = 0
    primer_uso: str = field(default_factory=lambda: datetime.datetime.now().isoformat())
    ultimo_uso: str = field(default_factory=lambda: datetime.datetime.now().isoformat())
    aliases: dict = field(default_factory=dict)    # alias → comando real
    temas_frecuentes: dict = field(default_factory=dict)

@dataclass
class ScheduledTask:
    """Tarea programada con tiempo de ejecución."""
    id: str
    descripcion: str
    callback_name: str
    args: list
    ejecutar_en: float   # timestamp Unix
    repetir_cada: float  # segundos, 0 = no repetir
    activa: bool = True
    ultima_ejecucion: float = 0.0

@dataclass
class Notification:
    tipo: NotificationType
    mensaje: str
    timestamp: str = field(default_factory=lambda: datetime.datetime.now().isoformat())
    leida: bool = False
    origen: str = "sistema"

@dataclass
class LearningPattern:
    """Patrón aprendido del comportamiento del usuario."""
    patron: str
    frecuencia: int = 1
    ultima_vez: str = field(default_factory=lambda: datetime.datetime.now().isoformat())
    contexto: str = ""
    respuesta_preferida: str = ""


# ══════════════════════════════════════════════════════════
# SECCIÓN 3 — DECORADORES Y UTILIDADES
# ══════════════════════════════════════════════════════════

def cronometrar(func):
    """Decorador: mide el tiempo de ejecución de una función."""
    @wraps(func)
    def wrapper(*args, **kwargs):
        inicio = time.perf_counter()
        resultado = func(*args, **kwargs)
        fin = time.perf_counter()
        ms = (fin - inicio) * 1000
        logger.debug(f"⏱ {func.__name__} ejecutado en {ms:.2f}ms")
        return resultado
    return wrapper

def capturar_errores(func):
    """Decorador: captura excepciones y las registra sin romper el sistema."""
    @wraps(func)
    def wrapper(*args, **kwargs):
        try:
            return func(*args, **kwargs)
        except Exception as e:
            logger.error(f"Error en {func.__name__}: {e}\n{traceback.format_exc()}")
            return None
    return wrapper

def requiere_activo(func):
    """Decorador: verifica que el sistema MARTE esté activo antes de ejecutar."""
    @wraps(func)
    def wrapper(self, *args, **kwargs):
        if not getattr(self, '_activo', True):
            return "MARTE está apagado. Reinicia el sistema."
        return func(self, *args, **kwargs)
    return wrapper

@contextmanager
def temporizador(etiqueta: str = ""):
    """Context manager para medir bloques de código."""
    inicio = time.perf_counter()
    yield
    fin = time.perf_counter()
    logger.debug(f"⏱ [{etiqueta}] {(fin-inicio)*1000:.2f}ms")


# ══════════════════════════════════════════════════════════
# SECCIÓN 4 — SISTEMA DE EVENTOS (PUB/SUB)
# ══════════════════════════════════════════════════════════

class EventBus:
    """
    Bus de eventos interno de MARTE.
    Permite comunicación desacoplada entre módulos mediante suscripción a eventos.
    Arquitectura: Publisher/Subscriber (Observer pattern).
    """

    def __init__(self):
        self._suscriptores: Dict[EventType, List[Callable]] = defaultdict(list)
        self._historial: deque = deque(maxlen=500)
        self._lock = threading.Lock()

    def suscribir(self, evento: EventType, callback: Callable):
        """Registra una función como handler para un tipo de evento."""
        with self._lock:
            self._suscriptores[evento].append(callback)
            logger.debug(f"EventBus: suscrito a {evento.value} → {callback.__name__}")

    def publicar(self, evento: EventType, datos: dict = None):
        """Emite un evento a todos sus suscriptores."""
        entrada = {
            "evento": evento.value,
            "datos": datos or {},
            "timestamp": datetime.datetime.now().isoformat()
        }
        with self._lock:
            self._historial.append(entrada)
            handlers = list(self._suscriptores.get(evento, []))

        for handler in handlers:
            try:
                handler(datos or {})
            except Exception as e:
                logger.error(f"EventBus: error en handler {handler.__name__}: {e}")

    def historial_reciente(self, n: int = 10) -> List[dict]:
        return list(self._historial)[-n:]

    def estadisticas(self) -> dict:
        return {
            "total_eventos": len(self._historial),
            "tipos_suscritos": len(self._suscriptores),
            "handlers_totales": sum(len(v) for v in self._suscriptores.values())
        }


# ══════════════════════════════════════════════════════════
# SECCIÓN 5 — SISTEMA DE PLUGINS
# ══════════════════════════════════════════════════════════

class MARTEPlugin(ABC):
    """Clase base para todos los plugins de MARTE."""
    nombre: str = "plugin_base"
    version: str = "1.0.0"
    descripcion: str = ""
    autor: str = "Desconocido"

    @abstractmethod
    def inicializar(self, marte_core) -> bool:
        """Se llama cuando el plugin es cargado. Devuelve True si éxito."""
        ...

    @abstractmethod
    def ejecutar(self, entrada: str, contexto: dict) -> str:
        """Procesa una entrada y devuelve una respuesta."""
        ...

    def cleanup(self):
        """Se llama cuando el plugin es descargado."""
        pass

    def comandos(self) -> Dict[str, str]:
        """Devuelve dict de comandos que expone el plugin {comando: descripcion}."""
        return {}


class PluginManager:
    """
    Gestor de plugins dinámicos.
    Carga, descarga y orquesta módulos externos en tiempo de ejecución.
    """

    def __init__(self, event_bus: EventBus):
        self.event_bus = event_bus
        self.ruta_plugins = MARTE_ROOT / "plugins"
        self._plugins: Dict[str, MARTEPlugin] = {}
        self._marte_ref = None

    def set_core(self, marte_core):
        self._marte_ref = marte_core

    def cargar_plugin_archivo(self, ruta_archivo: Path) -> bool:
        """Carga un plugin desde un archivo .py externo."""
        try:
            spec = importlib.util.spec_from_file_location(ruta_archivo.stem, ruta_archivo)
            modulo = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(modulo)

            # Buscar clase que herede de MARTEPlugin
            for nombre_clase, clase in inspect.getmembers(modulo, inspect.isclass):
                if issubclass(clase, MARTEPlugin) and clase is not MARTEPlugin:
                    instancia = clase()
                    if instancia.inicializar(self._marte_ref):
                        self._plugins[instancia.nombre] = instancia
                        self.event_bus.publicar(EventType.PLUGIN_CARGADO, {"nombre": instancia.nombre})
                        logger.info(f"Plugin cargado: {instancia.nombre} v{instancia.version}")
                        return True
        except Exception as e:
            logger.error(f"Error cargando plugin {ruta_archivo}: {e}")
        return False

    def cargar_todos(self):
        """Carga todos los plugins en la carpeta /plugins."""
        for archivo in self.ruta_plugins.glob("plugin_*.py"):
            self.cargar_plugin_archivo(archivo)

    def descargar_plugin(self, nombre: str) -> bool:
        if nombre in self._plugins:
            self._plugins[nombre].cleanup()
            del self._plugins[nombre]
            logger.info(f"Plugin descargado: {nombre}")
            return True
        return False

    def ejecutar_plugin(self, nombre: str, entrada: str, contexto: dict = None) -> Optional[str]:
        plugin = self._plugins.get(nombre)
        if plugin:
            return plugin.ejecutar(entrada, contexto or {})
        return None

    def listar(self) -> List[dict]:
        return [
            {"nombre": p.nombre, "version": p.version, "descripcion": p.descripcion}
            for p in self._plugins.values()
        ]

    def comandos_disponibles(self) -> dict:
        """Agrega los comandos de todos los plugins."""
        todos = {}
        for plugin in self._plugins.values():
            for cmd, desc in plugin.comandos().items():
                todos[cmd] = f"[{plugin.nombre}] {desc}"
        return todos


# Plugin de ejemplo integrado
class EjemploPlugin(MARTEPlugin):
    nombre      = "calculadora_avanzada"
    version     = "1.0.0"
    descripcion = "Plugin de cálculos avanzados: estadística, geometría"
    autor       = "MARTE Core"

    def inicializar(self, marte_core) -> bool:
        self._core = marte_core
        return True

    def ejecutar(self, entrada: str, contexto: dict) -> str:
        if "área círculo" in entrada.lower():
            nums = re.findall(r'\d+\.?\d*', entrada)
            if nums:
                r = float(nums[0])
                return f"Área del círculo con radio {r}: {math.pi * r**2:.4f} u²"
        return ""

    def comandos(self) -> Dict[str, str]:
        return {"/geo": "Cálculos geométricos básicos"}


# ══════════════════════════════════════════════════════════
# SECCIÓN 6 — CONFIGURACIÓN
# ══════════════════════════════════════════════════════════

class ConfigManager:
    """Gestiona la configuración global de MARTE con soporte de perfiles."""

    DEFAULTS = {
        "version": VERSION,
        "nombre": NOMBRE,
        "idioma_default": "es",
        "max_memoria_corto_plazo": 100,
        "max_tareas_activas": 25,
        "nivel_verbosidad": 2,
        "personalidad_default": "formal",
        "usuario_default": "Usuario",
        "habilitar_vision": True,
        "habilitar_seguridad": True,
        "habilitar_ejecucion_codigo": False,
        "habilitar_red": True,
        "ruta_output": "output",
        "guardar_conversaciones": True,
        "backup_automatico": True,
        "intervalo_backup_horas": 1,
        "max_backups": 10,
        "max_historial_dialogo": 50,
        "telemetria_habilitada": True,
        "watchdog_habilitado": True,
        "scheduler_habilitado": True,
        "max_intentos_tarea": 3,
        "timeout_red_segundos": 8,
        "color_output": True,
    }

    def __init__(self):
        self.config = self._cargar()
        self._observers: List[Callable] = []

    def _cargar(self) -> dict:
        if CONFIG_PATH.exists():
            try:
                with open(CONFIG_PATH, "r", encoding="utf-8") as f:
                    datos = json.load(f)
                return {**self.DEFAULTS, **datos}
            except Exception as e:
                logger.warning(f"Config error: {e}")
        return dict(self.DEFAULTS)

    def guardar(self):
        try:
            with open(CONFIG_PATH, "w", encoding="utf-8") as f:
                json.dump(self.config, f, indent=4, ensure_ascii=False)
            for obs in self._observers:
                obs(self.config)
        except IOError as e:
            logger.error(f"Error guardando config: {e}")

    def get(self, clave: str, default=None):
        return self.config.get(clave, default)

    def set(self, clave: str, valor):
        self.config[clave] = valor
        self.guardar()
        logger.info(f"Config actualizada: {clave} = {valor}")

    def observar(self, callback: Callable):
        """Registra un callback que se llama cuando la config cambia."""
        self._observers.append(callback)

    def exportar(self) -> str:
        return json.dumps(self.config, indent=2, ensure_ascii=False)

    def resetear(self):
        self.config = dict(self.DEFAULTS)
        self.guardar()


# ══════════════════════════════════════════════════════════
# SECCIÓN 7 — SISTEMA DE NOTIFICACIONES
# ══════════════════════════════════════════════════════════

class NotificationBus:
    """
    Sistema de notificaciones internas de MARTE.
    Centraliza alertas, avisos y mensajes del sistema.
    """

    def __init__(self):
        self._notificaciones: deque = deque(maxlen=200)
        self._no_leidas: int = 0

    def enviar(self, tipo: NotificationType, mensaje: str, origen: str = "sistema"):
        notif = Notification(tipo=tipo, mensaje=mensaje, origen=origen)
        self._notificaciones.append(notif)
        self._no_leidas += 1
        logger.debug(f"Notificación [{tipo.value}] {mensaje}")

    def obtener_no_leidas(self) -> List[Notification]:
        no_leidas = [n for n in self._notificaciones if not n.leida]
        for n in no_leidas:
            n.leida = True
        self._no_leidas = 0
        return no_leidas

    def resumen(self) -> str:
        if self._no_leidas == 0:
            return ""
        return f"🔔 {self._no_leidas} notificación(es) pendiente(s)"

    def historial(self, n: int = 20) -> List[Notification]:
        return list(self._notificaciones)[-n:]


# ══════════════════════════════════════════════════════════
# SECCIÓN 8 — MEMORIA AVANZADA
# ══════════════════════════════════════════════════════════

class MemoryEngine:
    """
    Motor de memoria de tres niveles:
    - Nivel 0: Contexto inmediato (ventana de diálogo actual)
    - Nivel 1: Sesión (RAM, se pierde al cerrar)
    - Nivel 2: Largo plazo (disco, persistente + comprimible)
    """

    def __init__(self, config: ConfigManager, event_bus: EventBus):
        self.config    = config
        self.event_bus = event_bus
        self.ruta      = MARTE_ROOT / "memory"
        self.archivo_largo_plazo = self.ruta / "long_term.json"
        self.archivo_usuario     = self.ruta / "user_profile.json"
        self.archivo_patrones    = self.ruta / "patterns.json"

        self._corto: List[Memory] = []
        self._largo: Dict[str, Memory] = {}
        self._max_corto = config.get("max_memoria_corto_plazo", 100)
        self._indices: Dict[str, List[str]] = defaultdict(list)  # tipo → [claves]

        self._largo = self._cargar_largo()

    # ── Nivel 1: Corto plazo ──────────────────────────

    def recordar_corto(self, clave: str, valor: Any, tipo: str = "general",
                       importancia: int = 5, etiquetas: List[str] = None,
                       expira_en_segundos: int = 0):
        mem = Memory(
            clave=clave, valor=valor, tipo=tipo,
            importancia=importancia,
            etiquetas=etiquetas or [],
            expira_en=(datetime.datetime.now() + datetime.timedelta(seconds=expira_en_segundos)).isoformat()
                       if expira_en_segundos > 0 else ""
        )
        self._corto = [m for m in self._corto if m.clave != clave]
        self._corto.append(mem)

        if len(self._corto) > self._max_corto:
            # Eliminar los de menor importancia primero
            self._corto.sort(key=lambda m: (m.importancia, m.accesos))
            self._corto.pop(0)

        self.event_bus.publicar(EventType.MEMORIA_GUARDADA, {"clave": clave, "nivel": "corto"})

    def obtener_corto(self, clave: str) -> Optional[Any]:
        for mem in reversed(self._corto):
            if mem.clave == clave:
                if mem.ha_expirado():
                    self._corto.remove(mem)
                    return None
                mem.accesos += 1
                return mem.valor
        return None

    def buscar_corto(self, termino: str) -> List[Memory]:
        t = termino.lower()
        return [m for m in self._corto
                if t in m.clave.lower() or t in str(m.valor).lower()
                or any(t in et.lower() for et in m.etiquetas)]

    def limpiar_corto(self):
        self._corto = []

    def limpiar_expirados(self):
        antes = len(self._corto)
        self._corto = [m for m in self._corto if not m.ha_expirado()]
        expirados = antes - len(self._corto)
        if expirados > 0:
            logger.debug(f"Memoria: {expirados} registros expirados eliminados")

    # ── Nivel 2: Largo plazo ──────────────────────────

    def recordar_largo(self, clave: str, valor: Any, tipo: str = "hecho",
                       importancia: int = 7, etiquetas: List[str] = None):
        mem = Memory(clave=clave, valor=valor, tipo=tipo,
                     importancia=importancia, etiquetas=etiquetas or [])
        self._largo[clave] = mem
        if tipo not in self._indices:
            self._indices[tipo] = []
        if clave not in self._indices[tipo]:
            self._indices[tipo].append(clave)
        self._guardar_largo()
        self.event_bus.publicar(EventType.MEMORIA_GUARDADA, {"clave": clave, "nivel": "largo"})

    def obtener_largo(self, clave: str) -> Optional[Any]:
        mem = self._largo.get(clave)
        if mem:
            mem.accesos += 1
            return mem.valor
        return None

    def buscar_largo(self, termino: str, tipo: str = None) -> List[Memory]:
        t = termino.lower()
        resultados = []
        fuente = self._largo.values()
        if tipo:
            claves = self._indices.get(tipo, [])
            fuente = [self._largo[k] for k in claves if k in self._largo]
        for m in fuente:
            if t in m.clave.lower() or t in str(m.valor).lower():
                resultados.append(m)
        return sorted(resultados, key=lambda m: -m.importancia)

    def olvidar(self, clave: str) -> bool:
        if clave in self._largo:
            del self._largo[clave]
            self._guardar_largo()
            return True
        return False

    def obtener_por_tipo(self, tipo: str) -> List[Memory]:
        claves = self._indices.get(tipo, [])
        return [self._largo[k] for k in claves if k in self._largo]

    # ── Persistencia ──────────────────────────────────

    def _cargar_largo(self) -> Dict[str, Memory]:
        if self.archivo_largo_plazo.exists():
            try:
                with open(self.archivo_largo_plazo, "r", encoding="utf-8") as f:
                    datos = json.load(f)
                memorias = {}
                for clave, d in datos.items():
                    # Compatibilidad: rellenar campos faltantes
                    d.setdefault("etiquetas", [])
                    d.setdefault("expira_en", "")
                    mem = Memory(**d)
                    memorias[clave] = mem
                    self._indices[mem.tipo].append(clave)
                return memorias
            except Exception as e:
                logger.warning(f"Error cargando memoria: {e}")
        return {}

    def _guardar_largo(self):
        try:
            datos = {}
            for k, m in self._largo.items():
                d = asdict(m)
                datos[k] = d
            with open(self.archivo_largo_plazo, "w", encoding="utf-8") as f:
                json.dump(datos, f, indent=2, ensure_ascii=False)
        except IOError as e:
            logger.error(f"Error guardando memoria: {e}")

    def comprimir_backup(self) -> Path:
        """Crea una copia comprimida de la memoria larga."""
        ts = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        ruta_gz = MARTE_ROOT / "backups" / f"memory_{ts}.json.gz"
        datos = json.dumps({k: asdict(v) for k, v in self._largo.items()},
                           ensure_ascii=False).encode("utf-8")
        with gzip.open(ruta_gz, "wb") as f:
            f.write(datos)
        return ruta_gz

    # ── Perfil de usuario ─────────────────────────────

    def guardar_perfil(self, perfil: UserProfile):
        data = {
            "nombre": perfil.nombre,
            "nivel_tecnico": perfil.nivel_tecnico,
            "idioma": perfil.idioma,
            "preferencias": perfil.preferencias,
            "total_interacciones": perfil.total_interacciones,
            "primer_uso": perfil.primer_uso,
            "ultimo_uso": perfil.ultimo_uso,
            "aliases": perfil.aliases,
            "temas_frecuentes": perfil.temas_frecuentes,
        }
        try:
            with open(self.archivo_usuario, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2, ensure_ascii=False)
        except IOError as e:
            logger.error(f"Error guardando perfil: {e}")

    def cargar_perfil(self) -> Optional[dict]:
        if self.archivo_usuario.exists():
            try:
                with open(self.archivo_usuario, "r", encoding="utf-8") as f:
                    return json.load(f)
            except Exception:
                pass
        return None

    def estadisticas(self) -> dict:
        return {
            "corto_plazo": len(self._corto),
            "largo_plazo": len(self._largo),
            "tipos_indexados": len(self._indices),
            "total": len(self._corto) + len(self._largo)
        }


# ══════════════════════════════════════════════════════════
# SECCIÓN 9 — MOTOR DE DIÁLOGO (CONTEXTO MULTI-TURNO)
# ══════════════════════════════════════════════════════════

class DialogEngine:
    """
    Mantiene el contexto conversacional completo entre turnos.
    Permite a MARTE referenciar lo dicho anteriormente en la conversación.
    """

    def __init__(self, config: ConfigManager):
        self.config = config
        self._historial: deque = deque(maxlen=config.get("max_historial_dialogo", 50))
        self._sesion_id = str(uuid.uuid4())[:8].upper()
        self._inicio_sesion = datetime.datetime.now()
        self._temas_mencionados: Counter = Counter()
        self._entidades_mencionadas: set = set()

    def agregar_turno(self, rol: str, contenido: str, dominio: str = "general",
                      humor: str = "neutro", metadata: dict = None):
        turno = DialogTurn(
            rol=rol, contenido=contenido,
            dominio=dominio, humor=humor,
            metadata=metadata or {}
        )
        self._historial.append(turno)
        # Actualizar temas
        palabras = contenido.lower().split()
        for p in palabras:
            if len(p) > 4:
                self._temas_mencionados[p] += 1

    def obtener_contexto_reciente(self, n: int = 5) -> List[DialogTurn]:
        return list(self._historial)[-n:]

    def buscar_en_historial(self, termino: str) -> List[DialogTurn]:
        t = termino.lower()
        return [turno for turno in self._historial if t in turno.contenido.lower()]

    def detectar_referencia_anterior(self, entrada: str) -> Optional[str]:
        """Detecta si el usuario hace referencia a algo dicho antes."""
        refs = ["eso", "eso que dijiste", "lo anterior", "lo de antes",
                "como mencionaste", "lo que explicaste", "el código anterior"]
        entrada_lower = entrada.lower()
        if any(r in entrada_lower for r in refs):
            turnos_marte = [t for t in self._historial if t.rol == "marte"]
            if turnos_marte:
                return turnos_marte[-1].contenido
        return None

    def resumen_sesion(self) -> str:
        duracion = datetime.datetime.now() - self._inicio_sesion
        min_transcurridos = int(duracion.total_seconds() / 60)
        temas_top = [t for t, _ in self._temas_mencionados.most_common(5)]
        return (f"Sesión {self._sesion_id} | "
                f"{len(self._historial)} turnos | "
                f"{min_transcurridos}min | "
                f"Temas: {', '.join(temas_top) or 'N/A'}")

    def exportar_sesion(self) -> List[dict]:
        return [asdict(t) for t in self._historial]


# ══════════════════════════════════════════════════════════
# SECCIÓN 10 — MOTOR DE APRENDIZAJE
# ══════════════════════════════════════════════════════════

class LearningEngine:
    """
    MARTE aprende de las interacciones.
    Detecta patrones, preferencias y optimiza respuestas futuras.
    """

    def __init__(self, memory: MemoryEngine, event_bus: EventBus):
        self.memory    = memory
        self.event_bus = event_bus
        self._patrones: Dict[str, LearningPattern] = {}
        self._preferencias_estilo: Counter = Counter()
        self._dominios_frecuentes: Counter = Counter()
        self._comandos_frecuentes: Counter = Counter()
        self._cargar_patrones()

    def registrar_interaccion(self, entrada: str, dominio: KnowledgeDomain,
                              estilo: ResponseStyle, satisfaccion: float = 1.0):
        """Registra una interacción y actualiza los contadores de aprendizaje."""
        # Dominio frecuente
        self._dominios_frecuentes[dominio.value] += 1

        # Estilo preferido
        self._preferencias_estilo[estilo.value] += 1

        # Detectar patrones de entrada (trigrams de palabras)
        palabras = entrada.lower().split()
        if len(palabras) >= 2:
            patron_clave = " ".join(palabras[:3])
            if patron_clave in self._patrones:
                self._patrones[patron_clave].frecuencia += 1
                self._patrones[patron_clave].ultima_vez = datetime.datetime.now().isoformat()
            else:
                self._patrones[patron_clave] = LearningPattern(patron=patron_clave, contexto=dominio.value)
                self.event_bus.publicar(EventType.PATRON_APRENDIDO, {"patron": patron_clave})

    def predecir_dominio(self, entrada: str) -> Optional[KnowledgeDomain]:
        """Predice el dominio basándose en patrones aprendidos."""
        entrada_lower = entrada.lower()
        for patron, data in self._patrones.items():
            if patron in entrada_lower and data.frecuencia >= 3:
                try:
                    return KnowledgeDomain(data.contexto)
                except ValueError:
                    pass
        return None

    def dominio_mas_frecuente(self) -> Optional[str]:
        if self._dominios_frecuentes:
            return self._dominios_frecuentes.most_common(1)[0][0]
        return None

    def estilo_preferido(self) -> Optional[ResponseStyle]:
        if self._preferencias_estilo:
            estilo_str = self._preferencias_estilo.most_common(1)[0][0]
            try:
                return ResponseStyle(estilo_str)
            except ValueError:
                pass
        return None

    def sugerir_siguiente(self, historial_reciente: List[DialogTurn]) -> str:
        """Sugiere posibles acciones basándose en el historial."""
        if not historial_reciente:
            return ""
        ultimo_dominio = historial_reciente[-1].dominio
        sugerencias = {
            "programacion": "💡 Puedo crear el archivo, generar tests o documentar el código.",
            "finanzas":     "💡 Puedo calcular ROI, interés compuesto o proyección de flujos.",
            "matematicas":  "💡 Puedo graficar la función, resolver el sistema o calcular estadísticas.",
            "estrategia":   "💡 Puedo crear el análisis FODA, el plan de acción o el mapa de riesgos.",
        }
        return sugerencias.get(ultimo_dominio, "")

    def estadisticas_aprendizaje(self) -> dict:
        return {
            "patrones_aprendidos": len(self._patrones),
            "dominio_favorito": self.dominio_mas_frecuente() or "N/A",
            "estilo_preferido": self._preferencias_estilo.most_common(1)[0][0] if self._preferencias_estilo else "N/A",
            "dominios": dict(self._dominios_frecuentes.most_common(5))
        }

    def _cargar_patrones(self):
        ruta = MARTE_ROOT / "memory" / "patterns.json"
        if ruta.exists():
            try:
                with open(ruta, "r", encoding="utf-8") as f:
                    datos = json.load(f)
                for clave, d in datos.items():
                    self._patrones[clave] = LearningPattern(**d)
            except Exception as e:
                logger.warning(f"Error cargando patrones: {e}")

    def guardar_patrones(self):
        ruta = MARTE_ROOT / "memory" / "patterns.json"
        try:
            with open(ruta, "w", encoding="utf-8") as f:
                json.dump({k: asdict(v) for k, v in self._patrones.items()},
                          f, indent=2, ensure_ascii=False)
        except IOError as e:
            logger.error(f"Error guardando patrones: {e}")


# ══════════════════════════════════════════════════════════
# SECCIÓN 11 — PIPELINE DE COMANDOS
# ══════════════════════════════════════════════════════════

class CommandPipeline:
    """
    Sistema de encadenamiento de comandos al estilo Unix pipe.
    Ejemplo: /crear app.py python | /analizar | /doc
    El output de cada comando es el input del siguiente.
    """

    def __init__(self):
        self._handlers: Dict[str, Callable] = {}

    def registrar(self, nombre: str, handler: Callable):
        """Registra un comando en el pipeline."""
        self._handlers[nombre] = handler

    def ejecutar_pipeline(self, cadena: str, contexto: dict = None) -> str:
        """
        Ejecuta una cadena de comandos separados por '|'.
        El resultado de cada comando pasa al siguiente.
        """
        partes = [p.strip() for p in cadena.split("|")]
        resultado_acumulado = ""
        ctx = contexto or {}

        for parte in partes:
            if not parte:
                continue
            tokens = parte.split(maxsplit=1)
            comando = tokens[0].lower()
            args    = tokens[1] if len(tokens) > 1 else ""

            # El resultado anterior se pasa como contexto
            ctx["input_anterior"] = resultado_acumulado

            handler = self._handlers.get(comando)
            if handler:
                try:
                    resultado_acumulado = handler(args, ctx) or resultado_acumulado
                except Exception as e:
                    return f"Error en pipeline en '{comando}': {e}"
            else:
                return f"Comando desconocido en pipeline: '{comando}'"

        return resultado_acumulado

    def es_pipeline(self, entrada: str) -> bool:
        return "|" in entrada and entrada.strip().startswith("/")

    def listar_comandos(self) -> List[str]:
        return list(self._handlers.keys())


# ══════════════════════════════════════════════════════════
# SECCIÓN 12 — GESTOR DE ALIASES
# ══════════════════════════════════════════════════════════

class AliasManager:
    """Permite al usuario crear atajos personalizados para comandos frecuentes."""

    def __init__(self, memory: MemoryEngine):
        self.memory = memory
        self._aliases: Dict[str, str] = {}
        self._cargar()

    def definir(self, alias: str, comando: str) -> str:
        """Define un nuevo alias."""
        if not alias.startswith("/"):
            alias = "/" + alias
        self._aliases[alias] = comando
        self._guardar()
        return f"✓ Alias definido: {alias} → {comando}"

    def eliminar(self, alias: str) -> str:
        if alias in self._aliases:
            del self._aliases[alias]
            self._guardar()
            return f"✓ Alias eliminado: {alias}"
        return f"Alias '{alias}' no existe."

    def resolver(self, entrada: str) -> str:
        """Reemplaza un alias por el comando real."""
        tokens = entrada.strip().split(maxsplit=1)
        clave = tokens[0]
        if clave in self._aliases:
            resto = tokens[1] if len(tokens) > 1 else ""
            resuelto = self._aliases[clave]
            if resto:
                resuelto = f"{resuelto} {resto}"
            return resuelto
        return entrada

    def listar(self) -> dict:
        return dict(self._aliases)

    def _guardar(self):
        self.memory.recordar_largo("__aliases__", self._aliases, tipo="sistema", importancia=9)

    def _cargar(self):
        datos = self.memory.obtener_largo("__aliases__")
        if isinstance(datos, dict):
            self._aliases = datos


# ══════════════════════════════════════════════════════════
# SECCIÓN 13 — MÓDULO DE RED
# ══════════════════════════════════════════════════════════

class NetworkModule:
    """
    Herramientas de red éticas para diagnóstico e información.
    Todo uso es pasivo y de solo lectura.
    """

    def __init__(self, config: ConfigManager):
        self.config  = config
        self.timeout = config.get("timeout_red_segundos", 8)
        self.habilitado = config.get("habilitar_red", True)

    def ping(self, host: str) -> dict:
        """Verifica la conectividad con un host."""
        if not self.habilitado:
            return {"error": "Módulo de red deshabilitado"}
        try:
            param = "-n" if platform.system().lower() == "windows" else "-c"
            cmd = ["ping", param, "3", host]
            resultado = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
            exito = resultado.returncode == 0
            return {
                "host": host,
                "alcanzable": exito,
                "output": resultado.stdout[:500] if exito else resultado.stderr[:300]
            }
        except subprocess.TimeoutExpired:
            return {"host": host, "alcanzable": False, "error": "Timeout"}
        except Exception as e:
            return {"host": host, "alcanzable": False, "error": str(e)}

    def obtener_mi_ip(self) -> str:
        """Devuelve la IP local del sistema."""
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("8.8.8.8", 80))
            ip = s.getsockname()[0]
            s.close()
            return ip
        except Exception:
            return "No disponible"

    def resolver_dns(self, dominio: str) -> dict:
        """Resuelve un nombre de dominio a IP."""
        try:
            ip = socket.gethostbyname(dominio)
            return {"dominio": dominio, "ip": ip, "exito": True}
        except socket.gaierror as e:
            return {"dominio": dominio, "error": str(e), "exito": False}

    def analizar_headers_http(self, url: str) -> dict:
        """Obtiene y analiza los headers HTTP de una URL (solo lectura)."""
        if not url.startswith(("http://", "https://")):
            url = "https://" + url
        resultado = {
            "url": url,
            "headers": {},
            "seguridad": {},
            "advertencias": [],
            "puntaje_seguridad": 0
        }
        headers_seguridad = {
            "Strict-Transport-Security": ("HSTS activo", 20),
            "Content-Security-Policy":   ("CSP configurado", 20),
            "X-Content-Type-Options":    ("MIME sniffing bloqueado", 15),
            "X-Frame-Options":           ("Clickjacking protegido", 15),
            "Referrer-Policy":           ("Referrer controlado", 15),
            "Permissions-Policy":        ("Permisos de browser controlados", 15),
        }
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "MARTE-Security-Audit/2.0"})
            respuesta = urllib.request.urlopen(req, timeout=self.timeout)
            resultado["codigo_http"] = respuesta.status
            for header, (desc, puntos) in headers_seguridad.items():
                valor = respuesta.headers.get(header)
                resultado["headers"][header] = valor or "AUSENTE"
                if valor:
                    resultado["seguridad"][header] = desc
                    resultado["puntaje_seguridad"] += puntos
                else:
                    resultado["advertencias"].append(f"Falta: {header}")
        except urllib.error.URLError as e:
            resultado["error"] = str(e)
        except Exception as e:
            resultado["error"] = str(e)
        return resultado

    def estado_puertos_comunes(self, host: str) -> dict:
        """Verifica disponibilidad de puertos comunes (solo para hosts propios o con permiso)."""
        puertos = {
            80: "HTTP", 443: "HTTPS", 22: "SSH",
            21: "FTP", 25: "SMTP", 3306: "MySQL",
            5432: "PostgreSQL", 6379: "Redis", 27017: "MongoDB"
        }
        resultado = {"host": host, "puertos": {}}
        for puerto, nombre in puertos.items():
            try:
                s = socket.socket()
                s.settimeout(1)
                r = s.connect_ex((host, puerto))
                resultado["puertos"][puerto] = {"servicio": nombre, "abierto": r == 0}
                s.close()
            except Exception:
                resultado["puertos"][puerto] = {"servicio": nombre, "abierto": False}
        return resultado

    def descargar_texto(self, url: str) -> str:
        """Descarga el contenido de texto de una URL."""
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "MARTE/2.0"})
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return resp.read(1024 * 50).decode("utf-8", errors="replace")
        except Exception as e:
            return f"Error: {e}"


# ══════════════════════════════════════════════════════════
# SECCIÓN 14 — TELEMETRÍA Y ESTADÍSTICAS
# ══════════════════════════════════════════════════════════

class TelemetryEngine:
    """
    Motor de métricas y estadísticas de uso de MARTE.
    Registra tiempos, frecuencias y patrones de uso del sistema.
    """

    def __init__(self, config: ConfigManager):
        self.config     = config
        self.habilitada = config.get("telemetria_habilitada", True)
        self.ruta       = MARTE_ROOT / "telemetry"
        self._metricas: Dict[str, Any] = {
            "inicio_sistema": datetime.datetime.now().isoformat(),
            "total_mensajes": 0,
            "total_tareas":   0,
            "total_archivos": 0,
            "tiempos_respuesta_ms": [],
            "dominios_usados": Counter(),
            "estilos_usados":  Counter(),
            "errores_sistema": 0,
            "comandos_usados": Counter(),
            "plugins_invocados": Counter(),
        }

    def registrar_mensaje(self, dominio: str, tiempo_ms: float):
        if not self.habilitada:
            return
        self._metricas["total_mensajes"] += 1
        self._metricas["tiempos_respuesta_ms"].append(tiempo_ms)
        # Mantener solo los últimos 1000 tiempos
        if len(self._metricas["tiempos_respuesta_ms"]) > 1000:
            self._metricas["tiempos_respuesta_ms"] = \
                self._metricas["tiempos_respuesta_ms"][-1000:]
        self._metricas["dominios_usados"][dominio] += 1

    def registrar_tarea(self):
        self._metricas["total_tareas"] += 1

    def registrar_archivo(self):
        self._metricas["total_archivos"] += 1

    def registrar_error(self):
        self._metricas["errores_sistema"] += 1

    def registrar_comando(self, cmd: str):
        self._metricas["comandos_usados"][cmd] += 1

    def tiempo_promedio_respuesta(self) -> float:
        tiempos = self._metricas["tiempos_respuesta_ms"]
        return statistics.mean(tiempos) if tiempos else 0.0

    def tiempo_mediano(self) -> float:
        tiempos = self._metricas["tiempos_respuesta_ms"]
        return statistics.median(tiempos) if tiempos else 0.0

    def reporte_completo(self) -> dict:
        tiempos = self._metricas["tiempos_respuesta_ms"]
        return {
            "inicio_sistema": self._metricas["inicio_sistema"],
            "total_mensajes": self._metricas["total_mensajes"],
            "total_tareas":   self._metricas["total_tareas"],
            "total_archivos": self._metricas["total_archivos"],
            "errores":        self._metricas["errores_sistema"],
            "tiempo_prom_ms": round(statistics.mean(tiempos), 2) if tiempos else 0,
            "tiempo_med_ms":  round(statistics.median(tiempos), 2) if tiempos else 0,
            "tiempo_max_ms":  round(max(tiempos), 2) if tiempos else 0,
            "dominio_top":    self._metricas["dominios_usados"].most_common(3),
            "comando_top":    self._metricas["comandos_usados"].most_common(5),
        }

    def guardar(self):
        ts = datetime.datetime.now().strftime("%Y%m%d")
        ruta = self.ruta / f"telemetry_{ts}.json"
        reporte = self.reporte_completo()
        reporte["dominios_usados"] = dict(self._metricas["dominios_usados"])
        reporte["comandos_usados"] = dict(self._metricas["comandos_usados"])
        try:
            with open(ruta, "w", encoding="utf-8") as f:
                json.dump(reporte, f, indent=2, ensure_ascii=False)
        except IOError:
            pass


# ══════════════════════════════════════════════════════════
# SECCIÓN 15 — BACKUP AUTOMÁTICO
# ══════════════════════════════════════════════════════════

class BackupManager:
    """
    Crea y gestiona snapshots completos del estado de MARTE.
    Soporta backups automáticos y restauración.
    """

    def __init__(self, config: ConfigManager, event_bus: EventBus):
        self.config    = config
        self.event_bus = event_bus
        self.ruta      = MARTE_ROOT / "backups"
        self.max_backups = config.get("max_backups", 10)
        self._ultimo_backup: float = 0.0
        self._intervalo = config.get("intervalo_backup_horas", 1) * 3600

    def crear_backup(self, etiqueta: str = "auto") -> Optional[Path]:
        """Crea un snapshot completo del estado actual."""
        ts  = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        nombre = f"backup_{etiqueta}_{ts}"
        ruta_backup = self.ruta / nombre
        try:
            ruta_backup.mkdir(parents=True, exist_ok=True)

            # Copiar archivos críticos
            archivos = [
                MARTE_ROOT / "config.json",
                MARTE_ROOT / "memory" / "long_term.json",
                MARTE_ROOT / "memory" / "user_profile.json",
                MARTE_ROOT / "memory" / "patterns.json",
            ]
            for archivo in archivos:
                if archivo.exists():
                    shutil.copy2(archivo, ruta_backup / archivo.name)

            # Metadata del backup
            meta = {
                "timestamp": ts,
                "etiqueta": etiqueta,
                "version_marte": VERSION,
                "archivos": [a.name for a in archivos if a.exists()]
            }
            with open(ruta_backup / "metadata.json", "w") as f:
                json.dump(meta, f, indent=2)

            self._ultimo_backup = time.time()
            self._limpiar_backups_antiguos()
            self.event_bus.publicar(EventType.BACKUP_CREADO, {"ruta": str(ruta_backup)})
            logger.info(f"Backup creado: {ruta_backup.name}")
            return ruta_backup

        except Exception as e:
            logger.error(f"Error creando backup: {e}")
            return None

    def listar_backups(self) -> List[dict]:
        backups = []
        for carpeta in sorted(self.ruta.iterdir(), reverse=True):
            if carpeta.is_dir() and carpeta.name.startswith("backup_"):
                meta_path = carpeta / "metadata.json"
                if meta_path.exists():
                    with open(meta_path) as f:
                        meta = json.load(f)
                    meta["ruta"] = str(carpeta)
                    meta["tamaño_kb"] = sum(
                        f.stat().st_size for f in carpeta.iterdir()
                    ) // 1024
                    backups.append(meta)
        return backups

    def restaurar_backup(self, nombre_backup: str) -> bool:
        """Restaura un backup al estado activo."""
        ruta_backup = self.ruta / nombre_backup
        if not ruta_backup.exists():
            logger.error(f"Backup no encontrado: {nombre_backup}")
            return False
        try:
            for archivo in ruta_backup.iterdir():
                if archivo.name == "metadata.json":
                    continue
                destino = MARTE_ROOT / "memory" / archivo.name
                if archivo.name == "config.json":
                    destino = CONFIG_PATH
                shutil.copy2(archivo, destino)
            logger.info(f"Backup restaurado: {nombre_backup}")
            return True
        except Exception as e:
            logger.error(f"Error restaurando: {e}")
            return False

    def _limpiar_backups_antiguos(self):
        """Elimina backups que superan el límite máximo."""
        carpetas = sorted(
            [d for d in self.ruta.iterdir() if d.is_dir()],
            key=lambda d: d.stat().st_mtime
        )
        while len(carpetas) > self.max_backups:
            shutil.rmtree(carpetas.pop(0))

    def necesita_backup(self) -> bool:
        return (time.time() - self._ultimo_backup) >= self._intervalo


# ══════════════════════════════════════════════════════════
# SECCIÓN 16 — SCHEDULER DE TAREAS
# ══════════════════════════════════════════════════════════

class Scheduler:
    """
    Programador de tareas con ejecución en background.
    Permite agendar operaciones para el futuro o de forma periódica.
    """

    def __init__(self, config: ConfigManager, notifs: NotificationBus):
        self.config   = config
        self.notifs   = notifs
        self.habilitado = config.get("scheduler_habilitado", True)
        self._tareas: List[ScheduledTask] = []
        self._callbacks: Dict[str, Callable] = {}
        self._hilo: Optional[threading.Thread] = None
        self._activo = False

    def registrar_callback(self, nombre: str, func: Callable):
        self._callbacks[nombre] = func

    def programar(self, descripcion: str, callback_name: str, args: list,
                  en_segundos: float, repetir_cada: float = 0) -> str:
        """Programa una tarea para ejecutarse en el futuro."""
        if callback_name not in self._callbacks:
            return f"Callback '{callback_name}' no registrado."
        tarea = ScheduledTask(
            id=str(uuid.uuid4())[:6].upper(),
            descripcion=descripcion,
            callback_name=callback_name,
            args=args,
            ejecutar_en=time.time() + en_segundos,
            repetir_cada=repetir_cada
        )
        self._tareas.append(tarea)
        tiempo_str = datetime.datetime.fromtimestamp(tarea.ejecutar_en).strftime("%H:%M:%S")
        logger.info(f"Tarea programada [{tarea.id}]: {descripcion} a las {tiempo_str}")
        return tarea.id

    def iniciar(self):
        if not self.habilitado or self._activo:
            return
        self._activo = True
        self._hilo = threading.Thread(target=self._loop, daemon=True, name="MARTE-Scheduler")
        self._hilo.start()
        logger.info("Scheduler iniciado.")

    def detener(self):
        self._activo = False

    def _loop(self):
        while self._activo:
            ahora = time.time()
            for tarea in list(self._tareas):
                if not tarea.activa:
                    continue
                if ahora >= tarea.ejecutar_en:
                    try:
                        callback = self._callbacks.get(tarea.callback_name)
                        if callback:
                            callback(*tarea.args)
                        tarea.ultima_ejecucion = ahora
                        if tarea.repetir_cada > 0:
                            tarea.ejecutar_en = ahora + tarea.repetir_cada
                        else:
                            tarea.activa = False
                            self._tareas.remove(tarea)
                        self.notifs.enviar(NotificationType.EXITO,
                                           f"Tarea programada ejecutada: {tarea.descripcion}",
                                           origen="scheduler")
                    except Exception as e:
                        logger.error(f"Scheduler error en {tarea.id}: {e}")
                        self.notifs.enviar(NotificationType.ERROR,
                                           f"Fallo tarea {tarea.id}: {e}", origen="scheduler")
            time.sleep(1)

    def listar(self) -> List[dict]:
        return [
            {
                "id": t.id,
                "descripcion": t.descripcion,
                "en": datetime.datetime.fromtimestamp(t.ejecutar_en).strftime("%H:%M:%S"),
                "activa": t.activa,
                "repetir_cada": f"{t.repetir_cada}s" if t.repetir_cada > 0 else "no"
            }
            for t in self._tareas if t.activa
        ]


# ══════════════════════════════════════════════════════════
# SECCIÓN 17 — WATCHDOG DEL SISTEMA
# ══════════════════════════════════════════════════════════

class WatchdogMonitor:
    """
    Monitor de salud del sistema en tiempo real.
    Vigila recursos, rendimiento y estado general de MARTE.
    """

    def __init__(self, config: ConfigManager, notifs: NotificationBus):
        self.config   = config
        self.notifs   = notifs
        self.habilitado = config.get("watchdog_habilitado", True)
        self._hilo: Optional[threading.Thread] = None
        self._activo = False
        self._metricas: dict = {}
        self._inicio = time.time()

    def iniciar(self):
        if not self.habilitado or self._activo:
            return
        self._activo = True
        self._hilo = threading.Thread(target=self._loop, daemon=True, name="MARTE-Watchdog")
        self._hilo.start()

    def detener(self):
        self._activo = False

    def _loop(self):
        while self._activo:
            self._actualizar_metricas()
            time.sleep(30)  # Chequeo cada 30 segundos

    def _actualizar_metricas(self):
        self._metricas = {
            "uptime_segundos": int(time.time() - self._inicio),
            "hilos_activos": threading.active_count(),
            "timestamp": datetime.datetime.now().isoformat(),
        }

        # Intentar obtener métricas de sistema (sin psutil)
        try:
            # Verificar espacio en disco
            total, usado, libre = shutil.disk_usage(MARTE_ROOT)
            self._metricas["disco_libre_mb"] = libre // (1024 * 1024)
            self._metricas["disco_total_mb"] = total // (1024 * 1024)

            if libre < 100 * 1024 * 1024:  # < 100MB
                self.notifs.enviar(NotificationType.ALERTA,
                                   f"⚠️ Espacio en disco bajo: {libre // (1024*1024)}MB libres",
                                   origen="watchdog")
        except Exception:
            pass

        # Verificar tamaño de log
        if LOG_PATH.exists():
            size_mb = LOG_PATH.stat().st_size / (1024 * 1024)
            self._metricas["log_size_mb"] = round(size_mb, 2)
            if size_mb > 50:
                self.notifs.enviar(NotificationType.AVISO,
                                   f"Log muy grande: {size_mb:.1f}MB. Considera rotarlo.",
                                   origen="watchdog")

    def obtener_metricas(self) -> dict:
        if not self._metricas:
            self._actualizar_metricas()
        return dict(self._metricas)

    def uptime_formateado(self) -> str:
        segundos = int(time.time() - self._inicio)
        h = segundos // 3600
        m = (segundos % 3600) // 60
        s = segundos % 60
        return f"{h:02d}:{m:02d}:{s:02d}"


# ══════════════════════════════════════════════════════════
# SECCIÓN 18 — EXPORTADOR DE HISTORIAL
# ══════════════════════════════════════════════════════════

class HistoryExporter:
    """Exporta conversaciones y datos en múltiples formatos."""

    def __init__(self):
        self.ruta = MARTE_ROOT / "exports"

    def exportar_json(self, dialogo: DialogEngine, nombre: str = "") -> Path:
        ts = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        nombre_archivo = f"conversacion_{nombre or ts}.json"
        ruta = self.ruta / nombre_archivo
        datos = {
            "sesion": dialogo.resumen_sesion(),
            "exportado_en": datetime.datetime.now().isoformat(),
            "version_marte": VERSION,
            "turnos": dialogo.exportar_sesion()
        }
        with open(ruta, "w", encoding="utf-8") as f:
            json.dump(datos, f, indent=2, ensure_ascii=False)
        return ruta

    def exportar_txt(self, dialogo: DialogEngine, nombre: str = "") -> Path:
        ts = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        nombre_archivo = f"conversacion_{nombre or ts}.txt"
        ruta = self.ruta / nombre_archivo
        lineas = [
            f"═══ MARTE v{VERSION} — Conversación Exportada ═══",
            f"Sesión: {dialogo.resumen_sesion()}",
            f"Exportado: {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
            "─" * 60, ""
        ]
        for turno in dialogo.exportar_sesion():
            prefijo = "👤 Usuario" if turno["rol"] == "usuario" else "🤖 MARTE"
            lineas.append(f"[{turno['timestamp'][:19]}] {prefijo}:")
            lineas.append(f"  {turno['contenido']}")
            lineas.append("")
        with open(ruta, "w", encoding="utf-8") as f:
            f.write("\n".join(lineas))
        return ruta

    def exportar_csv_memoria(self, memory: MemoryEngine, nombre: str = "") -> Path:
        ts = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        ruta = self.ruta / f"memoria_{nombre or ts}.csv"
        with open(ruta, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=["clave", "valor", "tipo", "importancia", "timestamp", "accesos"])
            writer.writeheader()
            for mem in memory._largo.values():
                writer.writerow({
                    "clave": mem.clave,
                    "valor": str(mem.valor)[:200],
                    "tipo": mem.tipo,
                    "importancia": mem.importancia,
                    "timestamp": mem.timestamp,
                    "accesos": mem.accesos
                })
        return ruta


# ══════════════════════════════════════════════════════════
# SECCIÓN 19 — PERSONALIDAD AVANZADA
# ══════════════════════════════════════════════════════════

class PersonalityEngine:
    """Motor de personalidad con adaptación dinámica y aprendizaje de preferencias."""

    _TRIGGERS_FRUSTRADO  = ["no funciona", "error", "falla", "imposible", "ya probé", "harto", "no entiendo", "!!!"]
    _TRIGGERS_URGENTE    = ["urgente", "rápido", "ahora", "inmediato", "asap", "ya", "necesito hoy", "cuanto antes"]
    _TRIGGERS_CURIOSO    = ["cómo", "por qué", "qué es", "explica", "cuéntame", "aprender", "?", "enseñame"]
    _TRIGGERS_AMIGABLE   = ["gracias", "jaja", "xd", "genial", "perfecto", "eres lo mejor", "hola", "buen día"]
    _TRIGGERS_TECNICO    = ["api", "función", "clase", "módulo", "código", "error", "deploy", "debug", "refactor", "sql"]
    _TRIGGERS_TRISTE     = ["no puedo", "fracasé", "me rendí", "nada funciona", "me siento", "estoy cansado"]
    _TRIGGERS_ENOJADO    = ["idiota", "estúpido", "inútil", "basura", "mierda", "qué pasa"]
    _TRIGGERS_ENTUSIASTA = ["wow", "increíble", "excelente", "asombroso", "brutal", "me encanta", "genial"]

    _FIRMAS = {
        ResponseStyle.FORMAL:     ["Entendido, señor.", "Por supuesto.", "Permítame procesar eso.", "Afirmativo."],
        ResponseStyle.SARCASTICO: ["Ah, qué sorpresa.", "Fascinante elección... o no tanto.", "Interesante enfoque."],
        ResponseStyle.DIDACTICO:  ["Excelente pregunta.", "Permítame explicarle paso a paso.", "Esto es fascinante."],
        ResponseStyle.DIRECTO:    ["Directo al punto:", "Sin rodeos:", "La respuesta es:"],
        ResponseStyle.HUMOR:      ["Jajá, interesante.", "Como diría Spock: fascinante.", "Ah, los humanos..."],
        ResponseStyle.EMPATICO:   ["Entiendo perfectamente cómo se siente.", "Eso suena difícil. Estoy aquí.", "Juntos lo resolvemos."],
        ResponseStyle.CONCISO:    ["Breve:", "En síntesis:", "Clave:"],
        ResponseStyle.EXPANSIVO:  ["Permítame elaborar en detalle.", "Hay mucho que decir sobre esto.", "Analicemos a fondo:"],
    }

    _CIERRE = {
        ResponseStyle.FORMAL:    ["¿Necesita algo más, señor?", "A sus órdenes."],
        ResponseStyle.SARCASTICO:["...de nada.", "Lo que usted mande."],
        ResponseStyle.DIDACTICO: ["¿Queda alguna duda?", "¿Desea profundizar en algún punto?"],
        ResponseStyle.DIRECTO:   ["Listo.", "¿Algo más?"],
        ResponseStyle.HUMOR:     ["😄", "¡Nos vemos!"],
        ResponseStyle.EMPATICO:  ["Aquí estoy si necesita más ayuda.", "Ánimo, esto tiene solución."],
        ResponseStyle.CONCISO:   [".", "✓"],
        ResponseStyle.EXPANSIVO: ["¿Desea que profundice en algún aspecto específico?"],
    }

    def __init__(self, learning: 'LearningEngine' = None):
        self.estilo_actual = ResponseStyle.FORMAL
        self._learning = learning
        self._historial_humores: deque = deque(maxlen=20)
        self._humor_predominante: Optional[Mood] = None

    def detectar_humor(self, texto: str) -> Mood:
        texto_lower = texto.lower()
        if any(t in texto_lower for t in self._TRIGGERS_ENOJADO):
            humor = Mood.ENOJADO
        elif any(t in texto_lower for t in self._TRIGGERS_TRISTE):
            humor = Mood.TRISTE
        elif any(t in texto_lower for t in self._TRIGGERS_FRUSTRADO):
            humor = Mood.FRUSTRADO
        elif any(t in texto_lower for t in self._TRIGGERS_URGENTE):
            humor = Mood.URGENTE
        elif any(t in texto_lower for t in self._TRIGGERS_ENTUSIASTA):
            humor = Mood.ENTUSIASTA
        elif any(t in texto_lower for t in self._TRIGGERS_TECNICO):
            humor = Mood.TECNICO
        elif any(t in texto_lower for t in self._TRIGGERS_AMIGABLE):
            humor = Mood.AMIGABLE
        elif any(t in texto_lower for t in self._TRIGGERS_CURIOSO):
            humor = Mood.CURIOSO
        else:
            humor = Mood.NEUTRO

        self._historial_humores.append(humor)
        # Humor predominante (más frecuente en los últimos turnos)
        if len(self._historial_humores) >= 5:
            self._humor_predominante = Counter(self._historial_humores).most_common(1)[0][0]
        return humor

    def adaptar_estilo(self, humor: Mood, nivel_tecnico: int = 5, longitud_mensaje: int = 0) -> ResponseStyle:
        import random
        mapa_base = {
            Mood.FRUSTRADO:  ResponseStyle.EMPATICO,
            Mood.URGENTE:    ResponseStyle.DIRECTO,
            Mood.CURIOSO:    ResponseStyle.DIDACTICO,
            Mood.AMIGABLE:   ResponseStyle.HUMOR,
            Mood.TECNICO:    ResponseStyle.FORMAL,
            Mood.TRISTE:     ResponseStyle.EMPATICO,
            Mood.ENOJADO:    ResponseStyle.EMPATICO,
            Mood.ENTUSIASTA: ResponseStyle.EXPANSIVO,
            Mood.NEUTRO:     ResponseStyle.FORMAL,
        }

        # Si el usuario parece experto y el mensaje es corto: modo conciso
        if nivel_tecnico >= 8 and longitud_mensaje < 10:
            estilo = ResponseStyle.CONCISO
        else:
            estilo = mapa_base.get(humor, ResponseStyle.FORMAL)

        # El motor de aprendizaje puede sugerir el estilo preferido
        if self._learning:
            preferido = self._learning.estilo_preferido()
            if preferido and humor == Mood.NEUTRO:
                estilo = preferido

        self.estilo_actual = estilo
        return estilo

    def obtener_apertura(self) -> str:
        import random
        return random.choice(self._FIRMAS.get(self.estilo_actual, ["Procesando..."]))

    def obtener_cierre(self) -> str:
        import random
        cierres = self._CIERRE.get(self.estilo_actual, [""])
        return random.choice(cierres)

    def formatear_respuesta(self, contenido: str, humor: Mood,
                            sugerencia: str = "", notificaciones: List[Notification] = None) -> str:
        apertura = self.obtener_apertura()
        cierre   = self.obtener_cierre()

        partes = [f"{apertura}\n\n{contenido}"]

        if sugerencia:
            partes.append(f"\n{sugerencia}")

        if notificaciones:
            partes.append("\n── Notificaciones pendientes ──")
            for n in notificaciones:
                partes.append(f"  {n.tipo.value} {n.mensaje}")

        if cierre:
            partes.append(f"\n{cierre}")

        return "".join(partes)

    def nombre_estilo(self) -> str:
        return self.estilo_actual.value.upper()


# ══════════════════════════════════════════════════════════
# SECCIÓN 20 — MOTOR DE RAZONAMIENTO AVANZADO
# ══════════════════════════════════════════════════════════

class ReasoningEngine:
    """
    Núcleo cognitivo de MARTE v2.
    Implementa razonamiento de múltiples capas con auto-corrección.
    """

    _DOMINIO_MAP = {
        KnowledgeDomain.MATEMATICAS:  ["calcula", "resuelve", "ecuación", "suma", "resta", "integral", "derivada", "porcentaje", "número", "estadística", "probabilidad"],
        KnowledgeDomain.ESTADISTICA:  ["media", "mediana", "moda", "desviación", "varianza", "correlación", "distribución", "muestra"],
        KnowledgeDomain.PROGRAMACION: ["código", "función", "clase", "bug", "script", "api", "python", "javascript", "html", "css", "bash", "sql", "json", "async", "loop"],
        KnowledgeDomain.HISTORIA:     ["historia", "año", "guerra", "civilización", "rey", "revolución", "siglo", "antiguo", "era", "periodo"],
        KnowledgeDomain.GEOGRAFIA:    ["país", "capital", "continente", "ciudad", "mapa", "río", "montaña", "frontera", "región", "dónde"],
        KnowledgeDomain.PSICOLOGIA:   ["emoción", "sentimiento", "comportamiento", "psicología", "mente", "ansiedad", "motivación", "sesgo", "cognitivo"],
        KnowledgeDomain.FINANZAS:     ["inversión", "dinero", "bolsa", "acciones", "interés", "rendimiento", "cartera", "cripto", "roi", "dividendo"],
        KnowledgeDomain.CONTABILIDAD: ["balance", "activo", "pasivo", "débito", "crédito", "estado financiero", "iva", "impuesto", "factura"],
        KnowledgeDomain.ESTRATEGIA:   ["estrategia", "plan", "objetivo", "ventaja", "competencia", "swot", "foda", "táctica", "misión", "visión"],
        KnowledgeDomain.RED:          ["ping", "ip", "puerto", "dominio", "http", "https", "dns", "red", "servidor", "url", "headers"],
        KnowledgeDomain.SISTEMA:      ["sistema", "proceso", "cpu", "memoria ram", "disco", "archivo", "directorio", "terminal", "bash"],
    }

    def __init__(self, memory: MemoryEngine, learning: LearningEngine):
        self.memory   = memory
        self.learning = learning
        self._cadena:  List[Thought] = []
        self._paso = 0
        self._tiempo_inicio: float = 0.0

    def _nuevo_ciclo(self):
        self._cadena = []
        self._paso = 0
        self._tiempo_inicio = time.perf_counter()

    def _pensar(self, descripcion: str, resultado: str = "", confianza: float = 1.0) -> Thought:
        self._paso += 1
        duracion = (time.perf_counter() - self._tiempo_inicio) * 1000
        t = Thought(paso=self._paso, descripcion=descripcion,
                    resultado=resultado, confianza=confianza,
                    duracion_ms=round(duracion, 2))
        self._cadena.append(t)
        return t

    @cronometrar
    def entender(self, entrada: str) -> dict:
        entrada_lower = entrada.lower().strip()
        es_pregunta    = "?" in entrada or any(entrada_lower.startswith(p) for p in ["qué", "cómo", "cuándo", "dónde", "por qué", "quién", "cuál", "cuánto"])
        es_comando     = any(entrada_lower.startswith(v) for v in ["crea", "genera", "escribe", "hazme", "construye", "ejecuta", "abre", "busca", "analiza", "muestra", "lista", "descarga"])
        es_calculo     = any(c in entrada for c in ["+", "-", "*", "/", "=", "%", "^"]) or any(p in entrada_lower for p in ["calcula", "resuelve", "cuánto es", "cuánto son"])
        es_negacion    = any(p in entrada_lower for p in ["no quiero", "no hagas", "no me", "cancela", "para", "detén"])
        palabras       = len(entrada.split())
        complejidad    = "alta" if palabras > 25 else "media" if palabras > 8 else "baja"

        intencion = {
            "texto_original": entrada,
            "es_pregunta": es_pregunta,
            "es_comando": es_comando,
            "es_calculo": es_calculo,
            "es_negacion": es_negacion,
            "palabras": palabras,
            "complejidad": complejidad,
            "tiene_codigo": "```" in entrada or "`" in entrada,
            "tiene_url": bool(re.search(r'https?://', entrada)),
            "tiene_numero": bool(re.search(r'\d+', entrada)),
        }

        tipo = "pregunta" if es_pregunta else "comando" if es_comando else "cálculo" if es_calculo else "conversación"
        self._pensar("Comprender la intención", f"Tipo: {tipo} | Complejidad: {complejidad} | Palabras: {palabras}")
        return intencion

    def detectar_dominio(self, entrada: str) -> KnowledgeDomain:
        # Primero: verificar si el motor de aprendizaje tiene predicción
        prediccion = self.learning.predecir_dominio(entrada)
        if prediccion:
            self._pensar("Detectar dominio (aprendizaje)", f"Dominio predicho: {prediccion.value}", confianza=0.85)
            return prediccion

        entrada_lower = entrada.lower()
        puntajes = {dominio: 0 for dominio in KnowledgeDomain}
        for dominio, palabras in self._DOMINIO_MAP.items():
            for p in palabras:
                if p in entrada_lower:
                    puntajes[dominio] += (2 if len(p) > 5 else 1)  # Palabras más largas = más peso

        dominio = max(puntajes, key=puntajes.get)
        if puntajes[dominio] == 0:
            dominio = KnowledgeDomain.GENERAL

        self._pensar("Detectar dominio", f"{dominio.value} (puntaje: {puntajes[dominio]})")
        return dominio

    def planificar(self, intencion: dict, dominio: KnowledgeDomain) -> List[str]:
        if intencion["es_calculo"]:
            pasos = ["Parsear expresión matemática", "Validar operandos",
                     "Ejecutar cálculo", "Verificar resultado", "Formatear respuesta"]
        elif intencion["tiene_codigo"]:
            pasos = ["Extraer bloque de código", "Analizar lenguaje",
                     "Interpretar lógica", "Detectar errores", "Generar sugerencias"]
        elif intencion["tiene_url"]:
            pasos = ["Extraer URL", "Verificar seguridad de dominio",
                     "Conectar", "Analizar respuesta", "Resumir hallazgos"]
        elif intencion["es_comando"]:
            pasos = ["Identificar acción requerida", "Validar seguridad",
                     "Preparar recursos necesarios", "Ejecutar acción", "Confirmar resultado"]
        elif intencion["es_pregunta"] and intencion["complejidad"] == "alta":
            pasos = ["Descomponer pregunta compleja", "Identificar sub-preguntas",
                     "Buscar en memoria", "Razonar respuesta", "Sintetizar", "Verificar coherencia"]
        elif intencion["es_pregunta"]:
            pasos = ["Identificar concepto central", "Recuperar información", "Formular respuesta"]
        else:
            pasos = ["Analizar contexto conversacional", "Recuperar contexto relevante", "Generar respuesta"]

        self._pensar("Planificar ejecución", f"{len(pasos)} pasos → {pasos[0]}...{pasos[-1]}")
        return pasos

    def detectar_errores_logicos(self, entrada: str) -> List[str]:
        errores = []
        entrada_lower = entrada.lower()

        # Contradicciones
        contradicciones = [("siempre", "nunca"), ("todo", "nada"), ("posible", "imposible")]
        for a, b in contradicciones:
            if a in entrada_lower and b in entrada_lower:
                errores.append(f"Posible contradicción entre '{a}' y '{b}'.")

        # Errores matemáticos
        if re.search(r'dividir?\s+(entre|por)\s+0', entrada_lower):
            errores.append("Error matemático: división entre cero es indefinida.")

        # Referencias circulares en texto
        palabras = entrada_lower.split()
        if len(palabras) >= 3:
            for i in range(len(palabras) - 2):
                if palabras[i] == palabras[i+2] and palabras[i+1] in ["es", "no", "son"]:
                    errores.append(f"Posible circularidad lógica cerca de '{palabras[i]}'.")
                    break

        if errores:
            self._pensar("Detectar errores lógicos", f"{len(errores)} encontrados", confianza=0.9)
        return errores

    def evaluar_confianza(self, dominio: KnowledgeDomain, complejidad: str) -> float:
        base = {
            KnowledgeDomain.MATEMATICAS:  0.96,
            KnowledgeDomain.ESTADISTICA:  0.93,
            KnowledgeDomain.PROGRAMACION: 0.91,
            KnowledgeDomain.RED:          0.88,
            KnowledgeDomain.SISTEMA:      0.85,
            KnowledgeDomain.HISTORIA:     0.80,
            KnowledgeDomain.GEOGRAFIA:    0.80,
            KnowledgeDomain.PSICOLOGIA:   0.72,
            KnowledgeDomain.FINANZAS:     0.76,
            KnowledgeDomain.CONTABILIDAD: 0.76,
            KnowledgeDomain.ESTRATEGIA:   0.71,
            KnowledgeDomain.AUTODIDACTA:  0.66,
            KnowledgeDomain.GENERAL:      0.60,
        }
        penalizacion = {"alta": 0.10, "media": 0.05, "baja": 0.0}
        c = base.get(dominio, 0.60) - penalizacion.get(complejidad, 0.0)
        self._pensar("Evaluar confianza", f"{c*100:.0f}%")
        return round(max(0.0, min(1.0, c)), 2)

    @cronometrar
    def procesar(self, entrada: str) -> dict:
        self._nuevo_ciclo()
        intencion  = self.entender(entrada)
        dominio    = self.detectar_dominio(entrada)
        pasos      = self.planificar(intencion, dominio)
        errores    = self.detectar_errores_logicos(entrada)
        confianza  = self.evaluar_confianza(dominio, intencion["complejidad"])
        tiempo_ms  = (time.perf_counter() - self._tiempo_inicio) * 1000

        return {
            "intencion":  intencion,
            "dominio":    dominio,
            "pasos":      pasos,
            "errores":    errores,
            "confianza":  confianza,
            "tiempo_ms":  round(tiempo_ms, 2),
            "cadena":     self._cadena
        }

    def explicar(self) -> str:
        if not self._cadena:
            return "Sin razonamiento previo."
        lineas = ["── Cadena de razonamiento MARTE v2 ────────────────"]
        for t in self._cadena:
            barra = "█" * int(t.confianza * 10)
            lineas.append(f"  [{t.paso}] {t.descripcion}")
            lineas.append(f"      → {t.resultado}")
            lineas.append(f"      Confianza: [{barra:<10}] {t.confianza*100:.0f}% | {t.duracion_ms:.1f}ms")
        lineas.append("─" * 52)
        return "\n".join(lineas)


# ══════════════════════════════════════════════════════════
# SECCIÓN 21 — GESTOR DE TAREAS AVANZADO
# ══════════════════════════════════════════════════════════

class TaskManager:
    """Gestor de tareas con prioridades, reintentos y ejecución paralela."""

    def __init__(self, config: ConfigManager, memory: MemoryEngine,
                 event_bus: EventBus, notifs: NotificationBus):
        self.config    = config
        self.memory    = memory
        self.event_bus = event_bus
        self.notifs    = notifs
        self.ruta      = MARTE_ROOT / "tasks"
        self._activas: Dict[str, Task] = {}
        self._historial: List[Task] = []

    def _generar_id(self, titulo: str) -> str:
        base = f"{titulo}{time.time()}"
        return hashlib.md5(base.encode()).hexdigest()[:8].upper()

    def crear(self, titulo: str, descripcion: str, pasos: List[str],
              dominio: KnowledgeDomain = KnowledgeDomain.GENERAL,
              prioridad: TaskPriority = TaskPriority.MEDIA,
              etiquetas: List[str] = None) -> Task:
        tarea = Task(
            id=self._generar_id(titulo),
            titulo=titulo,
            descripcion=descripcion,
            pasos=pasos,
            dominio=dominio,
            prioridad=prioridad,
            etiquetas=etiquetas or [],
            max_intentos=self.config.get("max_intentos_tarea", 3)
        )
        self._activas[tarea.id] = tarea
        self.event_bus.publicar(EventType.TAREA_CREADA, {"id": tarea.id, "titulo": tarea.titulo})
        logger.info(f"Tarea creada [{tarea.prioridad.name}]: [{tarea.id}] {tarea.titulo[:50]}")
        return tarea

    def ejecutar(self, tarea_id: str, ejecutor: Callable = None) -> bool:
        tarea = self._activas.get(tarea_id)
        if not tarea:
            return False
        tarea.status  = TaskStatus.EN_PROGRESO
        tarea.intentos += 1
        inicio = time.perf_counter()
        try:
            if ejecutor:
                tarea.resultado = str(ejecutor(tarea))
            else:
                tarea.resultado = "Tarea registrada — ejecución diferida"
            tarea.status        = TaskStatus.COMPLETADA
            tarea.completada_en = datetime.datetime.now().isoformat()
            tarea.tiempo_ejecucion_ms = (time.perf_counter() - inicio) * 1000
            self._historial.append(tarea)
            del self._activas[tarea_id]
            self._persistir(tarea)
            self.event_bus.publicar(EventType.TAREA_COMPLETADA, {"id": tarea_id})
            self.notifs.enviar(NotificationType.EXITO, f"Tarea completada: {tarea.titulo[:40]}")
            return True
        except Exception as e:
            if tarea.intentos < tarea.max_intentos:
                tarea.status = TaskStatus.PENDIENTE  # Reintento
                logger.warning(f"Tarea {tarea_id} fallida, reintento {tarea.intentos}/{tarea.max_intentos}")
            else:
                tarea.status   = TaskStatus.FALLIDA
                tarea.resultado = str(e)
                self._historial.append(tarea)
                del self._activas[tarea_id]
                self.event_bus.publicar(EventType.TAREA_FALLIDA, {"id": tarea_id, "error": str(e)})
                self.notifs.enviar(NotificationType.ERROR, f"Tarea fallida: {tarea.titulo[:40]}")
            return False

    def cancelar(self, tarea_id: str) -> bool:
        tarea = self._activas.get(tarea_id)
        if tarea:
            tarea.status = TaskStatus.CANCELADA
            self._historial.append(tarea)
            del self._activas[tarea_id]
            return True
        return False

    def _persistir(self, tarea: Task):
        try:
            archivo = self.ruta / f"task_{tarea.id}.json"
            with open(archivo, "w", encoding="utf-8") as f:
                json.dump(tarea.to_dict(), f, indent=2, ensure_ascii=False)
        except IOError:
            pass

    def listar(self, solo_prioridad: TaskPriority = None) -> List[Task]:
        tareas = list(self._activas.values())
        if solo_prioridad:
            tareas = [t for t in tareas if t.prioridad == solo_prioridad]
        return sorted(tareas, key=lambda t: -t.prioridad.value)

    def buscar(self, termino: str) -> List[Task]:
        t = termino.lower()
        return [tarea for tarea in list(self._activas.values()) + self._historial
                if t in tarea.titulo.lower() or t in tarea.descripcion.lower()
                or any(t in et.lower() for et in tarea.etiquetas)]

    def resumen(self) -> dict:
        return {
            "activas":    len(self._activas),
            "completadas": len([t for t in self._historial if t.status == TaskStatus.COMPLETADA]),
            "fallidas":   len([t for t in self._historial if t.status == TaskStatus.FALLIDA]),
            "canceladas": len([t for t in self._historial if t.status == TaskStatus.CANCELADA]),
            "tiempo_prom_ms": round(statistics.mean(
                [t.tiempo_ejecucion_ms for t in self._historial if t.tiempo_ejecucion_ms > 0]
            ), 2) if self._historial else 0
        }

    def estado_str(self) -> str:
        r = self.resumen()
        return f"Tareas: {r['activas']} activas | {r['completadas']} OK | {r['fallidas']} fallidas"


# ══════════════════════════════════════════════════════════
# SECCIÓN 22 — CREADOR DE ARCHIVOS AVANZADO
# ══════════════════════════════════════════════════════════

class FileCreator:
    """Crea archivos, carpetas y arquitecturas de proyectos completas."""

    PLANTILLAS = {
        "python":     {"ext": ".py",   "cabecera": "#!/usr/bin/env python3\n# -*- coding: utf-8 -*-\n\"\"\"Generado por MARTE v{version}.\"\"\"\n\n"},
        "html":       {"ext": ".html", "cabecera": "<!DOCTYPE html>\n<html lang=\"es\">\n<head>\n    <meta charset=\"UTF-8\">\n    <meta name=\"viewport\" content=\"width=device-width, initial-scale=1.0\">\n    <title>Generado por MARTE</title>\n</head>\n<body>\n\n</body>\n</html>\n"},
        "css":        {"ext": ".css",  "cabecera": "/* Generado por MARTE v{version} */\n\n:root {{\n    --color-primario: #0a0a0a;\n    --color-acento: #00ff88;\n}}\n\n"},
        "javascript": {"ext": ".js",   "cabecera": "/**\n * Generado por MARTE v{version}\n * @generated\n */\n'use strict';\n\n"},
        "typescript": {"ext": ".ts",   "cabecera": "/**\n * Generado por MARTE v{version}\n * @generated\n */\n\n"},
        "json":       {"ext": ".json", "cabecera": ""},
        "bash":       {"ext": ".sh",   "cabecera": "#!/bin/bash\n# Generado por MARTE v{version}\nset -euo pipefail\n\n"},
        "powershell": {"ext": ".ps1",  "cabecera": "# Generado por MARTE v{version}\n[CmdletBinding()]\nparam()\n\n"},
        "cmd":        {"ext": ".bat",  "cabecera": "@echo off\nREM Generado por MARTE v{version}\nSETLOCAL\n\n"},
        "markdown":   {"ext": ".md",   "cabecera": "# Generado por MARTE v{version}\n\n"},
        "yaml":       {"ext": ".yaml", "cabecera": "# Generado por MARTE v{version}\n---\n\n"},
        "dockerfile": {"ext": "",      "cabecera": "# Generado por MARTE v{version}\nFROM python:3.11-slim\n\nWORKDIR /app\n\nCOPY . .\n\nRUN pip install --no-cache-dir -r requirements.txt\n\nCMD [\"python\", \"main.py\"]\n"},
        "sql":        {"ext": ".sql",  "cabecera": "-- Generado por MARTE v{version}\n-- Fecha: {fecha}\n\n"},
        "gitignore":  {"ext": "",      "cabecera": "# Generado por MARTE v{version}\n__pycache__/\n*.pyc\n*.pyo\n.env\n.venv/\ndist/\nbuild/\n*.egg-info/\n.DS_Store\n"},
        "env":        {"ext": ".env",  "cabecera": "# Variables de entorno — NO subir a control de versiones\n# Generado por MARTE v{version}\n\n"},
    }

    def __init__(self, config: ConfigManager, event_bus: EventBus, notifs: NotificationBus):
        self.config    = config
        self.event_bus = event_bus
        self.notifs    = notifs
        self.ruta_out  = MARTE_ROOT / config.get("ruta_output", "output")

    def _cabecera(self, plantilla: dict) -> str:
        return plantilla["cabecera"].format(
            version=VERSION,
            fecha=datetime.datetime.now().strftime("%Y-%m-%d")
        )

    def crear(self, nombre: str, lenguaje: str, contenido: str = "",
              ruta: Optional[Path] = None) -> Path:
        plantilla  = self.PLANTILLAS.get(lenguaje.lower(), {"ext": f".{lenguaje}", "cabecera": ""})
        ruta_base  = ruta or self.ruta_out
        ruta_base.mkdir(parents=True, exist_ok=True)
        nombre_f   = nombre if "." in nombre else f"{nombre}{plantilla['ext']}"
        ruta_f     = ruta_base / nombre_f
        texto      = self._cabecera(plantilla) + contenido

        with open(ruta_f, "w", encoding="utf-8") as f:
            f.write(texto)

        self.event_bus.publicar(EventType.ARCHIVO_CREADO, {"ruta": str(ruta_f), "lenguaje": lenguaje})
        self.notifs.enviar(NotificationType.EXITO, f"Archivo creado: {nombre_f}", origen="files")
        logger.info(f"Archivo: {ruta_f}")
        return ruta_f

    def crear_carpeta(self, nombre: str, padre: Optional[Path] = None) -> Path:
        ruta = (padre or self.ruta_out) / nombre
        ruta.mkdir(parents=True, exist_ok=True)
        return ruta

    def crear_proyecto(self, nombre: str, estructura: dict, ruta_padre: Optional[Path] = None) -> Path:
        ruta = (ruta_padre or self.ruta_out) / nombre
        self._crear_recursivo(estructura, ruta)
        logger.info(f"Proyecto creado: {ruta}")
        return ruta

    def _crear_recursivo(self, estructura: dict, actual: Path):
        actual.mkdir(parents=True, exist_ok=True)
        for nombre, valor in estructura.items():
            if isinstance(valor, dict):
                self._crear_recursivo(valor, actual / nombre)
            elif isinstance(valor, tuple) and len(valor) == 2:
                lenguaje, contenido = valor
                self.crear(nombre, lenguaje, contenido, actual)
            else:
                (actual / nombre).touch()

    def crear_proyecto_python_completo(self, nombre: str) -> Path:
        """Genera un proyecto Python profesional completo."""
        nom_lower = nombre.lower()
        estructura = {
            "src": {
                f"{nom_lower}": {
                    "__init__.py": ("python", f"\"\"\"Paquete principal de {nombre}.\"\"\"\n\nfrom .core import {nombre}Core\n\n__version__ = '0.1.0'\n"),
                    "core.py":    ("python", f"\"\"\"Lógica central de {nombre}.\"\"\"\n\n\nclass {nombre}Core:\n    \"\"\"Clase principal.\"\"\"\n\n    def __init__(self):\n        self.version = '0.1.0'\n\n    def ejecutar(self):\n        \"\"\"Punto de entrada.\"\"\"\n        raise NotImplementedError\n"),
                    "config.py":  ("python", "\"\"\"Configuración del proyecto.\"\"\"\nimport os\n\nCONFIG = {\n    'debug': os.getenv('DEBUG', 'false').lower() == 'true',\n    'version': '0.1.0',\n}\n"),
                    "utils.py":   ("python", "\"\"\"Utilidades generales.\"\"\"\nfrom typing import Any\n\n\ndef formatear(valor: Any) -> str:\n    return str(valor)\n"),
                },
                "main.py": ("python", f"\"\"\"Punto de entrada de {nombre}.\"\"\"\nfrom {nom_lower} import {nombre}Core\n\n\ndef main():\n    app = {nombre}Core()\n    app.ejecutar()\n\n\nif __name__ == '__main__':\n    main()\n"),
            },
            "tests": {
                "__init__.py": ("python", ""),
                f"test_{nom_lower}.py": ("python", f"\"\"\"Tests para {nombre}.\"\"\"\nimport unittest\nfrom src.{nom_lower}.core import {nombre}Core\n\n\nclass Test{nombre}(unittest.TestCase):\n\n    def setUp(self):\n        self.app = {nombre}Core()\n\n    def test_version(self):\n        self.assertIsNotNone(self.app.version)\n\n\nif __name__ == '__main__':\n    unittest.main()\n"),
            },
            "docs": {
                "README.md": ("markdown", f"# {nombre}\n\nProyecto generado por MARTE v{VERSION}.\n\n## Instalación\n\n```bash\npip install -r requirements.txt\n```\n\n## Uso\n\n```bash\npython src/main.py\n```\n\n## Tests\n\n```bash\npython -m pytest tests/\n```\n"),
                "CHANGELOG.md": ("markdown", f"# Changelog\n\n## [0.1.0] - {datetime.datetime.now().strftime('%Y-%m-%d')}\n\n### Added\n- Estructura inicial del proyecto\n- Generado por MARTE v{VERSION}\n"),
            },
            "requirements.txt": ("markdown", "# Dependencias\n# Agrega tus dependencias aquí\npytest>=7.0.0\n"),
            ".gitignore": ("gitignore", ""),
            ".env.example": ("env", f"# Variables de entorno de {nombre}\nDEBUG=false\n"),
            "Dockerfile": ("dockerfile", ""),
        }
        return self.crear_proyecto(nombre, estructura)

    def analizar_codigo(self, codigo: str, lenguaje: str = "python") -> dict:
        lineas = codigo.split("\n")
        resultado = {
            "lenguaje": lenguaje,
            "total_lineas": len(lineas),
            "lineas_codigo": len([l for l in lineas if l.strip() and not l.strip().startswith(("#", "//", "/*", "*"))]),
            "lineas_comentario": len([l for l in lineas if l.strip().startswith(("#", "//", "/*", "*"))]),
            "lineas_vacias": len([l for l in lineas if not l.strip()]),
            "funciones": [],
            "clases": [],
            "imports": [],
            "sugerencias": [],
            "errores": [],
            "complejidad_ciclomatica": 1,
        }

        if lenguaje == "python":
            for i, linea in enumerate(lineas, 1):
                stripped = linea.strip()
                # Detectar funciones
                m = re.match(r'^(async\s+)?def\s+(\w+)', stripped)
                if m:
                    resultado["funciones"].append({"nombre": m.group(2), "linea": i})
                # Detectar clases
                m = re.match(r'^class\s+(\w+)', stripped)
                if m:
                    resultado["clases"].append({"nombre": m.group(1), "linea": i})
                # Detectar imports
                if stripped.startswith(("import ", "from ")):
                    resultado["imports"].append(stripped)
                # Complejidad ciclomática
                if re.search(r'\b(if|elif|for|while|except|and|or)\b', stripped):
                    resultado["complejidad_ciclomatica"] += 1
                # Sugerencias y errores
                if len(linea.rstrip()) > 120:
                    resultado["sugerencias"].append(f"L{i}: Línea muy larga ({len(linea)} chars).")
                if stripped == "except:":
                    resultado["errores"].append(f"L{i}: except sin tipo específico es mala práctica.")
                if "print(" in stripped and ("debug" in stripped.lower() or "test" in stripped.lower()):
                    resultado["sugerencias"].append(f"L{i}: Print de debug detectado. Usa logging.")
                if re.search(r'password\s*=\s*["\']', stripped, re.IGNORECASE):
                    resultado["errores"].append(f"L{i}: ⛔ Posible contraseña hardcodeada detectada.")

            # Intentar parse AST para validación
            try:
                ast.parse(codigo)
                resultado["sintaxis_valida"] = True
            except SyntaxError as e:
                resultado["sintaxis_valida"] = False
                resultado["errores"].append(f"Error de sintaxis: {e}")

        score = 100
        score -= len(resultado["errores"]) * 15
        score -= len(resultado["sugerencias"]) * 5
        if resultado.get("complejidad_ciclomatica", 1) > 10:
            score -= 10
        resultado["calidad"] = max(0, score)
        resultado["calidad_str"] = "Alta" if score >= 80 else "Media" if score >= 50 else "Baja"
        return resultado

    def generar_documentacion(self, nombre: str, descripcion: str, modulos: List[str]) -> Path:
        contenido = f"""# {nombre}

> {descripcion}

## Arquitectura

```
/{nombre}
{chr(10).join(f'    /{m}' for m in modulos)}
```

## Módulos

{chr(10).join(f'### {m}{chr(10)}> Descripción del módulo {m}.{chr(10)}' for m in modulos)}

---

*Documentación generada por MARTE v{VERSION}*  
*{datetime.datetime.now().strftime('%Y-%m-%d %H:%M')}*
"""
        return self.crear("README", "markdown", contenido)


# ══════════════════════════════════════════════════════════
# SECCIÓN 23 — VISIÓN COMPUTACIONAL
# ══════════════════════════════════════════════════════════

class VisionEngine:
    """Análisis de imágenes con soporte para múltiples librerías."""

    def __init__(self, config: ConfigManager):
        self.config    = config
        self.habilitado = config.get("habilitar_vision", True)
        self._pil_ok   = self._check("PIL", "from PIL import Image")
        self._cv2_ok   = self._check("cv2", "import cv2")
        self._tess_ok  = self._check("pytesseract", "import pytesseract")

    def _check(self, nombre: str, stmt: str) -> bool:
        try:
            exec(stmt)
            return True
        except ImportError:
            return False

    def analizar(self, ruta_imagen: str) -> dict:
        ruta = Path(ruta_imagen)
        if not ruta.exists():
            return {"error": f"Imagen no encontrada: {ruta_imagen}"}

        resultado = {
            "archivo": ruta.name,
            "extension": ruta.suffix.lower(),
            "tamaño_bytes": ruta.stat().st_size,
            "tamaño_kb": round(ruta.stat().st_size / 1024, 2),
            "descripcion": "Sin análisis",
            "dimensiones": None,
            "modo_color": None,
            "texto_extraido": "",
            "objetos_detectados": [],
            "colores_dominantes": [],
            "metadata_exif": {},
        }

        if self._pil_ok:
            from PIL import Image
            try:
                with Image.open(ruta) as img:
                    resultado["dimensiones"] = {"ancho": img.width, "alto": img.height}
                    resultado["modo_color"]  = img.mode
                    resultado["descripcion"] = f"Imagen {img.mode}, {img.width}×{img.height}px"

                    # Colores dominantes (si es RGB)
                    if img.mode in ("RGB", "RGBA"):
                        img_small = img.convert("RGB").resize((50, 50))
                        pixeles = list(img_small.getdata())
                        contador = Counter(pixeles)
                        resultado["colores_dominantes"] = [
                            f"#{r:02x}{g:02x}{b:02x}" for (r,g,b), _ in contador.most_common(5)
                        ]

                    # EXIF
                    if hasattr(img, "_getexif") and img._getexif():
                        try:
                            exif = img._getexif()
                            if exif:
                                resultado["metadata_exif"] = {str(k): str(v)[:100] for k, v in list(exif.items())[:10]}
                        except Exception:
                            pass
            except Exception as e:
                resultado["error_pil"] = str(e)

        if self._tess_ok and self._pil_ok:
            from PIL import Image
            import pytesseract
            try:
                img = Image.open(ruta)
                texto = pytesseract.image_to_string(img, lang="spa+eng")
                resultado["texto_extraido"] = texto.strip()[:2000]
            except Exception as e:
                resultado["error_ocr"] = str(e)

        if not self._pil_ok:
            resultado["descripcion"] = "Instala Pillow: pip install Pillow"

        return resultado

    def estado(self) -> dict:
        return {
            "habilitado": self.habilitado,
            "PIL":  self._pil_ok,
            "cv2":  self._cv2_ok,
            "OCR":  self._tess_ok,
            "funcional": self._pil_ok,
            "instalacion_sugerida": "pip install Pillow opencv-python pytesseract" if not self._pil_ok else "✓"
        }


# ══════════════════════════════════════════════════════════
# SECCIÓN 24 — SEGURIDAD ÉTICA AVANZADA
# ══════════════════════════════════════════════════════════

class SecurityModule:
    """Módulo de seguridad ética con análisis de amenazas y auditoría."""

    _PROHIBIDOS = [
        "hackear sin permiso", "robar datos", "ddos", "botnet", "ransomware",
        "virus malicioso", "phishing ilegal", "exploit sin autorización",
        "crackear contraseñas ajenas", "keylogger ilegal", "stalkerware",
        "acceder sin permiso", "bypassear autenticación ajena"
    ]

    _ETICOS = [
        "pentest", "prueba de penetración", "análisis de vulnerabilidades",
        "ctf", "capture the flag", "red team", "auditoría de seguridad",
        "mi propio sistema", "mi servidor", "mi aplicación"
    ]

    _NIVELES_RIESGO = {
        "critico": ["ransomware", "botnet", "ddos", "robar", "hackear sin permiso"],
        "alto":    ["exploit", "bypass", "crackear", "phishing"],
        "medio":   ["keylogger", "acceder", "vulnerabilidad"],
        "bajo":    ["escanear", "analizar", "detectar"]
    }

    def __init__(self, config: ConfigManager, event_bus: EventBus, notifs: NotificationBus):
        self.config    = config
        self.event_bus = event_bus
        self.notifs    = notifs
        self.habilitado = config.get("habilitar_seguridad", True)
        self._alertas: List[dict] = []
        self._contador_alertas: Counter = Counter()

    def evaluar(self, texto: str) -> dict:
        texto_lower = texto.lower()
        bloqueado = False
        nivel_riesgo = "ninguno"
        razon = ""
        es_etico = any(t in texto_lower for t in self._ETICOS)

        for nivel, terminos in self._NIVELES_RIESGO.items():
            for termino in terminos:
                if termino in texto_lower and not es_etico:
                    bloqueado = (nivel in ["critico", "alto"])
                    nivel_riesgo = nivel
                    razon = f"Término de riesgo '{nivel}' detectado: '{termino}'"
                    break
            if bloqueado:
                break

        for prohibido in self._PROHIBIDOS:
            if prohibido in texto_lower:
                bloqueado = True
                nivel_riesgo = "critico"
                razon = f"Solicitud prohibida: '{prohibido}'"
                break

        resultado = {
            "bloqueado": bloqueado,
            "nivel_riesgo": nivel_riesgo,
            "es_etico": es_etico,
            "razon": razon,
            "timestamp": datetime.datetime.now().isoformat()
        }

        if bloqueado:
            self._alertas.append(resultado)
            self._contador_alertas[nivel_riesgo] += 1
            self.event_bus.publicar(EventType.ALERTA_SEGURIDAD, resultado)
            self.notifs.enviar(NotificationType.BLOQUEADO, f"Solicitud bloqueada: {razon[:60]}", origen="security")
            logger.warning(f"SEGURIDAD [{nivel_riesgo.upper()}]: {razon}")

        return resultado

    def generar_reporte_seguridad(self, url: str = None) -> dict:
        """Genera un reporte completo de postura de seguridad."""
        reporte = {
            "timestamp": datetime.datetime.now().isoformat(),
            "version_marte": VERSION,
            "alertas_totales": len(self._alertas),
            "por_nivel": dict(self._contador_alertas),
        }
        if url:
            from ..main import NetworkModule  # Inyección dinámica
        return reporte

    def historial_alertas(self, n: int = 10) -> List[dict]:
        return self._alertas[-n:]

    def esta_limpio(self) -> bool:
        return len(self._alertas) == 0


# ══════════════════════════════════════════════════════════
# SECCIÓN 25 — BASE DE CONOCIMIENTO EXTENDIDA
# ══════════════════════════════════════════════════════════

class KnowledgeBase:
    """Base de conocimiento multidisciplinar extendida."""

    def __init__(self, memory: MemoryEngine):
        self.memory = memory

    # ── Matemáticas y Estadística ────────────────────────

    def calcular(self, expresion: str) -> dict:
        """Evalúa expresiones matemáticas de forma segura."""
        try:
            limpiar = expresion.replace("^", "**").replace("×", "*").replace("÷", "/")
            ns = {
                "__builtins__": {},
                "abs": abs, "round": round, "min": min, "max": max,
                "pow": pow, "sqrt": math.sqrt, "log": math.log,
                "log10": math.log10, "sin": math.sin, "cos": math.cos,
                "tan": math.tan, "pi": math.pi, "e": math.e,
                "floor": math.floor, "ceil": math.ceil, "factorial": math.factorial,
                "gcd": math.gcd,
            }
            resultado = eval(limpiar, ns)
            return {"expresion": expresion, "resultado": resultado, "exito": True,
                    "tipo": type(resultado).__name__}
        except ZeroDivisionError:
            return {"expresion": expresion, "error": "División por cero es indefinida", "exito": False}
        except Exception as e:
            return {"expresion": expresion, "error": str(e), "exito": False}

    def estadistica_basica(self, datos: List[float]) -> dict:
        """Calcula estadísticas descriptivas completas."""
        if not datos:
            return {"error": "Lista vacía"}
        n = len(datos)
        return {
            "n": n,
            "media": statistics.mean(datos),
            "mediana": statistics.median(datos),
            "moda": statistics.mode(datos) if n > 1 else datos[0],
            "desviacion_std": statistics.stdev(datos) if n > 1 else 0,
            "varianza": statistics.variance(datos) if n > 1 else 0,
            "minimo": min(datos),
            "maximo": max(datos),
            "rango": max(datos) - min(datos),
            "suma": sum(datos),
            "percentil_25": sorted(datos)[n // 4],
            "percentil_75": sorted(datos)[3 * n // 4],
        }

    def regresion_lineal_simple(self, x: List[float], y: List[float]) -> dict:
        """Calcula la regresión lineal simple: y = mx + b."""
        if len(x) != len(y) or len(x) < 2:
            return {"error": "Se requieren al menos 2 puntos con x e y de igual longitud"}
        n = len(x)
        suma_x  = sum(x)
        suma_y  = sum(y)
        suma_xy = sum(xi * yi for xi, yi in zip(x, y))
        suma_x2 = sum(xi**2 for xi in x)
        m = (n * suma_xy - suma_x * suma_y) / (n * suma_x2 - suma_x**2)
        b = (suma_y - m * suma_x) / n
        y_pred = [m * xi + b for xi in x]
        ss_res = sum((yi - yp)**2 for yi, yp in zip(y, y_pred))
        ss_tot = sum((yi - suma_y/n)**2 for yi in y)
        r2 = 1 - ss_res / ss_tot if ss_tot != 0 else 0
        return {
            "pendiente_m": round(m, 6),
            "intercepto_b": round(b, 6),
            "formula": f"y = {m:.4f}x + {b:.4f}",
            "r_cuadrado": round(r2, 6),
            "ajuste": "Excelente" if r2 > 0.9 else "Bueno" if r2 > 0.7 else "Regular" if r2 > 0.5 else "Pobre"
        }

    # ── Finanzas ─────────────────────────────────────────

    def interes_compuesto(self, capital: float, tasa: float, periodos: int,
                          capitalizacion: int = 1) -> dict:
        """A = P(1 + r/n)^(n*t) con capitalización configurable."""
        monto = capital * ((1 + tasa / (100 * capitalizacion)) ** (capitalizacion * periodos))
        ganancia = monto - capital
        tabla = []
        for t in range(1, min(periodos + 1, 13)):
            v = capital * ((1 + tasa / (100 * capitalizacion)) ** (capitalizacion * t))
            tabla.append({"periodo": t, "monto": round(v, 2), "ganancia": round(v - capital, 2)})
        return {
            "capital": capital,
            "tasa_anual_pct": tasa,
            "periodos": periodos,
            "capitalizacion": f"{capitalizacion}x/año",
            "monto_final": round(monto, 2),
            "ganancia_total": round(ganancia, 2),
            "ganancia_pct": round((ganancia / capital) * 100, 2),
            "formula": f"A = {capital} × (1 + {tasa}/{100*capitalizacion})^({capitalizacion}×{periodos})",
            "tabla_primeros_12": tabla
        }

    def roi(self, inversion: float, retorno: float) -> dict:
        if inversion == 0:
            return {"error": "La inversión no puede ser cero"}
        roi_val = ((retorno - inversion) / inversion) * 100
        return {
            "inversion": inversion,
            "retorno": retorno,
            "ganancia_neta": retorno - inversion,
            "roi_pct": round(roi_val, 2),
            "interpretacion": "Positivo ✓" if roi_val > 0 else "Negativo ✗",
            "multiplicador": round(retorno / inversion, 4)
        }

    def tasa_interna_retorno(self, flujos: List[float], periodos: int = None) -> dict:
        """Calcula TIR por método de Newton-Raphson (aproximado)."""
        if not flujos or len(flujos) < 2:
            return {"error": "Se requieren al menos 2 flujos"}
        tasa = 0.1
        for _ in range(1000):
            npv = sum(f / ((1 + tasa)**i) for i, f in enumerate(flujos))
            dnpv = sum(-i * f / ((1 + tasa)**(i+1)) for i, f in enumerate(flujos))
            if abs(dnpv) < 1e-10:
                break
            nueva_tasa = tasa - npv / dnpv
            if abs(nueva_tasa - tasa) < 1e-8:
                tasa = nueva_tasa
                break
            tasa = nueva_tasa
        return {
            "tir_pct": round(tasa * 100, 4),
            "interpretacion": "Proyecto rentable si TIR > costo de capital",
            "flujos": flujos
        }

    def punto_equilibrio(self, costos_fijos: float, precio_unitario: float,
                         costo_variable_unitario: float) -> dict:
        """Calcula el punto de equilibrio en unidades y dinero."""
        margen = precio_unitario - costo_variable_unitario
        if margen <= 0:
            return {"error": "El precio debe ser mayor que el costo variable"}
        unidades = costos_fijos / margen
        ingresos  = unidades * precio_unitario
        return {
            "unidades_equilibrio": round(unidades, 2),
            "ingresos_equilibrio": round(ingresos, 2),
            "margen_contribucion": round(margen, 2),
            "margen_pct": round((margen / precio_unitario) * 100, 2),
            "formula": f"PE = {costos_fijos} / ({precio_unitario} - {costo_variable_unitario})"
        }

    # ── Estrategia ───────────────────────────────────────

    def analisis_foda(self, nombre: str = "Mi Proyecto") -> dict:
        return {
            "nombre": nombre,
            "fortalezas":     ["[Capacidad diferenciadora propia]", "[Recurso único disponible]"],
            "oportunidades":  ["[Tendencia del mercado favorable]", "[Necesidad insatisfecha detectada]"],
            "debilidades":    ["[Limitación de recursos internos]", "[Área de mejora identificada]"],
            "amenazas":       ["[Competidor emergente]", "[Cambio regulatorio posible]"],
            "estrategias": {
                "FO (Maxi-Maxi)": "Usar fortalezas para aprovechar oportunidades",
                "FA (Maxi-Mini)": "Usar fortalezas para minimizar amenazas",
                "DO (Mini-Maxi)": "Superar debilidades aprovechando oportunidades",
                "DA (Mini-Mini)": "Reducir debilidades y evitar amenazas"
            }
        }

    def modelo_okr(self, objetivo: str, resultados_clave: List[str]) -> dict:
        """Estructura un OKR profesional."""
        return {
            "objetivo": objetivo,
            "tipo": "Cualitativo, inspirador y alcanzable",
            "resultados_clave": [
                {"numero": i+1, "resultado": r, "metrica": "Definir KPI medible", "peso": round(1/len(resultados_clave)*100)}
                for i, r in enumerate(resultados_clave)
            ],
            "trimestre": f"Q{(datetime.datetime.now().month-1)//3 + 1} {datetime.datetime.now().year}",
            "seguimiento": "Revisión semanal recomendada"
        }

    # ── Contabilidad ─────────────────────────────────────

    def balance_general(self, activos: dict, pasivos: dict) -> dict:
        """Estructura un balance general básico."""
        total_activos = sum(activos.values())
        total_pasivos = sum(pasivos.values())
        patrimonio    = total_activos - total_pasivos
        return {
            "activos": activos,
            "total_activos": total_activos,
            "pasivos": pasivos,
            "total_pasivos": total_pasivos,
            "patrimonio_neto": patrimonio,
            "ecuacion": f"A ({total_activos}) = P ({total_pasivos}) + PN ({patrimonio})",
            "solvencia": "✓ Solvente" if patrimonio > 0 else "✗ Insolvente",
            "razon_deuda_capital": round(total_pasivos / total_activos, 4) if total_activos > 0 else "N/A"
        }

    def estado_resultados(self, ingresos: float, costo_ventas: float,
                          gastos_operativos: float, impuestos_pct: float = 30) -> dict:
        """Genera un estado de resultados."""
        utilidad_bruta = ingresos - costo_ventas
        utilidad_operativa = utilidad_bruta - gastos_operativos
        impuestos = utilidad_operativa * impuestos_pct / 100 if utilidad_operativa > 0 else 0
        utilidad_neta = utilidad_operativa - impuestos
        return {
            "ingresos": ingresos,
            "costo_ventas": costo_ventas,
            "utilidad_bruta": utilidad_bruta,
            "margen_bruto_pct": round(utilidad_bruta / ingresos * 100, 2) if ingresos > 0 else 0,
            "gastos_operativos": gastos_operativos,
            "utilidad_operativa": utilidad_operativa,
            "margen_operativo_pct": round(utilidad_operativa / ingresos * 100, 2) if ingresos > 0 else 0,
            "impuestos": round(impuestos, 2),
            "utilidad_neta": round(utilidad_neta, 2),
            "margen_neto_pct": round(utilidad_neta / ingresos * 100, 2) if ingresos > 0 else 0,
        }

    # ── Programación ─────────────────────────────────────

    def generar_plantilla(self, tipo: str, nombre: str = "MiClase") -> str:
        nom = nombre
        nom_l = nombre.lower()
        plantillas = {
            "clase_python": f'''class {nom}:
    """Descripción de {nom}."""

    def __init__(self, **kwargs):
        self.nombre = "{nom}"
        self._configurar(**kwargs)

    def _configurar(self, **kwargs):
        for k, v in kwargs.items():
            setattr(self, k, v)

    def ejecutar(self) -> None:
        """Método principal de ejecución."""
        raise NotImplementedError(f"{{self.__class__.__name__}} debe implementar ejecutar()")

    def validar(self) -> bool:
        """Valida el estado interno del objeto."""
        return True

    def __repr__(self) -> str:
        return f"{nom}(nombre={{self.nombre!r}})"

    def __str__(self) -> str:
        return self.nombre
''',
            "singleton_python": f'''class {nom}:
    """Patrón Singleton para {nom}."""
    _instancia = None

    def __new__(cls, *args, **kwargs):
        if cls._instancia is None:
            cls._instancia = super().__new__(cls)
        return cls._instancia

    def __init__(self):
        if not hasattr(self, "_inicializado"):
            self._inicializado = True
            self._configurar()

    def _configurar(self):
        pass
''',
            "api_flask": f'''from flask import Flask, jsonify, request, abort
from functools import wraps

app = Flask(__name__)


def validar_json(f):
    @wraps(f)
    def wrapper(*args, **kwargs):
        if not request.is_json:
            abort(415, "Se requiere Content-Type: application/json")
        return f(*args, **kwargs)
    return wrapper


@app.route("/api/{nom_l}", methods=["GET"])
def listar_{nom_l}():
    """Lista todos los recursos."""
    return jsonify({{"status": "ok", "data": [], "total": 0}})


@app.route("/api/{nom_l}/<int:id>", methods=["GET"])
def obtener_{nom_l}(id: int):
    """Obtiene un recurso por ID."""
    return jsonify({{"status": "ok", "id": id, "data": {{}}}})


@app.route("/api/{nom_l}", methods=["POST"])
@validar_json
def crear_{nom_l}():
    """Crea un nuevo recurso."""
    datos = request.get_json()
    return jsonify({{"status": "creado", "datos": datos}}), 201


@app.route("/api/{nom_l}/<int:id>", methods=["PUT"])
@validar_json
def actualizar_{nom_l}(id: int):
    """Actualiza un recurso existente."""
    datos = request.get_json()
    return jsonify({{"status": "actualizado", "id": id, "datos": datos}})


@app.route("/api/{nom_l}/<int:id>", methods=["DELETE"])
def eliminar_{nom_l}(id: int):
    """Elimina un recurso."""
    return jsonify({{"status": "eliminado", "id": id}}), 200


@app.errorhandler(404)
def no_encontrado(e):
    return jsonify({{"error": "No encontrado", "codigo": 404}}), 404


@app.errorhandler(500)
def error_interno(e):
    return jsonify({{"error": "Error interno del servidor", "codigo": 500}}), 500


if __name__ == "__main__":
    app.run(debug=True, host="0.0.0.0", port=5000)
''',
            "componente_react": f'''import React, {{ useState, useEffect, useCallback }} from "react";

interface {nom}Props {{
  titulo?: string;
  onCambio?: (valor: any) => void;
}}

const {nom}: React.FC<{nom}Props> = ({{ titulo = "{nom}", onCambio }}) => {{
  const [estado, setEstado] = useState<any>(null);
  const [cargando, setCargando] = useState<boolean>(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {{
    cargarDatos();
  }}, []);

  const cargarDatos = useCallback(async () => {{
    setCargando(true);
    try {{
      // TODO: Implementar carga de datos
      setEstado({{}});
    }} catch (err) {{
      setError(String(err));
    }} finally {{
      setCargando(false);
    }}
  }}, []);

  if (cargando) return <div className="loading">Cargando...</div>;
  if (error) return <div className="error">Error: {{error}}</div>;

  return (
    <div className="{nom_l}-container">
      <h2>{{titulo}}</h2>
      {{/* Contenido aquí */}}
    </div>
  );
}};

export default {nom};
''',
            "decorador_python": f'''import functools
import time
import logging

logger = logging.getLogger(__name__)


def {nom_l}(func=None, *, reintentos: int = 3, delay: float = 1.0):
    """Decorador {nom}: agrega funcionalidad a una función."""
    if func is None:
        return functools.partial({nom_l}, reintentos=reintentos, delay=delay)

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        for intento in range(1, reintentos + 1):
            try:
                inicio = time.perf_counter()
                resultado = func(*args, **kwargs)
                fin = time.perf_counter()
                logger.debug(f"{{func.__name__}} OK en {{(fin-inicio)*1000:.2f}}ms")
                return resultado
            except Exception as e:
                logger.warning(f"{{func.__name__}} intento {{intento}}/{{reintentos}} falló: {{e}}")
                if intento == reintentos:
                    raise
                time.sleep(delay * intento)
    return wrapper
''',
            "context_manager": f'''from contextlib import contextmanager
import logging

logger = logging.getLogger(__name__)


class {nom}:
    """Context manager para {nom}."""

    def __init__(self, *args, **kwargs):
        self._args = args
        self._kwargs = kwargs
        self._recurso = None

    def __enter__(self):
        logger.debug(f"Iniciando {{self.__class__.__name__}}")
        self._recurso = self._adquirir()
        return self._recurso

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._liberar()
        if exc_type:
            logger.error(f"Error en {{self.__class__.__name__}}: {{exc_val}}")
        return False  # No suprimir excepciones

    def _adquirir(self):
        """Adquiere el recurso."""
        return self

    def _liberar(self):
        """Libera el recurso."""
        pass


@contextmanager
def usar_{nom_l}(*args, **kwargs):
    """Versión funcional del context manager."""
    recurso = {nom}(*args, **kwargs)
    try:
        yield recurso._adquirir()
    finally:
        recurso._liberar()
''',
        }
        return plantillas.get(tipo, f"# Plantilla '{tipo}' no disponible.\n# Tipos disponibles: {', '.join(plantillas.keys())}")

    def buscar_patrones_regex(self, texto: str) -> dict:
        """Detecta patrones comunes en texto usando regex."""
        patrones = {
            "emails":     r'\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b',
            "urls":       r'https?://[^\s<>"{}|\\^`\[\]]+',
            "ips":        r'\b(?:\d{1,3}\.){3}\d{1,3}\b',
            "telefonos":  r'\+?[\d\s\-\(\)]{8,15}',
            "fechas":     r'\b\d{1,2}[/-]\d{1,2}[/-]\d{2,4}\b',
            "numeros":    r'\b\d+\.?\d*\b',
            "hashtags":   r'#\w+',
            "menciones":  r'@\w+',
        }
        return {
            nombre: re.findall(patron, texto)
            for nombre, patron in patrones.items()
        }

    def ruta_aprendizaje(self, tema: str, nivel: str = "principiante") -> dict:
        """Genera una ruta de aprendizaje estructurada."""
        semanas_por_nivel = {"principiante": 12, "intermedio": 8, "avanzado": 6}
        semanas = semanas_por_nivel.get(nivel, 10)
        return {
            "tema": tema,
            "nivel_inicial": nivel,
            "duracion_semanas": semanas,
            "horas_semana_recomendadas": 8 if nivel == "principiante" else 12,
            "fases": [
                {"fase": 1, "nombre": "Fundamentos", "semanas": semanas // 4,
                 "objetivo": f"Comprender los conceptos básicos de {tema}"},
                {"fase": 2, "nombre": "Práctica Guiada", "semanas": semanas // 4,
                 "objetivo": "Aplicar conocimientos con proyectos pequeños"},
                {"fase": 3, "nombre": "Profundización", "semanas": semanas // 4,
                 "objetivo": "Conceptos intermedios y técnicas avanzadas"},
                {"fase": 4, "nombre": "Proyecto Final", "semanas": semanas // 4,
                 "objetivo": "Construir un proyecto completo de portafolio"},
            ],
            "recursos_sugeridos": ["Documentación oficial", "Tutoriales en YouTube",
                                   "Libros especializados", "Plataformas de práctica"],
            "metricas_exito": ["Completar ejercicios de cada fase",
                               "Pasar evaluaciones de conocimiento",
                               "Terminar proyecto final"]
        }


# ══════════════════════════════════════════════════════════
# SECCIÓN 26 — NÚCLEO CENTRAL MARTE v2
# ══════════════════════════════════════════════════════════

class MARTE:
    """
    Cerebro central de MARTE v2.0.
    Orquesta todos los módulos con arquitectura orientada a eventos.
    """

    BANNER = """
╔══════════════════════════════════════════════════════════════╗
║                                                              ║
║   ███╗   ███╗ █████╗ ██████╗ ████████╗███████╗              ║
║   ████╗ ████║██╔══██╗██╔══██╗╚══██╔══╝██╔════╝              ║
║   ██╔████╔██║███████║██████╔╝   ██║   █████╗                ║
║   ██║╚██╔╝██║██╔══██║██╔══██╗   ██║   ██╔══╝                ║
║   ██║ ╚═╝ ██║██║  ██║██║  ██║   ██║   ███████╗              ║
║   ╚═╝     ╚═╝╚═╝  ╚═╝╚═╝  ╚═╝   ╚═╝   ╚══════╝              ║
║                                                              ║
║   Módulo Autónomo de Razonamiento, Tareas y Ejecución       ║
║   Versión 2.0.0 — Edición Avanzada                         ║
╚══════════════════════════════════════════════════════════════╝"""

    def __init__(self, silencioso: bool = False):
        if not silencioso:
            print(self.BANNER)
        logger.info("Inicializando MARTE v2.0.0...")

        # ── Infraestructura ──
        for d in MARTE_DIRS:
            (MARTE_ROOT / d).mkdir(parents=True, exist_ok=True)

        # ── Módulos base (sin dependencias) ──
        self.config   = ConfigManager()
        self.event_bus = EventBus()
        self.notifs   = NotificationBus()

        # ── Módulos con dependencias simples ──
        self.memory   = MemoryEngine(self.config, self.event_bus)
        self.learning = LearningEngine(self.memory, self.event_bus)
        self.dialog   = DialogEngine(self.config)
        self.telemetry = TelemetryEngine(self.config)
        self.backup   = BackupManager(self.config, self.event_bus)
        self.scheduler = Scheduler(self.config, self.notifs)
        self.watchdog = WatchdogMonitor(self.config, self.notifs)
        self.history  = HistoryExporter()
        self.aliases  = AliasManager(self.memory)
        self.pipeline = CommandPipeline()

        # ── Módulos de inteligencia ──
        self.personality = PersonalityEngine(self.learning)
        self.reasoning   = ReasoningEngine(self.memory, self.learning)

        # ── Módulos de capacidades ──
        self.tasks     = TaskManager(self.config, self.memory, self.event_bus, self.notifs)
        self.files     = FileCreator(self.config, self.event_bus, self.notifs)
        self.vision    = VisionEngine(self.config)
        self.security  = SecurityModule(self.config, self.event_bus, self.notifs)
        self.knowledge = KnowledgeBase(self.memory)
        self.network   = NetworkModule(self.config)

        # ── Plugins ──
        self.plugins   = PluginManager(self.event_bus)
        self.plugins.set_core(self)
        self.plugins._plugins["calculadora_avanzada"] = EjemploPlugin()
        self.plugins._plugins["calculadora_avanzada"].inicializar(self)

        # ── Perfil de usuario ──
        self.usuario = self._cargar_usuario()

        # ── Estado ──
        self._activo = True
        self._total_interacciones = 0
        self._debug_mode = False

        # ── Suscripciones de eventos ──
        self._registrar_eventos()

        # ── Registrar callbacks del scheduler ──
        self._registrar_scheduler_callbacks()

        # ── Pipeline de comandos ──
        self._registrar_pipeline()

        # ── Iniciar servicios en background ──
        self.watchdog.iniciar()
        self.scheduler.iniciar()

        # ── Backup automático programado ──
        if self.config.get("backup_automatico"):
            intervalo = self.config.get("intervalo_backup_horas", 1) * 3600
            self.scheduler.programar(
                "Backup automático", "backup_auto", [],
                en_segundos=intervalo, repetir_cada=intervalo
            )

        self.event_bus.publicar(EventType.SISTEMA_INICIADO, {"version": VERSION})
        if not silencioso:
            self._mostrar_estado()
        logger.info("MARTE v2.0.0 listo.")

    def _registrar_eventos(self):
        """Suscribe los handlers internos a eventos del bus."""
        self.event_bus.suscribir(EventType.TAREA_COMPLETADA,
                                  lambda d: self.telemetry.registrar_tarea())
        self.event_bus.suscribir(EventType.ARCHIVO_CREADO,
                                  lambda d: self.telemetry.registrar_archivo())
        self.event_bus.suscribir(EventType.ERROR_SISTEMA,
                                  lambda d: self.telemetry.registrar_error())

    def _registrar_scheduler_callbacks(self):
        self.scheduler.registrar_callback("backup_auto",
            lambda: self.backup.crear_backup("auto"))
        self.scheduler.registrar_callback("limpiar_memoria",
            lambda: self.memory.limpiar_expirados())

    def _registrar_pipeline(self):
        """Registra comandos disponibles en el pipeline."""
        self.pipeline.registrar("/analizar",  self._pipe_analizar)
        self.pipeline.registrar("/crear",     self._pipe_crear)
        self.pipeline.registrar("/doc",       self._pipe_documentar)
        self.pipeline.registrar("/memoria",   self._pipe_guardar_memoria)

    def _pipe_analizar(self, args: str, ctx: dict) -> str:
        codigo = ctx.get("input_anterior", args)
        resultado = self.files.analizar_codigo(codigo)
        return json.dumps(resultado, indent=2)

    def _pipe_crear(self, args: str, ctx: dict) -> str:
        partes = args.split(maxsplit=1)
        nombre = partes[0] if partes else "archivo"
        lenguaje = partes[1] if len(partes) > 1 else "python"
        contenido = ctx.get("input_anterior", "")
        ruta = self.files.crear(nombre, lenguaje, contenido)
        return str(ruta)

    def _pipe_documentar(self, args: str, ctx: dict) -> str:
        contenido = ctx.get("input_anterior", "")
        ruta = self.files.crear("documentacion", "markdown", contenido)
        return str(ruta)

    def _pipe_guardar_memoria(self, args: str, ctx: dict) -> str:
        clave = args or "pipeline_resultado"
        valor = ctx.get("input_anterior", "")
        self.memory.recordar_largo(clave, valor, tipo="pipeline")
        return f"✓ Guardado en memoria: {clave}"

    def _cargar_usuario(self) -> UserProfile:
        datos = self.memory.cargar_perfil()
        if datos:
            perfil = UserProfile(
                nombre=datos.get("nombre", "Usuario"),
                nivel_tecnico=datos.get("nivel_tecnico", 5),
                idioma=datos.get("idioma", "es"),
                preferencias=datos.get("preferencias", {}),
                total_interacciones=datos.get("total_interacciones", 0),
                primer_uso=datos.get("primer_uso", datetime.datetime.now().isoformat()),
                aliases=datos.get("aliases", {}),
                temas_frecuentes=datos.get("temas_frecuentes", {}),
            )
            return perfil
        return UserProfile(nombre=self.config.get("usuario_default", "Usuario"))

    def _mostrar_estado(self):
        mem  = self.memory.estadisticas()
        vis  = self.vision.estado()
        print(f"\n  OS       : {platform.system()} {platform.release()}")
        print(f"  Python   : {sys.version.split()[0]}")
        print(f"  Módulos  : {len(MARTE_DIRS)} activos")
        print(f"  Plugins  : {len(self.plugins._plugins)} cargados")
        print(f"  Memoria  : {mem['largo_plazo']} recuerdos · {mem['corto_plazo']} en sesión")
        print(f"  Visión   : {'✓' if vis['funcional'] else '✗ Sin Pillow'}")
        print(f"  Usuario  : {self.usuario.nombre} · Interacciones: {self.usuario.total_interacciones}")
        print(f"  EventBus : {self.event_bus.estadisticas()['handlers_totales']} handlers")
        print()

    # ──────────────────────────────────────────────────────
    # PROCESAMIENTO PRINCIPAL
    # ──────────────────────────────────────────────────────

    @requiere_activo
    def procesar(self, entrada: str, mostrar_razonamiento: bool = False) -> str:
        """
        Ciclo completo de procesamiento:
        Alias → Seguridad → Contexto → Razonamiento → Respuesta → Aprendizaje
        """
        if not entrada.strip():
            return "MARTE: A sus órdenes, señor. ¿En qué puedo asistirle?"

        inicio = time.perf_counter()
        self._total_interacciones += 1
        self.usuario.total_interacciones += 1

        # ── 1. Resolver aliases ──
        entrada = self.aliases.resolver(entrada)

        # ── 2. Pipeline ──
        if self.pipeline.es_pipeline(entrada):
            resultado = self.pipeline.ejecutar_pipeline(entrada)
            return f"MARTE [PIPELINE]: {resultado}"

        # ── 3. Seguridad ──
        seg = self.security.evaluar(entrada)
        if seg["bloqueado"]:
            return (f"⛔ MARTE — ACCESO DENEGADO\n"
                    f"Nivel de riesgo: {seg['nivel_riesgo'].upper()}\n"
                    f"Razón: {seg['razon']}\n"
                    f"MARTE opera bajo principios de hacking ético exclusivamente.")

        # ── 4. Contexto de diálogo (referencia a turno anterior) ──
        referencia = self.dialog.detectar_referencia_anterior(entrada)
        if referencia:
            entrada = f"{entrada} [CONTEXTO PREVIO: {referencia[:200]}]"

        # ── 5. Humor y personalidad ──
        humor = self.personality.detectar_humor(entrada)
        self.usuario.estado_animo = humor
        estilo = self.personality.adaptar_estilo(humor, self.usuario.nivel_tecnico, len(entrada.split()))

        # ── 6. Razonamiento ──
        resultado_r = self.reasoning.procesar(entrada)
        dominio   = resultado_r["dominio"]
        pasos     = resultado_r["pasos"]
        errores   = resultado_r["errores"]
        confianza = resultado_r["confianza"]

        # ── 7. Guardar en memoria de sesión ──
        self.memory.recordar_corto("ultima_entrada", entrada, importancia=6)
        self.memory.recordar_corto("ultimo_dominio", dominio.value, importancia=4)
        self.dialog.agregar_turno("usuario", entrada[:500], dominio.value, humor.value)

        # ── 8. Registrar aprendizaje ──
        self.learning.registrar_interaccion(entrada, dominio, estilo)

        # ── 9. Crear tarea ──
        tarea = self.tasks.crear(
            titulo=entrada[:60],
            descripcion=entrada,
            pasos=pasos,
            dominio=dominio
        )

        # ── 10. Generar respuesta ──
        contenido = self._generar_respuesta(entrada, resultado_r)

        # ── 11. Errores lógicos ──
        if errores:
            contenido += "\n\n⚠️ Advertencias lógicas:\n" + "\n".join(f"  • {e}" for e in errores)

        # ── 12. Confianza baja ──
        if confianza < 0.70:
            contenido += f"\n\n_(Confianza: {confianza*100:.0f}% — Verificar con fuentes adicionales)_"

        # ── 13. Sugerencia de aprendizaje ──
        sugerencia = self.learning.sugerir_siguiente(self.dialog.obtener_contexto_reciente(3))

        # ── 14. Notificaciones pendientes ──
        notifs_pendientes = self.notifs.obtener_no_leidas()[:3]

        # ── 15. Formatear con personalidad ──
        respuesta = self.personality.formatear_respuesta(contenido, humor, sugerencia, notifs_pendientes)

        # ── 16. Guardar turno de MARTE en diálogo ──
        self.dialog.agregar_turno("marte", respuesta[:500], dominio.value)

        # ── 17. Completar tarea ──
        self.tasks.ejecutar(tarea.id)

        # ── 18. Telemetría ──
        tiempo_ms = (time.perf_counter() - inicio) * 1000
        self.telemetry.registrar_mensaje(dominio.value, tiempo_ms)

        # ── 19. Razonamiento visible ──
        if mostrar_razonamiento or self._debug_mode:
            print(f"\n{self.reasoning.explicar()}\n")
            print(f"  Tiempo total: {tiempo_ms:.1f}ms\n")

        # ── 20. Publicar evento ──
        self.event_bus.publicar(EventType.RESPUESTA_GENERADA,
                                 {"dominio": dominio.value, "confianza": confianza})

        return f"MARTE [{self.personality.nombre_estilo()}]: {respuesta}"

    def _generar_respuesta(self, entrada: str, r: dict) -> str:
        """Genera el contenido de la respuesta según dominio e intención."""
        entrada_l = entrada.lower()
        dominio   = r["dominio"]
        intencion = r["intencion"]

        # ── Comandos del sistema intrínsecos ──
        if any(x in entrada_l for x in ["quien eres", "quién eres", "tu versión", "tu version", "presentate"]):
            return (f"Soy {NOMBRE} — {TITULO}.\n"
                    f"Versión {VERSION} | Módulos: {len(MARTE_DIRS)+6} | "
                    f"Plugins: {len(self.plugins._plugins)} | "
                    f"Interacciones totales: {self.usuario.total_interacciones}")

        if any(x in entrada_l for x in ["razonamiento", "cómo piensas", "como piensas", "tu proceso"]):
            return self.reasoning.explicar()

        if any(x in entrada_l for x in ["telemetría", "telemetria", "estadísticas del sistema", "métricas"]):
            r_telemetry = self.telemetry.reporte_completo()
            return "Reporte de telemetría:\n" + json.dumps(r_telemetry, indent=2, ensure_ascii=False)

        if any(x in entrada_l for x in ["aprendizaje", "qué has aprendido", "patrones"]):
            stats = self.learning.estadisticas_aprendizaje()
            return "Lo que he aprendido de ti:\n" + json.dumps(stats, indent=2, ensure_ascii=False)

        if any(x in entrada_l for x in ["plugins", "extensiones disponibles"]):
            plugins = self.plugins.listar()
            if plugins:
                return "Plugins cargados:\n" + "\n".join(f"  [{p['nombre']}] v{p['version']} — {p['descripcion']}" for p in plugins)
            return "No hay plugins adicionales cargados."

        if any(x in entrada_l for x in ["watchdog", "salud del sistema", "recursos del sistema"]):
            metricas = self.watchdog.obtener_metricas()
            metricas["uptime"] = self.watchdog.uptime_formateado()
            return "Estado del sistema:\n" + json.dumps(metricas, indent=2)

        if any(x in entrada_l for x in ["sesión", "sesion", "conversación actual"]):
            return self.dialog.resumen_sesion()

        if any(x in entrada_l for x in ["backups", "respaldo"]):
            lista = self.backup.listar_backups()
            if not lista:
                return "No hay backups disponibles. Usa /backup para crear uno."
            return "Backups disponibles:\n" + "\n".join(
                f"  [{b['timestamp']}] {b['etiqueta']} — {b.get('tamaño_kb', '?')}KB" for b in lista[:5])

        if any(x in entrada_l for x in ["memoria estadísticas", "stats memoria"]):
            stats = self.memory.estadisticas()
            return "Estadísticas de memoria:\n" + json.dumps(stats, indent=2)

        # ── Cálculo matemático ──
        if dominio in [KnowledgeDomain.MATEMATICAS, KnowledgeDomain.ESTADISTICA] and intencion["es_calculo"]:
            expresion = re.search(r'[\d\s\+\-\*/\(\)\.\^]+', entrada)
            if expresion:
                expr = expresion.group().strip()
                if len(expr) >= 3:
                    resultado = self.knowledge.calcular(expr)
                    if resultado["exito"]:
                        return f"**{expr} = {resultado['resultado']}**\nTipo: {resultado['tipo']}"
                    return f"Error de cálculo: {resultado['error']}"

        # ── Red ──
        if dominio == KnowledgeDomain.RED:
            if "ip" in entrada_l and ("mi" in entrada_l or "local" in entrada_l):
                return f"Tu IP local: **{self.network.obtener_mi_ip()}**"

            urls = re.findall(r'https?://[^\s]+|[\w\-]+\.[a-z]{2,}', entrada)
            if urls and any(x in entrada_l for x in ["analizar", "headers", "seguridad", "revisar"]):
                url = urls[0] if urls[0].startswith("http") else f"https://{urls[0]}"
                resultado = self.network.analizar_headers_http(url)
                if "error" in resultado:
                    return f"No pude conectarme a {url}: {resultado['error']}"
                puntaje = resultado["puntaje_seguridad"]
                advertencias = resultado["advertencias"]
                return (f"Análisis de seguridad HTTP — {url}\n"
                        f"Puntaje: {puntaje}/100\n"
                        f"{'✓ Buen nivel de seguridad' if puntaje >= 60 else '⚠️ Seguridad mejorable'}\n"
                        + (f"Advertencias: {', '.join(advertencias)}" if advertencias else "Sin advertencias críticas."))

        # ── Respuestas por dominio ──
        mapa = {
            KnowledgeDomain.PROGRAMACION:  "Módulo de programación activo. Puedo crear código, analizar bugs, generar plantillas o construir proyectos completos. Especifica el lenguaje y la tarea.",
            KnowledgeDomain.FINANZAS:      "Módulo financiero activo. Puedo calcular rendimientos, ROI, TIR, punto de equilibrio e interés compuesto. ¿Qué análisis necesitas?",
            KnowledgeDomain.CONTABILIDAD:  "Módulo contable activo. Puedo armar balances generales, estados de resultados y calcular indicadores financieros.",
            KnowledgeDomain.ESTRATEGIA:    "Módulo estratégico activo. Puedo estructurar análisis FODA, OKRs, mapas de riesgos y planes de acción.",
            KnowledgeDomain.HISTORIA:      "Módulo histórico consultado. ¿Sobre qué periodo, evento o civilización deseas información?",
            KnowledgeDomain.GEOGRAFIA:     "Módulo geográfico activo. Puedo informar sobre países, capitales, demografía y geografía física.",
            KnowledgeDomain.PSICOLOGIA:    "Módulo de psicología activo. Puedo explicar conceptos psicológicos, sesgos cognitivos y modelos conductuales. No soy terapeuta.",
            KnowledgeDomain.MATEMATICAS:   "Módulo matemático listo. Puedo resolver operaciones, estadísticas y cálculos financieros.",
            KnowledgeDomain.ESTADISTICA:   "Módulo estadístico activo. Puedo calcular estadísticas descriptivas, regresiones y distribuciones.",
            KnowledgeDomain.AUTODIDACTA:   "Módulo de aprendizaje activo. Puedo diseñar rutas de aprendizaje, recomendar recursos y crear planes de estudio.",
            KnowledgeDomain.RED:           "Módulo de red activo (solo uso ético). Puedo analizar headers HTTP, resolver DNS y verificar conectividad.",
            KnowledgeDomain.SISTEMA:       f"Módulo de sistema activo. OS: {platform.system()} | Python: {sys.version.split()[0]} | Uptime: {self.watchdog.uptime_formateado()}",
            KnowledgeDomain.GENERAL:       f"He procesado tu solicitud: «{entrada[:100]}». Por favor sé más específico para que pueda darte la respuesta más precisa."
        }
        return mapa.get(dominio, mapa[KnowledgeDomain.GENERAL])

    # ──────────────────────────────────────────────────────
    # API PÚBLICA
    # ──────────────────────────────────────────────────────

    def crear_archivo(self, nombre: str, lenguaje: str, contenido: str = "") -> str:
        ruta = self.files.crear(nombre, lenguaje, contenido)
        self.memory.recordar_corto(f"archivo_{nombre}", str(ruta), tipo="creacion", importancia=7)
        return f"✓ Archivo creado: {ruta}"

    def crear_proyecto(self, nombre: str, estructura: dict) -> str:
        ruta = self.files.crear_proyecto(nombre, estructura)
        return f"✓ Proyecto '{nombre}': {ruta}"

    def crear_proyecto_python(self, nombre: str) -> str:
        ruta = self.files.crear_proyecto_python_completo(nombre)
        return f"✓ Proyecto Python completo: {ruta}"

    def recordar(self, clave: str, valor: Any, permanente: bool = False):
        if permanente:
            self.memory.recordar_largo(clave, valor, tipo="usuario", importancia=8)
        else:
            self.memory.recordar_corto(clave, valor, tipo="usuario", importancia=7)
        return f"✓ Recordado: {clave}"

    def recuperar(self, clave: str) -> Any:
        return (self.memory.obtener_corto(clave)
                or self.memory.obtener_largo(clave)
                or f"No tengo registro de '{clave}'.")

    def calcular(self, expresion: str) -> dict:
        return self.knowledge.calcular(expresion)

    def estadistica(self, datos: List[float]) -> dict:
        return self.knowledge.estadistica_basica(datos)

    def analizar_codigo(self, codigo: str, lenguaje: str = "python") -> dict:
        return self.files.analizar_codigo(codigo, lenguaje)

    def generar_plantilla(self, tipo: str, nombre: str = "MiClase") -> str:
        return self.knowledge.generar_plantilla(tipo, nombre)

    def establecer_usuario(self, nombre: str, nivel_tecnico: int = 5):
        self.usuario.nombre = nombre
        self.usuario.nivel_tecnico = nivel_tecnico
        self.memory.guardar_perfil(self.usuario)
        return f"✓ Perfil: {nombre} (Nivel: {nivel_tecnico}/10)"

    def hacer_backup(self, etiqueta: str = "manual") -> str:
        ruta = self.backup.crear_backup(etiqueta)
        return f"✓ Backup creado: {ruta.name}" if ruta else "✗ Error al crear backup"

    def exportar_conversacion(self, formato: str = "txt") -> str:
        if formato == "json":
            ruta = self.history.exportar_json(self.dialog)
        else:
            ruta = self.history.exportar_txt(self.dialog)
        return f"✓ Conversación exportada: {ruta}"

    def exportar_memoria_csv(self) -> str:
        ruta = self.history.exportar_csv_memoria(self.memory)
        return f"✓ Memoria exportada: {ruta}"

    def definir_alias(self, alias: str, comando: str) -> str:
        return self.aliases.definir(alias, comando)

    def listar_aliases(self) -> dict:
        return self.aliases.listar()

    def analizar_imagen(self, ruta: str) -> dict:
        return self.vision.analizar(ruta)

    def ping(self, host: str) -> dict:
        return self.network.ping(host)

    def analizar_url(self, url: str) -> dict:
        return self.network.analizar_headers_http(url)

    def toggle_debug(self) -> str:
        self._debug_mode = not self._debug_mode
        return f"Modo debug {'ACTIVADO' if self._debug_mode else 'DESACTIVADO'}"

    def guardar_estado(self):
        """Persiste todo el estado de MARTE en disco."""
        self.usuario.ultimo_uso = datetime.datetime.now().isoformat()
        self.memory.guardar_perfil(self.usuario)
        self.learning.guardar_patrones()
        self.telemetry.guardar()
        self.aliases._guardar()

    @requiere_activo
    def apagar(self):
        """Apagado ordenado con persistencia completa."""
        print("\nMARTE: Guardando estado completo del sistema...")
        self.guardar_estado()
        self.watchdog.detener()
        self.scheduler.detener()
        self.event_bus.publicar(EventType.SISTEMA_APAGADO,
                                 {"interacciones": self._total_interacciones})
        self._activo = False
        print(f"MARTE: {self._total_interacciones} interacciones en esta sesión.")
        print(f"MARTE: {self.tasks.estado_str()}")
        print(f"MARTE: Uptime: {self.watchdog.uptime_formateado()}")
        print("MARTE: Sistema apagado. Hasta la próxima, señor.")
        gc.collect()


# ══════════════════════════════════════════════════════════
# SECCIÓN 27 — CONSOLA INTERACTIVA AVANZADA
# ══════════════════════════════════════════════════════════

class MARTEConsole:
    """Interfaz de consola con soporte completo para todos los módulos v2."""

    COMANDOS = {
        # Sistema
        "/ayuda":        "Muestra esta lista",
        "/estado":       "Estado completo del sistema",
        "/debug":        "Activa/desactiva modo debug",
        "/razonar":      "Activa razonamiento en próxima respuesta",
        "/salir":        "Apaga MARTE",
        # Usuario
        "/usuario":      "Cambiar usuario (ej: /usuario Ana 9)",
        "/perfil":       "Ver perfil del usuario actual",
        # Memoria
        "/memoria":      "Estadísticas de memoria",
        "/limpiar":      "Limpiar memoria de sesión",
        "/recordar":     "Guardar (ej: /recordar clave valor)",
        "/recuperar":    "Recuperar (ej: /recuperar clave)",
        "/olvidar":      "Olvidar clave (ej: /olvidar clave)",
        # Archivos
        "/crear":        "Crear archivo (ej: /crear app.py python)",
        "/proyecto":     "Crear proyecto Python completo (ej: /proyecto MiApp)",
        "/plantilla":    "Generar plantilla (ej: /plantilla api_flask MiAPI)",
        "/analizar":     "Analizar código (pega código después)",
        # Cálculos
        "/calcular":     "Calcular expresión (ej: /calcular 15^2 + sqrt(9))",
        "/estadistica":  "Estadísticas (ej: /estadistica 10 20 30 40 50)",
        "/finanzas":     "Cálculos financieros (ej: /finanzas interes 10000 5 10)",
        # Red
        "/ping":         "Ping a host (ej: /ping google.com)",
        "/ip":           "Mi IP local",
        "/url":          "Analizar seguridad URL (ej: /url https://ejemplo.com)",
        # Tareas
        "/tareas":       "Lista de tareas activas",
        "/cancelar":     "Cancelar tarea (ej: /cancelar ID)",
        "/scheduler":    "Ver tareas programadas",
        # Sistema avanzado
        "/backup":       "Crear backup manual",
        "/backups":      "Listar backups disponibles",
        "/restaurar":    "Restaurar backup (ej: /restaurar nombre)",
        "/exportar":     "Exportar conversación (ej: /exportar txt)",
        "/alias":        "Definir alias (ej: /alias /cal /calcular)",
        "/aliases":      "Listar aliases definidos",
        "/telemetria":   "Reporte de telemetría",
        "/plugins":      "Listar plugins activos",
        "/eventos":      "Historial de eventos recientes",
        "/sesion":       "Resumen de la sesión actual",
        "/notifs":       "Ver notificaciones pendientes",
    }

    def __init__(self):
        self.marte = MARTE()
        self._modo_razonar = False

    def _ayuda(self):
        print("\n  ── Comandos de MARTE v2.0 ─────────────────────────────")
        categorias = {
            "Sistema":    ["/ayuda", "/estado", "/debug", "/razonar", "/salir"],
            "Usuario":    ["/usuario", "/perfil"],
            "Memoria":    ["/memoria", "/limpiar", "/recordar", "/recuperar", "/olvidar"],
            "Archivos":   ["/crear", "/proyecto", "/plantilla", "/analizar"],
            "Cálculos":   ["/calcular", "/estadistica", "/finanzas"],
            "Red":        ["/ping", "/ip", "/url"],
            "Tareas":     ["/tareas", "/cancelar", "/scheduler"],
            "Avanzado":   ["/backup", "/backups", "/restaurar", "/exportar",
                           "/alias", "/aliases", "/telemetria", "/plugins",
                           "/eventos", "/sesion", "/notifs"],
        }
        for categoria, cmds in categorias.items():
            print(f"\n  {categoria}:")
            for cmd in cmds:
                desc = self.COMANDOS.get(cmd, "")
                print(f"    {cmd:<16} {desc}")

        # Mostrar aliases del usuario
        aliases = self.marte.aliases.listar()
        if aliases:
            print("\n  Tus aliases:")
            for a, c in aliases.items():
                print(f"    {a:<16} → {c}")

        # Comandos de plugins
        plugin_cmds = self.marte.plugins.comandos_disponibles()
        if plugin_cmds:
            print("\n  Plugins:")
            for cmd, desc in plugin_cmds.items():
                print(f"    {cmd:<16} {desc}")
        print()

    def _procesar_comando(self, entrada: str) -> Optional[str]:
        partes = entrada.strip().split()
        cmd = partes[0].lower()
        self.marte.telemetry.registrar_comando(cmd)

        # ── Sistema ──
        if cmd == "/ayuda":
            self._ayuda(); return None
        if cmd == "/estado":
            m = self.marte.memory.estadisticas()
            t = self.marte.telemetry.reporte_completo()
            w = self.marte.watchdog.obtener_metricas()
            return (f"MARTE v{VERSION}\n"
                    f"  Uptime    : {self.marte.watchdog.uptime_formateado()}\n"
                    f"  Memoria   : {m['corto_plazo']} sesión | {m['largo_plazo']} largo plazo\n"
                    f"  Tareas    : {self.marte.tasks.estado_str()}\n"
                    f"  Mensajes  : {t['total_mensajes']} | Avg: {t['tiempo_prom_ms']}ms\n"
                    f"  Disco     : {w.get('disco_libre_mb', 'N/A')}MB libres\n"
                    f"  Interacs  : {self.marte._total_interacciones} esta sesión\n"
                    f"  Debug     : {'ON' if self.marte._debug_mode else 'OFF'}")
        if cmd == "/debug":
            return f"MARTE: {self.marte.toggle_debug()}"
        if cmd == "/razonar":
            self._modo_razonar = not self._modo_razonar
            return f"MARTE: Modo razonamiento {'ON' if self._modo_razonar else 'OFF'}."
        if cmd == "/salir":
            self.marte.apagar(); sys.exit(0)

        # ── Usuario ──
        if cmd == "/usuario" and len(partes) >= 2:
            nombre = partes[1]
            nivel  = int(partes[2]) if len(partes) >= 3 else 5
            return f"MARTE: {self.marte.establecer_usuario(nombre, nivel)}"
        if cmd == "/perfil":
            u = self.marte.usuario
            return (f"Perfil de usuario:\n"
                    f"  Nombre     : {u.nombre}\n"
                    f"  Nivel      : {u.nivel_tecnico}/10\n"
                    f"  Ánimo      : {u.estado_animo.value}\n"
                    f"  Interacs   : {u.total_interacciones}\n"
                    f"  Primer uso : {u.primer_uso[:10]}")

        # ── Memoria ──
        if cmd == "/memoria":
            stats = self.marte.memory.estadisticas()
            learn = self.marte.learning.estadisticas_aprendizaje()
            return (f"Memoria: {stats}\nAprendizaje: {learn}")
        if cmd == "/limpiar":
            self.marte.memory.limpiar_corto()
            return "MARTE: Memoria de sesión limpiada."
        if cmd == "/recordar" and len(partes) >= 3:
            clave = partes[1]
            valor = " ".join(partes[2:])
            return self.marte.recordar(clave, valor, permanente=True)
        if cmd == "/recuperar" and len(partes) >= 2:
            return f"MARTE: {self.marte.recuperar(partes[1])}"
        if cmd == "/olvidar" and len(partes) >= 2:
            ok = self.marte.memory.olvidar(partes[1])
            return f"MARTE: {'✓ Olvidado' if ok else 'No encontré esa clave'}: {partes[1]}"

        # ── Archivos ──
        if cmd == "/crear" and len(partes) >= 2:
            nombre   = partes[1]
            lenguaje = partes[2] if len(partes) >= 3 else "python"
            return self.marte.crear_archivo(nombre, lenguaje)
        if cmd == "/proyecto" and len(partes) >= 2:
            return self.marte.crear_proyecto_python(partes[1])
        if cmd == "/plantilla" and len(partes) >= 2:
            tipo   = partes[1]
            nombre = partes[2] if len(partes) >= 3 else "MiClase"
            codigo = self.marte.generar_plantilla(tipo, nombre)
            print(f"\n{codigo}")
            return None
        if cmd == "/analizar" and len(partes) >= 2:
            codigo = " ".join(partes[1:])
            resultado = self.marte.analizar_codigo(codigo)
            return json.dumps(resultado, indent=2, ensure_ascii=False)

        # ── Cálculos ──
        if cmd == "/calcular" and len(partes) >= 2:
            expr = " ".join(partes[1:])
            r = self.marte.calcular(expr)
            return f"MARTE: {expr} = {r['resultado']}" if r["exito"] else f"MARTE: Error — {r['error']}"
        if cmd == "/estadistica" and len(partes) >= 2:
            try:
                datos = [float(x) for x in partes[1:]]
                r = self.marte.estadistica(datos)
                return json.dumps(r, indent=2)
            except ValueError:
                return "MARTE: Proporciona números separados por espacios."
        if cmd == "/finanzas" and len(partes) >= 2:
            subcmd = partes[1].lower()
            if subcmd == "interes" and len(partes) >= 5:
                r = self.marte.knowledge.interes_compuesto(float(partes[2]), float(partes[3]), int(partes[4]))
                return json.dumps(r, indent=2)
            if subcmd == "roi" and len(partes) >= 4:
                r = self.marte.knowledge.roi(float(partes[2]), float(partes[3]))
                return json.dumps(r, indent=2)
            if subcmd == "pe" and len(partes) >= 5:
                r = self.marte.knowledge.punto_equilibrio(float(partes[2]), float(partes[3]), float(partes[4]))
                return json.dumps(r, indent=2)
            return "Uso: /finanzas [interes|roi|pe] [parámetros]"

        # ── Red ──
        if cmd == "/ping" and len(partes) >= 2:
            r = self.marte.ping(partes[1])
            return f"MARTE: {partes[1]} {'✓ alcanzable' if r.get('alcanzable') else '✗ no alcanzable'}"
        if cmd == "/ip":
            return f"MARTE: IP local — {self.marte.network.obtener_mi_ip()}"
        if cmd == "/url" and len(partes) >= 2:
            r = self.marte.analizar_url(partes[1])
            if "error" in r:
                return f"MARTE: Error — {r['error']}"
            return (f"Seguridad de {partes[1]}:\n"
                    f"  Puntaje: {r['puntaje_seguridad']}/100\n"
                    f"  Advertencias: {len(r['advertencias'])}\n"
                    f"  {chr(10).join('  • ' + a for a in r['advertencias'])}")

        # ── Tareas ──
        if cmd == "/tareas":
            tareas = self.marte.tasks.listar()
            if not tareas:
                return "MARTE: No hay tareas activas."
            return "Tareas activas:\n" + "\n".join(
                f"  [{t.id}] [{t.prioridad.name}] {t.titulo[:50]}" for t in tareas)
        if cmd == "/cancelar" and len(partes) >= 2:
            ok = self.marte.tasks.cancelar(partes[1])
            return f"MARTE: {'Tarea cancelada.' if ok else 'Tarea no encontrada.'}"
        if cmd == "/scheduler":
            programadas = self.marte.scheduler.listar()
            if not programadas:
                return "MARTE: No hay tareas programadas."
            return "Tareas programadas:\n" + json.dumps(programadas, indent=2)

        # ── Avanzado ──
        if cmd == "/backup":
            etiqueta = partes[1] if len(partes) >= 2 else "manual"
            return f"MARTE: {self.marte.hacer_backup(etiqueta)}"
        if cmd == "/backups":
            lista = self.marte.backup.listar_backups()
            if not lista:
                return "MARTE: Sin backups."
            return "Backups:\n" + "\n".join(
                f"  [{b['timestamp']}] {b['etiqueta']} {b.get('tamaño_kb','?')}KB" for b in lista)
        if cmd == "/restaurar" and len(partes) >= 2:
            ok = self.marte.backup.restaurar_backup(partes[1])
            return f"MARTE: {'✓ Backup restaurado. Reinicia MARTE.' if ok else '✗ Error al restaurar.'}"
        if cmd == "/exportar":
            fmt = partes[1] if len(partes) >= 2 else "txt"
            return f"MARTE: {self.marte.exportar_conversacion(fmt)}"
        if cmd == "/alias" and len(partes) >= 3:
            return f"MARTE: {self.marte.definir_alias(partes[1], partes[2])}"
        if cmd == "/aliases":
            a = self.marte.listar_aliases()
            return "Aliases:\n" + "\n".join(f"  {k} → {v}" for k, v in a.items()) if a else "Sin aliases definidos."
        if cmd == "/telemetria":
            r = self.marte.telemetry.reporte_completo()
            return json.dumps(r, indent=2)
        if cmd == "/plugins":
            plugins = self.marte.plugins.listar()
            return "Plugins:\n" + "\n".join(f"  [{p['nombre']}] v{p['version']}" for p in plugins) if plugins else "Sin plugins adicionales."
        if cmd == "/eventos":
            eventos = self.marte.event_bus.historial_reciente(8)
            return "Eventos recientes:\n" + "\n".join(
                f"  [{e['timestamp'][11:19]}] {e['evento']}" for e in eventos)
        if cmd == "/sesion":
            return f"MARTE: {self.marte.dialog.resumen_sesion()}"
        if cmd == "/notifs":
            notifs = self.marte.notifs.historial(10)
            if not notifs:
                return "Sin notificaciones."
            return "Notificaciones:\n" + "\n".join(
                f"  {n.tipo.value} [{n.timestamp[11:19]}] {n.mensaje}" for n in notifs)

        return f"MARTE: Comando desconocido: '{cmd}'. Usa /ayuda."

    def iniciar(self):
        """Bucle principal de la consola."""
        print(f"  Escribe tu instrucción o usa /ayuda para ver comandos.\n"
              f"  Consejo: usa /alias /c /calcular para crear atajos personalizados.\n")

        notifs_inicio = self.marte.notifs.obtener_no_leidas()
        if notifs_inicio:
            print(f"  🔔 {len(notifs_inicio)} notificación(es) al inicio:")
            for n in notifs_inicio:
                print(f"    {n.tipo.value} {n.mensaje}")
            print()

        while self.marte._activo:
            try:
                prompt_notifs = f" [{self.marte.notifs._no_leidas}🔔]" if self.marte.notifs._no_leidas > 0 else ""
                entrada = input(f"  [{self.marte.usuario.nombre}{prompt_notifs}] → ").strip()
                if not entrada:
                    continue

                if entrada.startswith("/"):
                    respuesta = self._procesar_comando(entrada)
                else:
                    respuesta = self.marte.procesar(entrada, mostrar_razonamiento=self._modo_razonar)
                    self._modo_razonar = False

                if respuesta:
                    print()
                    ancho = min(shutil.get_terminal_size().columns - 4, 100)
                    for linea in respuesta.split("\n"):
                        for sublínea in textwrap.wrap(linea, width=ancho) or [""]:
                            print(f"  {sublínea}")
                    print()

            except KeyboardInterrupt:
                print("\n\nMARTE: Interrupción. Guardando antes de salir...")
                self.marte.apagar()
                break
            except EOFError:
                break
            except Exception as e:
                logger.error(f"Error en consola: {e}\n{traceback.format_exc()}")
                print(f"\n  ❌ Error inesperado: {e}\n")


# ══════════════════════════════════════════════════════════
# SECCIÓN 28 — DEMO Y PUNTO DE ENTRADA
# ══════════════════════════════════════════════════════════

def demo_avanzada():
    """Demo programática completa de MARTE v2.0."""
    print("\n" + "═" * 65)
    print("  DEMOSTRACIÓN AVANZADA — MARTE v2.0.0")
    print("═" * 65)

    marte = MARTE(silencioso=False)
    marte.establecer_usuario("Demo", nivel_tecnico=9)

    secciones = [
        ("RAZONAMIENTO MULTI-DOMINIO", [
            "¿Cómo funciona el interés compuesto en inversiones a largo plazo?",
            "Crea una clase Python para gestionar inventario de productos",
            "¿Cuál es la diferencia entre activo circulante y activo fijo?",
        ]),
        ("CÁLCULOS DIRECTOS", None),
        ("ESTADÍSTICA", None),
        ("PLANTILLAS DE CÓDIGO", None),
        ("ARQUITECTURA DE PROYECTO", None),
        ("FINANZAS AVANZADAS", None),
        ("MEMORIA Y APRENDIZAJE", None),
        ("TELEMETRÍA", None),
    ]

    # Sección 1: Razonamiento
    print(f"\n{'─'*65}\n  {secciones[0][0]}\n{'─'*65}")
    for caso in secciones[0][1]:
        print(f"\n  ▶ {caso}")
        r = marte.procesar(caso)
        print(f"  {r[:200]}...")

    # Sección 2: Cálculos
    print(f"\n{'─'*65}\n  {secciones[1][0]}\n{'─'*65}")
    for expr in ["15^2 + sqrt(144)", "factorial(10)", "log10(1000)", "sin(pi/2)"]:
        r = marte.calcular(expr)
        print(f"  {expr} = {r.get('resultado', r.get('error'))}")

    # Sección 3: Estadística
    print(f"\n{'─'*65}\n  {secciones[2][0]}\n{'─'*65}")
    datos = [23.5, 34.2, 45.1, 12.8, 67.3, 89.0, 34.5, 23.1, 56.7, 78.9]
    stats = marte.estadistica(datos)
    for k in ["media", "mediana", "desviacion_std", "minimo", "maximo"]:
        print(f"  {k}: {round(stats[k], 3)}")

    # Sección 4: Plantillas
    print(f"\n{'─'*65}\n  {secciones[3][0]}\n{'─'*65}")
    tipos = ["clase_python", "singleton_python", "decorador_python"]
    for tipo in tipos:
        codigo = marte.generar_plantilla(tipo, "GestorInventario")
        lineas = len(codigo.split("\n"))
        print(f"  ✓ {tipo}: {lineas} líneas generadas")

    # Sección 5: Proyecto
    print(f"\n{'─'*65}\n  {secciones[4][0]}\n{'─'*65}")
    r = marte.crear_proyecto_python("SistemaVentas")
    print(f"  {r}")

    # Sección 6: Finanzas
    print(f"\n{'─'*65}\n  {secciones[5][0]}\n{'─'*65}")
    ic = marte.knowledge.interes_compuesto(50000, 7.5, 20, capitalizacion=12)
    print(f"  Interés compuesto (50K @ 7.5% × 20 años):")
    print(f"    Monto final: ${ic['monto_final']:,.2f}")
    print(f"    Ganancia: ${ic['ganancia_total']:,.2f} ({ic['ganancia_pct']}%)")
    roi = marte.knowledge.roi(50000, ic['monto_final'])
    print(f"    ROI: {roi['roi_pct']}% | Multiplicador: {roi['multiplicador']}x")
    pe = marte.knowledge.punto_equilibrio(100000, 500, 200)
    print(f"  Punto de equilibrio: {pe['unidades_equilibrio']} unidades")

    # Sección 7: Memoria
    print(f"\n{'─'*65}\n  {secciones[6][0]}\n{'─'*65}")
    marte.recordar("proyecto_activo", "SistemaVentas", permanente=True)
    marte.recordar("cliente_principal", "Empresa XYZ S.A.", permanente=True)
    print(f"  Recuperado: {marte.recuperar('proyecto_activo')}")
    stats_learn = marte.learning.estadisticas_aprendizaje()
    print(f"  Patrones aprendidos: {stats_learn['patrones_aprendidos']}")
    print(f"  Dominio más frecuente: {stats_learn['dominio_favorito']}")

    # Sección 8: Telemetría
    print(f"\n{'─'*65}\n  {secciones[7][0]}\n{'─'*65}")
    t = marte.telemetry.reporte_completo()
    print(f"  Mensajes procesados: {t['total_mensajes']}")
    print(f"  Tiempo promedio: {t['tiempo_prom_ms']}ms")
    print(f"  Archivos creados: {t['total_archivos']}")

    # Backup
    print(f"\n{'─'*65}\n  BACKUP\n{'─'*65}")
    print(f"  {marte.hacer_backup('demo')}")

    print(f"\n{'═'*65}")
    marte.apagar()


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--demo":
        demo_avanzada()
    elif len(sys.argv) > 1 and sys.argv[1] == "--test":
        # Modo test rápido sin consola
        m = MARTE(silencioso=True)
        print("MARTE v2.0 — Test OK")
        r = m.calcular("(15 * 4 + 200) / 8")
        print(f"Cálculo: {r}")
        m.apagar()
    else:
        consola = MARTEConsole()
        consola.iniciar()

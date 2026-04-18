"""
Simulador genérico de sistemas de colas - Eventos discretos
============================================================
Motor de simulación independiente del problema.
Cada problema se define como una configuración (handlers + generadores).
"""

import heapq
from dataclasses import dataclass, field
from typing import Any

# ============================================================
# Componentes base
# ============================================================

@dataclass(order=True)
class Event:
    """Representa algo que ocurre en un instante de tiempo."""
    time: float
    type: str = field(compare=False)
    data: dict = field(default_factory=dict, compare=False)


class FEL:
    """Future Event List - Cola de prioridad ordenada por tiempo."""

    def __init__(self):
        self._heap = []

    def schedule(self, event):
        heapq.heappush(self._heap, event)

    def next(self):
        return heapq.heappop(self._heap)

    def is_empty(self):
        return len(self._heap) == 0


class Client:
    """Entidad que fluye por el sistema."""

    _counter = 0

    def __init__(self, client_type="default"):
        Client._counter += 1
        self.id = Client._counter
        self.type = client_type
        self.arrival_time = 0.0
        self.queue_entry_time = None
        self.active = True

    @classmethod
    def reset_counter(cls):
        cls._counter = 0

    def __repr__(self):
        return f"Client(id={self.id}, type={self.type})"


class Queue:
    """Cola FIFO simple."""

    def __init__(self):
        self._items = []

    def enqueue(self, client):
        self._items.append(client)

    def dequeue(self):
        return self._items.pop(0)

    def remove(self, client):
        self._items.remove(client)

    def is_empty(self):
        return len(self._items) == 0

    def size(self):
        return len(self._items)


class Server:
    """Puesto de servicio."""

    def __init__(self):
        self.busy = False
        self.present = True
        self.current_client = None

    def is_available(self):
        return not self.busy and self.present

    def start_service(self, client):
        self.busy = True
        self.current_client = client

    def end_service(self):
        client = self.current_client
        self.busy = False
        self.current_client = None
        return client


# ============================================================
# Estado y configuración
# ============================================================

class SimulationState:
    """Estado completo del sistema en un instante."""

    def __init__(self, server=None, queue=None, **extra):
        self.server = server or Server()
        self.queue = queue or Queue()
        self.extra = extra


class ProblemConfig:
    """Define un problema: handlers, generadores y estado inicial."""

    def __init__(self, handlers, generators, initial_events, state_setup):
        self.handlers = handlers          # dict {tipo_evento: función(engine, event)}
        self.generators = generators      # dict {nombre: función() -> float}
        self.initial_events = initial_events  # lista de Event
        self.state_setup = state_setup    # función() -> SimulationState


# ============================================================
# Motor de simulación
# ============================================================

class SimulationEngine:
    """
    Motor genérico de simulación por eventos discretos.
    No contiene lógica de ningún problema específico.
    """

    def __init__(self, config):
        self.clock = 0.0
        self.fel = FEL()
        self.handlers = config.handlers
        self.generators = config.generators
        self.state = config.state_setup()

        # Programar eventos iniciales
        for event in config.initial_events:
            self.fel.schedule(event)

    def schedule_event(self, event):
        """Programa un evento en la FEL."""
        self.fel.schedule(event)

    def schedule_in(self, delay, event_type, data=None):
        """Programa un evento relativo al clock actual."""
        event = Event(self.clock + delay, event_type, data or {})
        self.fel.schedule(event)

    def run(self, until):
        """Ejecuta la simulación hasta el tiempo indicado."""
        while not self.fel.is_empty():
            event = self.fel.next()
            if event.time > until:
                break

            self.clock = event.time
            handler = self.handlers.get(event.type)
            if handler:
                handler(self, event)


# ============================================================
# Problema 1: Cola simple (M/M/1 con tiempos constantes)
# ============================================================

def format_time(seconds):
    """Convierte segundos a formato HH:MM:SS para la salida."""
    h = int(seconds // 3600)
    m = int((seconds % 3600) // 60)
    s = int(seconds % 60)
    return f"{h:02d}:{m:02d}:{s:02d}"


def create_problem1_config():
    """
    Problema 1: Cola simple.
    - Llegadas cada 45 segundos
    - Servicio de 40 segundos
    - Sin descansos, sin abandono, sin prioridades
    """

    def on_llegada(engine, event):
        client = Client()
        client.arrival_time = engine.clock
        server = engine.state.server
        queue = engine.state.queue

        if server.is_available():
            server.start_service(client)
            t_servicio = engine.generators["servicio"]()
            engine.schedule_in(t_servicio, "FIN_SERVICIO")
            print(f"  [{format_time(engine.clock)}] {client} → Entra al servidor")
        else:
            queue.enqueue(client)
            print(f"  [{format_time(engine.clock)}] {client} → Entra a cola "
                  f"(cola: {queue.size()})")

        # Programar próxima llegada
        t_llegada = engine.generators["llegada"]()
        engine.schedule_in(t_llegada, "LLEGADA")

    def on_fin_servicio(engine, event):
        server = engine.state.server
        queue = engine.state.queue
        client_out = server.end_service()
        print(f"  [{format_time(engine.clock)}] {client_out} → Sale del servidor")

        if not queue.is_empty():
            next_client = queue.dequeue()
            server.start_service(next_client)
            t_servicio = engine.generators["servicio"]()
            engine.schedule_in(t_servicio, "FIN_SERVICIO")
            print(f"  [{format_time(engine.clock)}] {next_client} → Pasa al servidor "
                  f"(cola: {queue.size()})")

    return ProblemConfig(
        handlers={
            "LLEGADA": on_llegada,
            "FIN_SERVICIO": on_fin_servicio,
        },
        generators={
            "llegada": lambda: 45,
            "servicio": lambda: 40,
        },
        initial_events=[Event(time=0, type="LLEGADA")],
        state_setup=lambda: SimulationState(),
    )


# ============================================================
# Problema 2: Servidor con descansos
# ============================================================

def create_problem2_config():
    """
    Problema 2: Servidor alterna entre trabajo y descanso.
    - El servidor trabaja un rato, descansa, vuelve, etc.
    - Si está descansando, no inicia servicios nuevos.
    - El servicio en curso se completa normalmente aunque el servidor
      se marque como "ausente" (el FIN_SERVICIO ya está programado).
    """

    def on_llegada(engine, event):
        client = Client()
        client.arrival_time = engine.clock
        server = engine.state.server
        queue = engine.state.queue

        if server.is_available():
            server.start_service(client)
            t_servicio = engine.generators["servicio"]()
            engine.schedule_in(t_servicio, "FIN_SERVICIO")
            print(f"  [{format_time(engine.clock)}] {client} → Entra al servidor")
        else:
            queue.enqueue(client)
            reason = "servidor ausente" if not server.present else "servidor ocupado"
            print(f"  [{format_time(engine.clock)}] {client} → Entra a cola "
                  f"(cola: {queue.size()}) [{reason}]")

        t_llegada = engine.generators["llegada"]()
        engine.schedule_in(t_llegada, "LLEGADA")

    def on_fin_servicio(engine, event):
        server = engine.state.server
        queue = engine.state.queue
        client_out = server.end_service()
        print(f"  [{format_time(engine.clock)}] {client_out} → Sale del servidor")

        # Solo iniciar nuevo servicio si el servidor está presente
        if server.present and not queue.is_empty():
            next_client = queue.dequeue()
            server.start_service(next_client)
            t_servicio = engine.generators["servicio"]()
            engine.schedule_in(t_servicio, "FIN_SERVICIO")
            print(f"  [{format_time(engine.clock)}] {next_client} → Pasa al servidor "
                  f"(cola: {queue.size()})")

    def on_salida_servidor(engine, event):
        server = engine.state.server
        server.present = False
        t_descanso = engine.generators["descanso"]()
        engine.schedule_in(t_descanso, "LLEGADA_SERVIDOR")
        estado = "atendiendo" if server.busy else "libre"
        print(f"  [{format_time(engine.clock)}] ** Servidor se va a descansar "
              f"({t_descanso}s) [PS: {estado}]")

    def on_llegada_servidor(engine, event):
        server = engine.state.server
        queue = engine.state.queue
        server.present = True
        t_trabajo = engine.generators["trabajo"]()
        engine.schedule_in(t_trabajo, "SALIDA_SERVIDOR")
        print(f"  [{format_time(engine.clock)}] ** Servidor vuelve a trabajar "
              f"({t_trabajo}s) [cola: {queue.size()}]")

        # Si hay clientes esperando y no está ocupado, atender
        if not server.busy and not queue.is_empty():
            next_client = queue.dequeue()
            server.start_service(next_client)
            t_servicio = engine.generators["servicio"]()
            engine.schedule_in(t_servicio, "FIN_SERVICIO")
            print(f"  [{format_time(engine.clock)}] {next_client} → Pasa al servidor "
                  f"(cola: {queue.size()})")

    return ProblemConfig(
        handlers={
            "LLEGADA": on_llegada,
            "FIN_SERVICIO": on_fin_servicio,
            "SALIDA_SERVIDOR": on_salida_servidor,
            "LLEGADA_SERVIDOR": on_llegada_servidor,
        },
        generators={
            "llegada": lambda: 20,
            "servicio": lambda: 15,
            "trabajo": lambda: 60,
            "descanso": lambda: 30,
        },
        initial_events=[
            Event(time=0, type="LLEGADA"),
            Event(time=60, type="SALIDA_SERVIDOR"),  # primer descanso a los 60s
        ],
        state_setup=lambda: SimulationState(),
    )


# ============================================================
# Problema 3: Abandono de clientes en cola
# ============================================================

def create_problem3_config():
    """
    Problema 3: Clientes abandonan si esperan demasiado.
    - Al entrar a cola se programa un evento ABANDONO_COLA.
    - Si el cliente es atendido antes, se marca active=False
      y el evento de abandono se ignora al ejecutarse.
    """

    def on_llegada(engine, event):
        client = Client()
        client.arrival_time = engine.clock
        server = engine.state.server
        queue = engine.state.queue

        if server.is_available():
            server.start_service(client)
            client.active = False  # ya no puede abandonar
            t_servicio = engine.generators["servicio"]()
            engine.schedule_in(t_servicio, "FIN_SERVICIO")
            print(f"  [{format_time(engine.clock)}] {client} → Entra al servidor")
        else:
            client.queue_entry_time = engine.clock
            queue.enqueue(client)
            # Programar posible abandono
            t_espera = engine.generators["max_espera"]()
            engine.schedule_in(t_espera, "ABANDONO_COLA", {"client": client})
            print(f"  [{format_time(engine.clock)}] {client} → Entra a cola "
                  f"(cola: {queue.size()})")

        t_llegada = engine.generators["llegada"]()
        engine.schedule_in(t_llegada, "LLEGADA")

    def iniciar_servicio_desde_cola(engine):
        """Saca el próximo cliente activo de la cola e inicia servicio."""
        queue = engine.state.queue
        server = engine.state.server

        while not queue.is_empty():
            next_client = queue.dequeue()
            if next_client.active:
                next_client.active = False  # ya no puede abandonar
                server.start_service(next_client)
                t_servicio = engine.generators["servicio"]()
                engine.schedule_in(t_servicio, "FIN_SERVICIO")
                print(f"  [{format_time(engine.clock)}] {next_client} → Pasa al servidor "
                      f"(cola: {queue.size()})")
                return

    def on_fin_servicio(engine, event):
        server = engine.state.server
        client_out = server.end_service()
        print(f"  [{format_time(engine.clock)}] {client_out} → Sale del servidor")
        iniciar_servicio_desde_cola(engine)

    def on_abandono_cola(engine, event):
        client = event.data["client"]
        if not client.active:
            return  # ya fue atendido, ignorar

        queue = engine.state.queue
        client.active = False
        queue.remove(client)
        waited = engine.clock - client.queue_entry_time
        print(f"  [{format_time(engine.clock)}] {client} ✗ Abandona cola "
              f"(esperó {waited:.0f}s, cola: {queue.size()})")

    return ProblemConfig(
        handlers={
            "LLEGADA": on_llegada,
            "FIN_SERVICIO": on_fin_servicio,
            "ABANDONO_COLA": on_abandono_cola,
        },
        generators={
            "llegada": lambda: 10,
            "servicio": lambda: 50,
            "max_espera": lambda: 120,
        },
        initial_events=[Event(time=0, type="LLEGADA")],
        state_setup=lambda: SimulationState(),
    )


# ============================================================
# Problema 4: Clientes con prioridad (A y B)
# ============================================================

def create_problem4_config():
    """
    Problema 4: Dos tipos de clientes, A tiene prioridad sobre B.
    - Usa dos colas separadas (queue_a, queue_b) en state.extra.
    - Al finalizar un servicio, se busca primero en cola A.
    - No hay preemption: un servicio en curso no se interrumpe.
    """

    def atender_siguiente(engine):
        """Saca el próximo cliente respetando prioridad: A antes que B."""
        server = engine.state.server
        queue_a = engine.state.extra["queue_a"]
        queue_b = engine.state.extra["queue_b"]

        # Prioridad: primero A, luego B
        if not queue_a.is_empty():
            next_client = queue_a.dequeue()
        elif not queue_b.is_empty():
            next_client = queue_b.dequeue()
        else:
            return  # no hay nadie

        server.start_service(next_client)
        t_servicio = engine.generators["servicio"]()
        engine.schedule_in(t_servicio, "FIN_SERVICIO")
        print(f"  [{format_time(engine.clock)}] {next_client} → Pasa al servidor "
              f"(cola A: {queue_a.size()}, cola B: {queue_b.size()})")

    def on_llegada_a(engine, event):
        client = Client(client_type="A")
        client.arrival_time = engine.clock
        server = engine.state.server
        queue_a = engine.state.extra["queue_a"]
        queue_b = engine.state.extra["queue_b"]

        if server.is_available():
            server.start_service(client)
            t_servicio = engine.generators["servicio"]()
            engine.schedule_in(t_servicio, "FIN_SERVICIO")
            print(f"  [{format_time(engine.clock)}] {client} → Entra al servidor")
        else:
            queue_a.enqueue(client)
            print(f"  [{format_time(engine.clock)}] {client} → Cola A "
                  f"(cola A: {queue_a.size()}, cola B: {queue_b.size()})")

        t_llegada = engine.generators["llegada_a"]()
        engine.schedule_in(t_llegada, "LLEGADA_A")

    def on_llegada_b(engine, event):
        client = Client(client_type="B")
        client.arrival_time = engine.clock
        server = engine.state.server
        queue_a = engine.state.extra["queue_a"]
        queue_b = engine.state.extra["queue_b"]

        if server.is_available():
            server.start_service(client)
            t_servicio = engine.generators["servicio"]()
            engine.schedule_in(t_servicio, "FIN_SERVICIO")
            print(f"  [{format_time(engine.clock)}] {client} → Entra al servidor")
        else:
            queue_b.enqueue(client)
            print(f"  [{format_time(engine.clock)}] {client} → Cola B "
                  f"(cola A: {queue_a.size()}, cola B: {queue_b.size()})")

        t_llegada = engine.generators["llegada_b"]()
        engine.schedule_in(t_llegada, "LLEGADA_B")

    def on_fin_servicio(engine, event):
        server = engine.state.server
        client_out = server.end_service()
        print(f"  [{format_time(engine.clock)}] {client_out} → Sale del servidor")
        atender_siguiente(engine)

    return ProblemConfig(
        handlers={
            "LLEGADA_A": on_llegada_a,
            "LLEGADA_B": on_llegada_b,
            "FIN_SERVICIO": on_fin_servicio,
        },
        generators={
            "llegada_a": lambda: 30,
            "llegada_b": lambda: 20,
            "servicio": lambda: 25,
        },
        initial_events=[
            Event(time=0, type="LLEGADA_A"),
            Event(time=0, type="LLEGADA_B"),
        ],
        state_setup=lambda: SimulationState(
            queue_a=Queue(),
            queue_b=Queue(),
        ),
    )


# ============================================================
# Ejecución
# ============================================================

def run_problem(name, config, duration):
    """Ejecuta un problema y muestra resultados."""
    Client.reset_counter()
    engine = SimulationEngine(config)

    print("=" * 60)
    print(f"SIMULACIÓN - {name}")
    print("=" * 60)

    engine.run(until=duration)

    print("=" * 60)
    print(f"Fin: {format_time(engine.clock)}")
    # Mostrar colas según el problema
    if "queue_a" in engine.state.extra:
        qa = engine.state.extra["queue_a"]
        qb = engine.state.extra["queue_b"]
        print(f"  Cola A: {qa.size()} | Cola B: {qb.size()}")
    else:
        print(f"  Clientes en cola: {engine.state.queue.size()}")
    print(f"  Servidor ocupado: {engine.state.server.busy}")
    print(f"  Servidor presente: {engine.state.server.present}")
    print("=" * 60)


if __name__ == "__main__":
    # Problema 1
    run_problem(
        "Problema 1: Cola simple (llegada=45s, servicio=40s)",
        create_problem1_config(),
        duration=300,
    )

    print("\n")

    # Problema 2
    run_problem(
        "Problema 2: Servidor con descansos (llegada=20s, servicio=15s, "
        "trabajo=60s, descanso=30s)",
        create_problem2_config(),
        duration=300,
    )

    print("\n")

    # Problema 3
    run_problem(
        "Problema 3: Abandono de cola (llegada=10s, servicio=50s, "
        "max_espera=120s)",
        create_problem3_config(),
        duration=600,
    )

    print("\n")

    # Problema 4
    run_problem(
        "Problema 4: Prioridad A/B (llegada_a=30s, llegada_b=20s, "
        "servicio=25s)",
        create_problem4_config(),
        duration=600,
    )
